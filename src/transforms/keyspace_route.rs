use std::pin::Pin;

use futures::{Stream, StreamExt};
use vector::config::{GenerateConfig, TransformConfig, TransformContext};
use vector::transforms::{TaskTransform, Transform};
use vector_lib::config::{clone_input_definitions, DataType, Input, LogNamespace, OutputId};
use vector_lib::configurable::configurable_component;
use vector_lib::event::{Event, LogEvent};
use vector_lib::lookup::event_path;
use vector_lib::tls::TlsConfig;

use crate::common::keyspace_cluster::{
    route_resolution_retry_delay, KeyspaceRoute, PdKeyspaceResolver, MAX_ROUTE_RESOLUTION_RETRIES,
};
use crate::common::path_segment::is_safe_path_segment;
use crate::sources::topsql_v2::upstream::consts::LABEL_KEYSPACE;

/// Resolve serverless keyspace metadata from PD and stamp routing fields onto each event.
#[configurable_component(transform(
    "keyspace_route",
    "Resolve keyspace to serverless org/project/cluster identifiers."
))]
#[derive(Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct KeyspaceRouteConfig {
    /// PD address used to resolve keyspace metadata.
    pub pd_address: String,

    /// TLS configuration for PD keyspace lookup.
    pub pd_tls: Option<TlsConfig>,
}

impl GenerateConfig for KeyspaceRouteConfig {
    fn generate_config() -> toml::Value {
        toml::Value::try_from(Self {
            pd_address: "https://pd:2379".to_owned(),
            pd_tls: None,
        })
        .unwrap()
    }
}

#[async_trait::async_trait]
#[typetag::serde(name = "keyspace_route")]
impl TransformConfig for KeyspaceRouteConfig {
    async fn build(&self, _context: &TransformContext) -> vector::Result<Transform> {
        let resolver =
            PdKeyspaceResolver::new(&self.pd_address, self.pd_tls.as_ref()).map_err(|error| {
                vector::Error::from(format!(
                    "failed to build PD keyspace resolver from pd_address: {}",
                    error
                ))
            })?;
        Ok(Transform::event_task(KeyspaceRouteTransform { resolver }))
    }

    fn input(&self) -> Input {
        Input::log()
    }

    fn outputs(
        &self,
        _enrichment_tables: vector_lib::enrichment::TableRegistry,
        input_definitions: &[(OutputId, vector_lib::schema::Definition)],
        _: LogNamespace,
    ) -> Vec<vector::config::TransformOutput> {
        vec![vector::config::TransformOutput::new(
            DataType::Log,
            clone_input_definitions(input_definitions),
        )]
    }
}

#[derive(Clone)]
struct KeyspaceRouteTransform {
    resolver: PdKeyspaceResolver,
}

impl TaskTransform<Event> for KeyspaceRouteTransform {
    fn transform(
        self: Box<Self>,
        task: Pin<Box<dyn Stream<Item = Event> + Send>>,
    ) -> Pin<Box<dyn Stream<Item = Event> + Send>> {
        let inner = *self;
        Box::pin(task.filter_map(move |event| {
            let inner = inner.clone();
            async move { inner.route_event(event).await }
        }))
    }
}

impl KeyspaceRouteTransform {
    async fn route_event(&self, event: Event) -> Option<Event> {
        let Event::Log(log) = event else {
            return None;
        };
        let Some(keyspace) = keyspace_from_log(&log) else {
            warn!("Dropping TopSQL event without a keyspace field");
            return None;
        };

        let Some(route) = resolve_route_with_retry(&self.resolver, &keyspace).await else {
            warn!(
                message = "Dropping TopSQL event because keyspace route could not be resolved",
                keyspace = %keyspace
            );
            return None;
        };

        stamp_route(log, &route).map(Event::Log)
    }
}

fn keyspace_from_log(log: &LogEvent) -> Option<String> {
    log.get(event_path!(LABEL_KEYSPACE))
        .and_then(|value| value.as_str())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

async fn resolve_route_with_retry(
    resolver: &PdKeyspaceResolver,
    keyspace: &str,
) -> Option<KeyspaceRoute> {
    for retry_count in 0..=MAX_ROUTE_RESOLUTION_RETRIES {
        match resolver.resolve_keyspace(keyspace).await {
            Ok(Some(route)) => return Some(route),
            Ok(None) => return None,
            Err(error) => {
                if retry_count == MAX_ROUTE_RESOLUTION_RETRIES {
                    error!(
                        message = "PD keyspace lookup failed after retries",
                        keyspace = %keyspace,
                        error = %error
                    );
                    return None;
                }
                let delay = route_resolution_retry_delay(retry_count + 1);
                warn!(
                    message = "PD keyspace lookup failed; retrying",
                    keyspace = %keyspace,
                    retry_count = retry_count + 1,
                    delay_secs = delay.as_secs(),
                    error = %error
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
    None
}

fn stamp_route(mut log: LogEvent, route: &KeyspaceRoute) -> Option<LogEvent> {
    let Some(project_id) = route.project_id.as_deref() else {
        warn!("Dropping TopSQL event because PD keyspace config is missing serverless_project_id");
        return None;
    };
    if !is_safe_path_segment(&route.org_id)
        || !is_safe_path_segment(&route.cluster_id)
        || !is_safe_path_segment(project_id)
    {
        warn!(
            "Dropping TopSQL event because resolved org/project/cluster is not a safe path segment"
        );
        return None;
    }

    log.insert("org", route.org_id.clone());
    log.insert("cluster", route.cluster_id.clone());
    log.insert("serverless_tenant_id", route.org_id.clone());
    log.insert("serverless_project_id", project_id.to_string());
    log.insert("serverless_cluster_id", route.cluster_id.clone());
    Some(log)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vector_lib::event::LogEvent;

    fn route(project_id: Option<&str>) -> KeyspaceRoute {
        KeyspaceRoute {
            org_id: "30018".to_string(),
            cluster_id: "101".to_string(),
            project_id: project_id.map(ToOwned::to_owned),
        }
    }

    #[test]
    fn stamp_route_requires_project_id() {
        let log = LogEvent::default();
        assert!(stamp_route(log, &route(None)).is_none());
    }

    #[test]
    fn stamp_route_writes_serverless_path_fields() {
        let log = LogEvent::default();
        let stamped = stamp_route(log, &route(Some("42"))).expect("safe route");
        assert_eq!(
            stamped
                .get(event_path!("org"))
                .and_then(|v| v.as_str())
                .as_deref(),
            Some("30018")
        );
        assert_eq!(
            stamped
                .get(event_path!("serverless_project_id"))
                .and_then(|v| v.as_str())
                .as_deref(),
            Some("42")
        );
        assert_eq!(
            stamped
                .get(event_path!("serverless_cluster_id"))
                .and_then(|v| v.as_str())
                .as_deref(),
            Some("101")
        );
    }

    #[test]
    fn keyspace_from_log_reads_event_field() {
        let mut log = LogEvent::default();
        log.insert(LABEL_KEYSPACE, "ks1");
        assert_eq!(keyspace_from_log(&log).as_deref(), Some("ks1"));
    }
}
