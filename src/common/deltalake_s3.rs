use std::collections::HashMap;
use std::path::PathBuf;

use tracing::{debug, error, info};
use vector::aws::{AwsAuthentication, RegionOrEndpoint};
use vector::sinks::s3_common::{self, service::S3Service};
use vector::sinks::Healthcheck;
use vector_lib::config::proxy::ProxyConfig;
use vector_lib::tls::TlsConfig;

use crate::common::aliyun_sts::{AliyunRoleCredentialsProvider, ENV_ROLE_ARN};

/// Shared S3 + DeltaLake helpers used by multiple sinks.
///
/// This module intentionally centralizes the logic that was duplicated across:
/// - `sinks/deltalake`
/// - `sinks/topsql_data_deltalake`
/// - `sinks/topsql_meta_deltalake`

const REDACTED: &str = "***REDACTED***";

/// Clone `storage_options` for logging with credential values masked.
///
/// Does not mutate the map used for actual Delta Lake / object_store auth.
/// Covers AWS static keys and Aliyun STS temps (inserted under the same AWS_* names).
pub fn redact_storage_options_for_log(
    storage_options: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut redacted = storage_options.clone();
    for (key, value) in redacted.iter_mut() {
        if is_sensitive_storage_option_key(key) {
            *value = REDACTED.to_string();
        }
    }
    redacted
}

fn is_sensitive_storage_option_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "AWS_ACCESS_KEY_ID"
            | "AWS_SECRET_ACCESS_KEY"
            | "AWS_SESSION_TOKEN"
            | "ACCESS_KEY_SECRET"
            | "SECURITY_TOKEN"
            | "SECRET_ACCESS_KEY"
            | "SESSION_TOKEN"
            | "AWS_ROLE_ARN"
            | "AWS_IAM_ROLE_ARN"
            | "AWS_IAM_ROLE_EXTERNAL_ID"
            | "AWS_WEB_IDENTITY_TOKEN_FILE"
            | "AWS_ENDPOINT_URL"
            | "AWS_SHARED_CREDENTIALS_FILE"
    ) || upper.contains("SECRET")
        || upper.contains("ROLE_ARN")
        || upper.contains("ENDPOINT")
        || upper.contains("TOKEN_FILE")
        || (upper.contains("TOKEN") && !upper.contains("SESSION_NAME"))
}

/// Build a process-shared, refreshable Aliyun STS provider and seed `storage_options`.
///
/// Callers must keep the returned provider and re-apply credentials before later
/// Delta Lake writes — STS temps expire (~1h) and OSS often returns
/// `InvalidAccessKeyId` after expiry. Providers for the same `role_arn` share one
/// STS cache across all Delta / OSS sinks in the process.
///
/// Uses ACK RRSA (`AssumeRoleWithOIDC`) when `ALIBABA_CLOUD_OIDC_TOKEN_FILE` is
/// set; otherwise uses the ECS/ACK node RAM role from IMDS and STS `AssumeRole`.
async fn build_aliyun_role_provider(
    storage_options: &mut HashMap<String, String>,
    role_arn: &str,
    region: Option<&str>,
) -> vector::Result<AliyunRoleCredentialsProvider> {
    info!("Detected Aliyun RAM role ARN; obtaining shared refreshable STS credentials for OSS");
    let provider = AliyunRoleCredentialsProvider::new(
        role_arn,
        region.map(str::to_string),
        "vector-deltalake",
    )?;
    provider.apply_to_storage_options(storage_options).await?;
    info!(
        "✓ Delta Lake using shared Aliyun STS temporary credentials for OSS (role={})",
        provider.role_arn()
    );
    Ok(provider)
}

pub async fn create_service(
    bucket: Option<&str>,
    region: Option<&RegionOrEndpoint>,
    auth: &AwsAuthentication,
    proxy: &ProxyConfig,
    tls: Option<&TlsConfig>,
    force_path_style: Option<bool>,
) -> vector::Result<S3Service> {
    // Ensure we have a region configured
    let region = region.cloned().unwrap_or_else(|| {
        info!("No region specified, using default us-east-1");
        RegionOrEndpoint::with_region("us-east-1".to_string())
    });

    info!(
        message = "Creating S3 service for Delta Lake",
        force_path_style = force_path_style.unwrap_or(true)
    );

    let result = s3_common::config::create_service(
        &region,
        auth,
        proxy,
        tls,
        force_path_style.unwrap_or(true),
    )
    .await;

    match &result {
        Ok(_) => info!("S3 service created successfully for Delta Lake"),
        Err(e) => {
            error!("Failed to create S3 service for Delta Lake: {}", e);
        }
    }

    result
}

/// Apply S3/OSS endpoint + auth into `storage_options`.
///
/// When Aliyun `acs:ram::` role auth is used, returns a refreshable STS provider
/// that must be re-applied before subsequent Delta Lake writes.
pub async fn apply_s3_storage_options(
    storage_options: &mut HashMap<String, String>,
    bucket: Option<&str>,
    region: Option<&RegionOrEndpoint>,
    auth: &AwsAuthentication,
    force_path_style: Option<bool>,
) -> vector::Result<Option<AliyunRoleCredentialsProvider>> {
    info!("=== Applying S3 storage options (aws_s3_upload_file style) ===");
    debug!(
        "Initial storage_options: {:?}",
        redact_storage_options_for_log(storage_options)
    );

    // Initialize S3 handlers for Delta Lake
    deltalake::aws::register_handlers(None);
    debug!("Delta Lake S3 handlers registered");

    // Explicitly set bucket if configured - this helps object_store correctly parse S3 URLs
    if let Some(bucket) = bucket {
        // For OSS with virtual hosted style, the bucket should be in the hostname
        // But object_store may need explicit bucket configuration
        info!("Explicitly setting bucket in storage options: {}", bucket);
        // Note: object_store may not have a direct bucket option, but we can ensure
        // the base_path format is correct: s3://bucket-name/path
    }

    // Set region from configuration
    let mut allow_http = false;
    if let Some(region) = region {
        if let Some(region_str) = region.region() {
            storage_options.insert("AWS_REGION".to_string(), region_str.to_string());
        }

        // Set endpoint if using custom endpoint
        if let Some(endpoint) = region.endpoint() {
            // Ensure endpoint URL has a protocol scheme
            let endpoint_url =
                if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
                    endpoint.clone()
                } else {
                    // For OSS internal endpoints, use http://; for others, use https://
                    if endpoint.contains("-internal") {
                        format!("http://{}", endpoint)
                    } else {
                        format!("https://{}", endpoint)
                    }
                };
            allow_http = endpoint_url.starts_with("http://");
            info!(
                message = "Setting object-store endpoint URL",
                allow_http,
                scheme = if allow_http { "http" } else { "https" }
            );
            storage_options.insert("AWS_ENDPOINT_URL".to_string(), endpoint_url);
        }
    }

    // Only allow cleartext object-store access when the configured endpoint is HTTP
    // (e.g. Alicloud OSS internal). HTTPS / default AWS S3 stays TLS-only.
    if allow_http {
        storage_options.insert("AWS_ALLOW_HTTP".to_string(), "true".to_string());
        info!("AWS_ALLOW_HTTP enabled because endpoint uses http://");
    }

    // Determine if we're using OSS (Alibaba Cloud Object Storage Service)
    let is_oss = region.and_then(|r| r.endpoint()).map_or(false, |endpoint| {
        let endpoint_lower = endpoint.to_lowercase();
        // Check if endpoint contains OSS indicators
        endpoint_lower.contains("aliyuncs.com") || endpoint_lower.contains("oss-")
    });

    // Set addressing style - OSS requires virtual hosted style
    if let Some(force_path_style) = force_path_style {
        if force_path_style {
            storage_options.insert("AWS_S3_ADDRESSING_STYLE".to_string(), "path".to_string());
        } else {
            storage_options.insert("AWS_S3_ADDRESSING_STYLE".to_string(), "virtual".to_string());
            storage_options.insert(
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST".to_string(),
                "true".to_string(),
            );
        }
    } else {
        // Default to virtual hosted style (required for OSS)
        storage_options.insert("AWS_S3_ADDRESSING_STYLE".to_string(), "virtual".to_string());
        storage_options.insert(
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST".to_string(),
            "true".to_string(),
        );
    }

    // Add OSS-specific options only when using OSS
    // AWS S3 supports conditional put natively, so we should not use copy_if_not_exists
    // for AWS S3 to avoid the warning and use the more performant conditional put
    if is_oss && storage_options.get("AWS_S3_ADDRESSING_STYLE") == Some(&"virtual".to_string()) {
        info!("Detected OSS endpoint, adding OSS-specific options");
        storage_options.insert(
            "AWS_COPY_IF_NOT_EXISTS".to_string(),
            "header-with-status:x-oss-forbid-overwrite:true:409".to_string(),
        );
    } else if !is_oss {
        info!("Using AWS S3, skipping AWS_COPY_IF_NOT_EXISTS to use native conditional put (more performant)");
    }

    // Configure AWS authentication for Delta Lake using storage_options
    // Delta Lake's object_store crate supports multiple authentication methods:
    // 1. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN)
    // 2. IAM Role ARN (AWS_IAM_ROLE_ARN + AWS_IAM_ROLE_SESSION_NAME) - for AssumeRole
    // 3. AWS Profile (AWS_PROFILE + AWS_SHARED_CREDENTIALS_FILE)
    // 4. EC2/ECS/Lambda instance roles (automatic)
    //
    // This matches aws_s3_upload_file behavior which uses the same AWS SDK credential chain
    info!("Configuring AWS authentication for Delta Lake (storage_options approach)");

    // Check Vector's auth configuration and map to Delta Lake storage_options
    let region_str = region.and_then(|r| r.region()).map(|s| s.to_string());
    let mut aliyun_sts = None;
    match auth {
        AwsAuthentication::Role {
            assume_role,
            external_id,
            ..
        } => {
            // Aliyun: auth.assume_role is an acs:ram:: ARN.
            // Prefer RRSA OIDC when present; otherwise node RAM role → AssumeRole.
            // Must not fall through to AWS AssumeRole (wrong STS endpoint).
            if assume_role.starts_with("acs:ram::") {
                aliyun_sts = Some(
                    build_aliyun_role_provider(
                        storage_options,
                        assume_role,
                        region_str.as_deref(),
                    )
                    .await?,
                );
            } else if let Ok(token_file) = std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE") {
                // Use Web Identity Token authentication (AWS IRSA/RRSA)
                info!("Using Web Identity Token authentication (RRSA)");

                storage_options.insert("AWS_WEB_IDENTITY_TOKEN_FILE".to_string(), token_file);
                storage_options.insert("AWS_ROLE_ARN".to_string(), assume_role.clone());

                if let Ok(session_name) = std::env::var("AWS_ROLE_SESSION_NAME") {
                    storage_options.insert("AWS_ROLE_SESSION_NAME".to_string(), session_name);
                } else {
                    storage_options.insert(
                        "AWS_ROLE_SESSION_NAME".to_string(),
                        "vector-deltalake".to_string(),
                    );
                }

                info!("✓ Delta Lake will use Web Identity Token (RRSA) authentication");
            } else {
                // Use traditional AssumeRole (requires base credentials)
                info!("Configuring Delta Lake with IAM Role AssumeRole");
                storage_options.insert("AWS_IAM_ROLE_ARN".to_string(), assume_role.clone());
                storage_options.insert(
                    "AWS_IAM_ROLE_SESSION_NAME".to_string(),
                    "vector-deltalake".to_string(),
                );

                if let Some(ext_id) = external_id {
                    storage_options.insert("AWS_IAM_ROLE_EXTERNAL_ID".to_string(), ext_id.clone());
                    info!("✓ Using external ID for role assumption");
                }

                info!("✓ Delta Lake will use AssumeRole with IAM Role ARN");
            }
        }
        AwsAuthentication::AccessKey {
            access_key_id,
            secret_access_key,
            session_token,
            assume_role,
            ..
        } => {
            // Use static credentials
            // SensitiveString has inner() method to get the actual value
            // Display trait returns "**REDACTED**", so we must use inner() instead of to_string()
            let access_key_id_str = access_key_id.inner();
            let secret_access_key_str = secret_access_key.inner();

            info!("Using static AccessKey authentication (credentials redacted)");

            storage_options.insert(
                "AWS_ACCESS_KEY_ID".to_string(),
                access_key_id_str.to_string(),
            );
            storage_options.insert(
                "AWS_SECRET_ACCESS_KEY".to_string(),
                secret_access_key_str.to_string(),
            );

            if let Some(token) = session_token {
                storage_options.insert("AWS_SESSION_TOKEN".to_string(), token.inner().to_string());
            }

            if let Some(role_arn) = assume_role {
                info!("Using access key with assume role");
                // Can also configure AssumeRole with base credentials
                storage_options.insert("AWS_IAM_ROLE_ARN".to_string(), role_arn.clone());
                storage_options.insert(
                    "AWS_IAM_ROLE_SESSION_NAME".to_string(),
                    "vector-deltalake".to_string(),
                );
            }

            info!("✓ Delta Lake using static AWS credentials");
        }
        AwsAuthentication::File {
            credentials_file,
            profile,
            ..
        } => {
            // Use AWS profile
            storage_options.insert("AWS_PROFILE".to_string(), profile.clone());
            storage_options.insert(
                "AWS_SHARED_CREDENTIALS_FILE".to_string(),
                credentials_file.clone(),
            );
            info!("✓ Delta Lake using AWS profile: {}", profile);
        }
        AwsAuthentication::Default { .. } => {
            // Use default AWS credential chain (environment variables, instance roles, etc.)
            info!("Using default AWS credential chain");

            let aliyun_role = std::env::var(ENV_ROLE_ARN).ok();
            let aws_token = std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE").ok();
            let aws_role = std::env::var("AWS_ROLE_ARN").ok();

            // Aliyun role from env: RRSA OIDC if present, else node RAM role AssumeRole.
            if let Some(role_arn) = aliyun_role
                .as_deref()
                .filter(|r| r.starts_with("acs:ram::"))
            {
                aliyun_sts = Some(
                    build_aliyun_role_provider(storage_options, role_arn, region_str.as_deref())
                        .await?,
                );
            } else if let (Some(token_file), Some(role_arn)) = (aws_token, aws_role) {
                info!("Using Web Identity Token authentication (AWS RRSA)");

                storage_options.insert("AWS_WEB_IDENTITY_TOKEN_FILE".to_string(), token_file);
                storage_options.insert("AWS_ROLE_ARN".to_string(), role_arn);

                if let Ok(session_name) = std::env::var("AWS_ROLE_SESSION_NAME")
                    .or_else(|_| std::env::var("ALIBABA_CLOUD_ROLE_SESSION_NAME"))
                {
                    storage_options.insert("AWS_ROLE_SESSION_NAME".to_string(), session_name);
                } else {
                    storage_options.insert(
                        "AWS_ROLE_SESSION_NAME".to_string(),
                        "vector-deltalake".to_string(),
                    );
                }

                info!("✓ Delta Lake will use Web Identity Token (RRSA) authentication");
            } else {
                // Fall back to other credential methods
                if let Ok(access_key) = std::env::var("AWS_ACCESS_KEY_ID") {
                    storage_options.insert("AWS_ACCESS_KEY_ID".to_string(), access_key);
                }
                if let Ok(secret_key) = std::env::var("AWS_SECRET_ACCESS_KEY") {
                    storage_options.insert("AWS_SECRET_ACCESS_KEY".to_string(), secret_key);
                }
                if let Ok(session_token) = std::env::var("AWS_SESSION_TOKEN") {
                    storage_options.insert("AWS_SESSION_TOKEN".to_string(), session_token);
                }
                if let Ok(profile) = std::env::var("AWS_PROFILE") {
                    storage_options.insert("AWS_PROFILE".to_string(), profile);
                }

                // Set default credentials file path if it exists
                if let Ok(home) = std::env::var("HOME") {
                    let default_creds_file = format!("{}/.aws/credentials", home);
                    if std::path::Path::new(&default_creds_file).exists() {
                        storage_options.insert(
                            "AWS_SHARED_CREDENTIALS_FILE".to_string(),
                            default_creds_file,
                        );
                    }
                }

                info!("✓ Delta Lake will use AWS SDK's default credential chain");
            }
        }
    }

    info!("✓ AWS authentication configured for Delta Lake via storage_options");

    debug!("=== Completed apply_s3_storage_options ===");
    let redacted_options = redact_storage_options_for_log(storage_options);
    debug!("Final storage_options: {:?}", redacted_options);
    info!("✓ S3 storage options applied successfully");
    info!(
        "Final Delta Lake storage options configured: {:?}",
        redacted_options
    );

    Ok(aliyun_sts)
}

pub fn build_healthcheck(
    bucket: Option<&str>,
    base_path: &str,
    s3_service: Option<&S3Service>,
    is_cloud_path: bool,
) -> vector::Result<Healthcheck> {
    info!(
        "Building healthcheck for bucket: {:?}, s3_service: {}, base_path: {}, is_cloud_path: {}",
        bucket,
        s3_service.is_some(),
        base_path,
        is_cloud_path
    );

    if let (Some(bucket), Some(_service)) = (bucket, s3_service) {
        info!(
            "S3 configuration detected - using simplified healthcheck for bucket: {}",
            bucket
        );
        // For Delta Lake S3, we'll use a simplified healthcheck that always passes
        // The actual S3 connectivity will be tested during the first write operation
        // This avoids credential issues that can occur during Vector startup
        let healthcheck = Box::pin(async move {
            info!("Delta Lake S3 healthcheck: Skipping detailed S3 connectivity test");
            info!("S3 connectivity will be verified during actual write operations");
            Ok(())
        });
        return Ok(healthcheck);
    }

    // For cloud storage paths (abfss://, gs://) without S3 service,
    // use a simplified healthcheck - connectivity will be verified during writes
    if is_cloud_path {
        let base_path_owned = base_path.to_string();
        info!(
            "Cloud storage path detected - using simplified healthcheck for: {}",
            base_path_owned
        );
        let healthcheck = Box::pin(async move {
            info!(
                "Cloud storage healthcheck: Skipping filesystem test for {}",
                base_path_owned
            );
            info!("Cloud storage connectivity will be verified during actual write operations");
            Ok(())
        });
        return Ok(healthcheck);
    }

    info!("Using local filesystem healthcheck for path: {}", base_path);
    // Local filesystem healthcheck
    let base_path = PathBuf::from(base_path);

    let healthcheck = Box::pin(async move {
        // Check if directory exists and is writable
        if !base_path.exists() {
            if let Err(e) = std::fs::create_dir_all(&base_path) {
                return Err(
                    format!("Failed to create directory {}: {}", base_path.display(), e).into(),
                );
            }
        }

        // Try to create a test file
        let test_file = base_path.join(".healthcheck");
        if let Err(e) = std::fs::write(&test_file, "test") {
            return Err(format!("Failed to write to {}: {}", base_path.display(), e).into());
        }

        // Clean up test file
        let _ = std::fs::remove_file(test_file);

        Ok(())
    });

    Ok(healthcheck)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_storage_options_masks_secrets_without_mutating_original() {
        let mut original = HashMap::new();
        original.insert("AWS_ACCESS_KEY_ID".to_string(), "AKIATEST123456".to_string());
        original.insert(
            "AWS_SECRET_ACCESS_KEY".to_string(),
            "super-secret-key".to_string(),
        );
        original.insert(
            "AWS_SESSION_TOKEN".to_string(),
            "aliyun-sts-session-token".to_string(),
        );
        original.insert("AWS_REGION".to_string(), "us-west-2".to_string());
        original.insert(
            "AWS_ENDPOINT_URL".to_string(),
            "https://oss-example.aliyuncs.com".to_string(),
        );

        let redacted = redact_storage_options_for_log(&original);

        assert_eq!(
            redacted.get("AWS_ACCESS_KEY_ID").map(String::as_str),
            Some(REDACTED)
        );
        assert_eq!(
            redacted.get("AWS_SECRET_ACCESS_KEY").map(String::as_str),
            Some(REDACTED)
        );
        assert_eq!(
            redacted.get("AWS_SESSION_TOKEN").map(String::as_str),
            Some(REDACTED)
        );
        assert_eq!(
            redacted.get("AWS_REGION").map(String::as_str),
            Some("us-west-2")
        );
        assert_eq!(
            redacted.get("AWS_ENDPOINT_URL").map(String::as_str),
            Some(REDACTED)
        );

        // Operational map stays intact for Delta Lake.
        assert_eq!(
            original.get("AWS_SECRET_ACCESS_KEY").map(String::as_str),
            Some("super-secret-key")
        );
        assert_eq!(
            original.get("AWS_SESSION_TOKEN").map(String::as_str),
            Some("aliyun-sts-session-token")
        );
        assert_eq!(
            original.get("AWS_ENDPOINT_URL").map(String::as_str),
            Some("https://oss-example.aliyuncs.com")
        );
    }

    #[test]
    fn sensitive_key_detection_covers_aliyun_aliases() {
        assert!(is_sensitive_storage_option_key("AWS_SECRET_ACCESS_KEY"));
        assert!(is_sensitive_storage_option_key("AWS_SESSION_TOKEN"));
        assert!(is_sensitive_storage_option_key("access_key_secret"));
        assert!(is_sensitive_storage_option_key("security_token"));
        assert!(is_sensitive_storage_option_key("AWS_WEB_IDENTITY_TOKEN_FILE"));
        assert!(is_sensitive_storage_option_key("AWS_ROLE_ARN"));
        assert!(is_sensitive_storage_option_key("AWS_ENDPOINT_URL"));
        assert!(!is_sensitive_storage_option_key("AWS_ROLE_SESSION_NAME"));
        assert!(!is_sensitive_storage_option_key("AWS_REGION"));
    }
}
