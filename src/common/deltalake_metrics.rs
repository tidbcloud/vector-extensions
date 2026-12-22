//! Telemetry helpers for Delta Lake sinks (`vector_component_*` metrics).

use metrics::counter;
use vector_lib::event::Event;
use vector_lib::internal_event::{
    error_stage, error_type, ByteSize, BytesSent, ComponentEventsDropped, CountByteSize,
    EventsSent, InternalEventHandle, Protocol, UNINTENTIONAL,
};
use vector_lib::{emit, register, EstimatedJsonEncodedSizeOf};

/// Estimated JSON-encoded byte size for a batch of events.
pub fn events_byte_size(events: &[Event]) -> usize {
    events
        .iter()
        .map(|event| event.estimated_json_encoded_size_of().get())
        .sum()
}

/// Emit successful delivery metrics for a batch written to Delta Lake.
///
/// Produces:
/// - `component_sent_events_total` / `component_sent_event_bytes_total` (`EventsSent`)
/// - `component_sent_bytes_total` (`BytesSent`)
pub fn emit_write_success(events: &[Event]) {
    emit_write_success_sized(events.len(), events_byte_size(events));
}

/// Like [`emit_write_success`], when the caller already consumed the event batch.
pub fn emit_write_success_sized(count: usize, byte_size: usize) {
    if count == 0 {
        return;
    }

    register!(EventsSent { output: None }).emit(CountByteSize(count, byte_size.into()));
    // Cloud object-store writes use HTTPS; local paths still use this protocol tag
    // so the series stays queryable alongside other sinks.
    register!(BytesSent::from(Protocol::HTTPS)).emit(ByteSize(byte_size));
}

/// Emit a writer/request failure that drops events.
///
/// Produces:
/// - `component_errors_total{error_code,error_type,stage}`
/// - `component_discarded_events_total{intentional="false"}`
pub fn emit_write_error(count: usize, error_code: &'static str, reason: &'static str) {
    emit_component_error(
        count,
        error_code,
        error_type::WRITER_FAILED,
        error_stage::SENDING,
        reason,
    );
}

/// Emit a processing/condition failure that drops events (e.g. unsafe path, exhausted retries).
pub fn emit_processing_error(count: usize, error_code: &'static str, reason: &'static str) {
    emit_component_error(
        count,
        error_code,
        error_type::CONDITION_FAILED,
        error_stage::PROCESSING,
        reason,
    );
}

/// Emit a timeout / backpressure drop.
pub fn emit_timeout_drop(count: usize, error_code: &'static str, reason: &'static str) {
    emit_component_error(
        count,
        error_code,
        error_type::TIMED_OUT,
        error_stage::SENDING,
        reason,
    );
}

fn emit_component_error(
    count: usize,
    error_code: &'static str,
    error_type_tag: &'static str,
    stage: &'static str,
    reason: &'static str,
) {
    if count == 0 {
        return;
    }

    counter!(
        "component_errors_total",
        "error_code" => error_code,
        "error_type" => error_type_tag,
        "stage" => stage,
    )
    .increment(1);

    emit!(ComponentEventsDropped::<UNINTENTIONAL> { count, reason });
}

/// Count events nested as `Vec<Vec<Event>>` (topsql_* batch channel payloads).
pub fn count_nested_events(batches: &[Vec<Event>]) -> usize {
    batches.iter().map(Vec::len).sum()
}
