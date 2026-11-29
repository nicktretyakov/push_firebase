use anyhow::Result;
use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use std::time::Duration;

pub fn init_prometheus() -> Result<PrometheusHandle> {
    let latency_buckets = [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Full("fcm_request_duration_seconds".to_string()),
            &latency_buckets,
        )?
        .install_recorder()?;

    describe_counter!(
        "fcm_notifications_total",
        "Total push notification attempts sent to Firebase"
    );
    describe_counter!(
        "fcm_retries_total",
        "Total retry attempts on transient errors"
    );
    describe_counter!(
        "fcm_rate_limit_pauses_total",
        "Total global pauses triggered by HTTP 429 Retry-After"
    );
    describe_histogram!(
        "fcm_request_duration_seconds",
        "HTTP request latency to Firebase Cloud Messaging in seconds"
    );
    describe_gauge!(
        "fcm_active_workers",
        "Current number of active workers executing requests"
    );

    Ok(handle)
}

pub fn record_fcm_success(duration: Duration) {
    counter!("fcm_notifications_total", "status" => "success", "code" => "200").increment(1);
    histogram!("fcm_request_duration_seconds").record(duration.as_secs_f64());
}

pub fn record_fcm_error(status_type: &'static str, http_code: &str, duration: Duration) {
    counter!(
        "fcm_notifications_total",
        "status" => status_type,
        "code" => http_code.to_string()
    )
    .increment(1);
    histogram!("fcm_request_duration_seconds").record(duration.as_secs_f64());
}

pub fn record_fcm_retry() {
    counter!("fcm_retries_total").increment(1);
}

pub fn record_rate_limit_pause() {
    counter!("fcm_rate_limit_pauses_total").increment(1);
}

pub fn inc_active_workers() {
    gauge!("fcm_active_workers").increment(1.0);
}

pub fn dec_active_workers() {
    gauge!("fcm_active_workers").decrement(1.0);
}
