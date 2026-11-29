use anyhow::{anyhow, Context, Result};
use backon::{ExponentialBuilder, Retryable};
use chrono::{DateTime, Utc};
use reqwest::{header::RETRY_AFTER, Client, StatusCode};
use serde::Serialize;
use std::{
    env,
    time::{Duration, Instant as StdInstant, SystemTime},
};
use tokio::{
    sync::RwLock,
    time::{sleep_until, Instant},
};
use yup_oauth2::{
    authenticator::DefaultAuthenticator, read_service_account_key, ServiceAccountAuthenticator,
};

use crate::telemetry;

#[derive(Serialize)]
struct FcmV1Request {
    message: FcmMessage,
}

#[derive(Serialize)]
struct FcmMessage {
    token: String,
    notification: Notification,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct Notification {
    title: String,
    body: String,
}

#[derive(Clone, Debug)]
pub struct ScheduledPush {
    pub device_token: String,
    pub title: String,
    pub body: String,
    pub send_at: DateTime<Utc>,
}

#[derive(Debug)]
enum PushError {
    Transient(String),
    Permanent(String),
}

impl std::fmt::Display for PushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PushError::Transient(msg) => write!(f, "Transient error: {}", msg),
            PushError::Permanent(msg) => write!(f, "Permanent error: {}", msg),
        }
    }
}

impl std::error::Error for PushError {}

pub struct PushScheduler {
    client: Client,
    fcm_url: String,
    auth: DefaultAuthenticator,
    paused_until: RwLock<Option<Instant>>,
}

impl PushScheduler {
    pub async fn new() -> Result<Self> {
        dotenv::dotenv().ok();

        let project_id = env::var("FIREBASE_PROJECT_ID")
            .context("FIREBASE_PROJECT_ID must be set in .env")?;
        let credentials_path = env::var("GOOGLE_APPLICATION_CREDENTIALS")
            .context("GOOGLE_APPLICATION_CREDENTIALS must be set in .env")?;

        let sa_key = read_service_account_key(&credentials_path)
            .await
            .context("Failed to read service account key file")?;
        let auth = ServiceAccountAuthenticator::builder(sa_key).build().await?;

        let fcm_url = format!(
            "https://fcm.googleapis.com/v1/projects/{}/messages:send",
            project_id
        );

        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5))
            .build()?;

        Ok(Self {
            client,
            fcm_url,
            auth,
            paused_until: RwLock::new(None),
        })
    }

    async fn wait_if_paused(&self) {
        let pause_target = *self.paused_until.read().await;
        if let Some(target) = pause_target {
            if target > Instant::now() {
                sleep_until(target).await;
            }
        }
    }

    async fn set_global_pause(&self, duration: Duration) {
        let new_target = Instant::now() + duration;
        let mut guard = self.paused_until.write().await;

        match *guard {
            Some(existing) if existing >= new_target => {}
            _ => {
                eprintln!(
                    "[PAUSE] Global pause enabled for all workers for {:?}",
                    duration
                );
                *guard = Some(new_target);
            }
        }
    }

    fn parse_retry_after(header_val: Option<&reqwest::header::HeaderValue>) -> Duration {
        const DEFAULT_PAUSE: Duration = Duration::from_secs(5);

        let Some(val) = header_val else {
            return DEFAULT_PAUSE;
        };
        let Ok(s) = val.to_str() else {
            return DEFAULT_PAUSE;
        };

        if let Ok(secs) = s.trim().parse::<u64>() {
            return Duration::from_secs(secs);
        }

        if let Ok(target_sys_time) = httpdate::parse_http_date(s.trim()) {
            if let Ok(duration) = target_sys_time.duration_since(SystemTime::now()) {
                return duration;
            }
        }

        DEFAULT_PAUSE
    }

    pub async fn send_push(&self, task: &ScheduledPush) -> Result<()> {
        let retry_strategy = ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(500))
            .with_max_delay(Duration::from_secs(30))
            .with_max_times(5)
            .with_jitter();

        let result = (|| async { self.send_push_attempt(task).await })
            .retry(retry_strategy)
            .when(|err| matches!(err, PushError::Transient(_)))
            .notify(|err, dur: Duration| {
                telemetry::record_fcm_retry();
                eprintln!(
                    "[RETRY] Token {}: {}. Retrying in {:?}...",
                    task.device_token, err, dur
                );
            })
            .await;

        match result {
            Ok(_) => Ok(()),
            Err(PushError::Permanent(msg)) => Err(anyhow!(msg)),
            Err(PushError::Transient(msg)) => Err(anyhow!(msg)),
        }
    }

    async fn send_push_attempt(&self, task: &ScheduledPush) -> std::result::Result<(), PushError> {
        self.wait_if_paused().await;

        telemetry::inc_active_workers();
        let start_time = StdInstant::now();

        let res = self.execute_http_request(task, start_time).await;

        telemetry::dec_active_workers();
        res
    }

    async fn execute_http_request(
        &self,
        task: &ScheduledPush,
        start_time: StdInstant,
    ) -> std::result::Result<(), PushError> {
        let scopes = &["https://www.googleapis.com/auth/firebase.messaging"];
        let token = self.auth.token(scopes).await.map_err(|e| {
            telemetry::record_fcm_error("oauth_error", "0", start_time.elapsed());
            PushError::Transient(format!("OAuth2 error: {}", e))
        })?;

        let access_token = token.token().ok_or_else(|| {
            telemetry::record_fcm_error("oauth_empty", "0", start_time.elapsed());
            PushError::Permanent("Empty OAuth2 token".to_string())
        })?;

        let payload = FcmV1Request {
            message: FcmMessage {
                token: task.device_token.clone(),
                notification: Notification {
                    title: task.title.clone(),
                    body: task.body.clone(),
                },
                data: None,
            },
        };

        let response = self
            .client
            .post(&self.fcm_url)
            .bearer_auth(access_token)
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                telemetry::record_fcm_error("network_error", "0", start_time.elapsed());
                PushError::Transient(format!("Network error: {}", e))
            })?;

        let elapsed = start_time.elapsed();
        let status = response.status();
        let code_str = status.as_u16().to_string();

        if status.is_success() {
            telemetry::record_fcm_success(elapsed);
            return Ok(());
        }

        if status == StatusCode::TOO_MANY_REQUESTS {
            let pause_duration = Self::parse_retry_after(response.headers().get(RETRY_AFTER));
            self.set_global_pause(pause_duration).await;

            telemetry::record_rate_limit_pause();
            telemetry::record_fcm_error("rate_limit", &code_str, elapsed);

            let err_text = response.text().await.unwrap_or_default();
            return Err(PushError::Transient(format!("HTTP 429: {}", err_text)));
        }

        let err_text = response.text().await.unwrap_or_default();

        match status {
            StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => {
                telemetry::record_fcm_error("server_error", &code_str, elapsed);
                Err(PushError::Transient(format!("HTTP {}: {}", status, err_text)))
            }
            _ => {
                telemetry::record_fcm_error("client_error", &code_str, elapsed);
                Err(PushError::Permanent(format!("HTTP {}: {}", status, err_text)))
            }
        }
    }
}
