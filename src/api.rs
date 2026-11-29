use axum::{
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use metrics_exporter_prometheus::PrometheusHandle;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

use crate::{
    db::{NewPushTask, PushRepository},
    ml_scheduler::{MlSendTimeOptimizer, UserFeatures},
};

#[derive(Clone)]
pub struct AppState {
    pub repo: Arc<PushRepository>,
    pub ml_optimizer: Arc<MlSendTimeOptimizer>,
    pub api_key: Arc<String>,
    pub metrics_handle: PrometheusHandle,
}

#[derive(Deserialize)]
pub struct CreateCampaignRequest {
    pub title: String,
    pub body: String,
    pub fixed_send_at: Option<DateTime<Utc>>,
    pub recipients: Vec<RecipientDto>,
}

#[derive(Deserialize)]
pub struct RecipientDto {
    pub device_token: String,
    pub features: Option<UserFeaturesDto>,
}

#[derive(Deserialize)]
pub struct UserFeaturesDto {
    pub local_hour: f32,
    pub day_of_week: f32,
    pub open_rate_30d: f32,
    pub avg_session_mins: f32,
    pub hours_since_last_seen: f32,
}

#[derive(Serialize)]
pub struct CampaignResponse {
    pub campaign_id: Uuid,
    pub accepted_recipients: usize,
    pub status: String,
}

async fn auth_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|val| val.to_str().ok());

    let Some(header_str) = auth_header else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let Some(token) = header_str.strip_prefix("Bearer ") else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    if token.trim() != state.api_key.as_str() {
        return Err(StatusCode::FORBIDDEN);
    }

    Ok(next.run(req).await)
}

pub fn create_router(state: AppState) -> Router {
    let protected_routes = Router::new()
        .route("/campaigns", post(create_campaign))
        .route("/campaigns/:id/stats", get(get_campaign_stats))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    Router::new()
        .route("/health", get(health_check))
        .route(
            "/metrics",
            get(|State(state): State<AppState>| async move { state.metrics_handle.render() }),
        )
        .nest("/api/v1", protected_routes)
        .layer(DefaultBodyLimit::max(50 * 1024 * 1024))
        .with_state(state)
}

async fn health_check() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

async fn get_campaign_stats(
    State(state): State<AppState>,
    Path(campaign_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    match state.repo.get_campaign_stats(campaign_id).await {
        Ok(Some(stats)) => Ok((StatusCode::OK, Json(stats))),
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            format!("Campaign {} not found", campaign_id),
        )),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Database error: {}", e),
        )),
    }
}

async fn create_campaign(
    State(state): State<AppState>,
    Json(payload): Json<CreateCampaignRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if payload.recipients.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Recipients list cannot be empty".to_string(),
        ));
    }

    if payload.title.trim().is_empty() || payload.body.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Title and body are required".to_string(),
        ));
    }

    let campaign_id = Uuid::new_v4();
    let accepted_count = payload.recipients.len();

    state
        .repo
        .create_campaign(
            campaign_id,
            &payload.title,
            &payload.body,
            accepted_count as i32,
        )
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to create campaign: {}", e),
            )
        })?;

    tokio::spawn(async move {
        if let Err(e) = process_campaign_background(state, campaign_id, payload).await {
            eprintln!(
                "[API ERR] Background processing error for campaign {}: {:?}",
                campaign_id, e
            );
        }
    });

    Ok((
        StatusCode::ACCEPTED,
        Json(CampaignResponse {
            campaign_id,
            accepted_recipients: accepted_count,
            status: "processing".to_string(),
        }),
    ))
}

async fn process_campaign_background(
    state: AppState,
    campaign_id: Uuid,
    payload: CreateCampaignRequest,
) -> anyhow::Result<()> {
    const BATCH_SIZE: usize = 1024;
    let base_time = Utc::now();

    for chunk in payload.recipients.chunks(BATCH_SIZE) {
        let mut ready_tasks = Vec::with_capacity(chunk.len());

        if let Some(fixed_time) = payload.fixed_send_at {
            for r in chunk {
                ready_tasks.push(NewPushTask {
                    campaign_id,
                    device_token: r.device_token.clone(),
                    title: payload.title.clone(),
                    body: payload.body.clone(),
                    send_at: fixed_time,
                });
            }
        } else {
            let features_batch: Vec<UserFeatures> = chunk
                .iter()
                .map(|r| {
                    let f = r.features.as_ref();
                    UserFeatures {
                        local_hour: f.map(|x| x.local_hour).unwrap_or(12.0),
                        day_of_week: f.map(|x| x.day_of_week).unwrap_or(2.0),
                        open_rate_30d: f.map(|x| x.open_rate_30d).unwrap_or(0.15),
                        avg_session_mins: f.map(|x| x.avg_session_mins).unwrap_or(5.0),
                        hours_since_last_seen: f.map(|x| x.hours_since_last_seen).unwrap_or(24.0),
                    }
                })
                .collect();

            let optimizer = Arc::clone(&state.ml_optimizer);
            let predicted_times = tokio::task::spawn_blocking(move || {
                optimizer.predict_batch(&features_batch, base_time)
            })
            .await??;

            for (r, send_at) in chunk.iter().zip(predicted_times.into_iter()) {
                ready_tasks.push(NewPushTask {
                    campaign_id,
                    device_token: r.device_token.clone(),
                    title: payload.title.clone(),
                    body: payload.body.clone(),
                    send_at,
                });
            }
        }

        state.repo.insert_batch(&ready_tasks).await?;
    }

    println!(
        "[API] Campaign {} ({} recipients) queued in DB",
        campaign_id,
        payload.recipients.len()
    );
    Ok(())
}
