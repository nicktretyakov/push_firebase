mod api;
mod db;
mod ml_scheduler;
mod push_scheduler;
mod telemetry;

use anyhow::{Context, Result};
use sqlx::postgres::PgPoolOptions;
use std::{env, sync::Arc, time::Duration};
use tokio::{net::TcpListener, signal, sync::Semaphore, time::sleep};

use crate::{
    api::{create_router, AppState},
    db::PushRepository,
    ml_scheduler::MlSendTimeOptimizer,
    push_scheduler::{PushScheduler, ScheduledPush},
};

#[tokio::main]
async fn main() -> Result<()> {
    dotenv::dotenv().ok();

    let metrics_handle = telemetry::init_prometheus()?;

    let database_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&database_url)
        .await
        .context("Failed to connect to PostgreSQL")?;

    let repo = Arc::new(PushRepository::new(pool));
    repo.run_migrations()
        .await
        .context("Failed to apply database migrations")?;

    let model_path = env::var("ONNX_MODEL_PATH")
        .unwrap_or_else(|_| "./models/send_time_model.onnx".to_string());
    let ml_optimizer = Arc::new(MlSendTimeOptimizer::new(&model_path)?);

    let push_scheduler = Arc::new(PushScheduler::new().await?);

    let max_workers: usize = env::var("MAX_CONCURRENT_WORKERS")
        .unwrap_or_else(|_| "100".to_string())
        .parse()
        .unwrap_or(100);

    let poller_repo = Arc::clone(&repo);
    let poller_scheduler = Arc::clone(&push_scheduler);
    tokio::spawn(async move {
        run_db_poller(poller_repo, poller_scheduler, max_workers).await;
    });

    let recovery_repo = Arc::clone(&repo);
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(60)).await;
            if let Ok(count) = recovery_repo.recover_stuck_tasks(5).await {
                if count > 0 {
                    println!("[RECOVERY] Re-queued {} stuck tasks", count);
                }
            }
        }
    });

    let api_key = Arc::new(env::var("INTERNAL_API_KEY").context("INTERNAL_API_KEY must be set")?);
    let app_state = AppState {
        repo,
        ml_optimizer,
        api_key,
        metrics_handle,
    };

    let app = create_router(app_state);
    let addr = env::var("SERVER_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let listener = TcpListener::bind(&addr).await?;
    println!("HTTP API listening on http://{}", addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

async fn run_db_poller(
    repo: Arc<PushRepository>,
    scheduler: Arc<PushScheduler>,
    max_concurrent_workers: usize,
) {
    let semaphore = Arc::new(Semaphore::new(max_concurrent_workers));

    loop {
        match repo.fetch_and_lock_batch(500).await {
            Ok(tasks) if tasks.is_empty() => {
                sleep(Duration::from_millis(200)).await;
            }
            Ok(tasks) => {
                for task in tasks {
                    let permit = Arc::clone(&semaphore).acquire_owned().await.unwrap();
                    let scheduler_clone = Arc::clone(&scheduler);
                    let repo_clone = Arc::clone(&repo);

                    tokio::spawn(async move {
                        let scheduled_push = ScheduledPush {
                            device_token: task.device_token.clone(),
                            title: task.title.clone(),
                            body: task.body.clone(),
                            send_at: task.send_at,
                        };

                        match scheduler_clone.send_push(&scheduled_push).await {
                            Ok(_) => {
                                let _ = repo_clone.mark_sent(task.id).await;
                            }
                            Err(e) => {
                                let _ = repo_clone.mark_failed(task.id, &e.to_string()).await;
                            }
                        }

                        drop(permit);
                    });
                }
            }
            Err(e) => {
                eprintln!("[DB ERR] Error fetching tasks from PostgreSQL: {:?}", e);
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    println!("Shutdown signal received, stopping server...");
}
