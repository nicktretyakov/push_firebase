use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(Debug, Clone, FromRow)]
pub struct DbPushTask {
    pub id: Uuid,
    pub device_token: String,
    pub title: String,
    pub body: String,
    pub send_at: DateTime<Utc>,
    pub retry_count: i32,
}

pub struct NewPushTask {
    pub campaign_id: Uuid,
    pub device_token: String,
    pub title: String,
    pub body: String,
    pub send_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct CampaignStats {
    pub campaign_id: Uuid,
    pub title: String,
    pub total_expected: i32,
    pub queued: i64,
    pub pending: i64,
    pub processing: i64,
    pub sent: i64,
    pub failed: i64,
    pub created_at: DateTime<Utc>,
}

pub struct PushRepository {
    pool: PgPool,
}

impl PushRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn run_migrations(&self) -> Result<()> {
        let sql = include_str!("../migrations/001_init.sql");
        sqlx::raw_sql(sql).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn create_campaign(
        &self,
        id: Uuid,
        title: &str,
        body: &str,
        total_recipients: i32,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO campaigns (id, title, body, total_recipients)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(id)
        .bind(title)
        .bind(body)
        .bind(total_recipients)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn insert_batch(&self, tasks: &[NewPushTask]) -> Result<u64> {
        if tasks.is_empty() {
            return Ok(0);
        }

        let mut campaign_ids = Vec::with_capacity(tasks.len());
        let mut tokens = Vec::with_capacity(tasks.len());
        let mut titles = Vec::with_capacity(tasks.len());
        let mut bodies = Vec::with_capacity(tasks.len());
        let mut send_ats = Vec::with_capacity(tasks.len());

        for t in tasks {
            campaign_ids.push(t.campaign_id);
            tokens.push(t.device_token.as_str());
            titles.push(t.title.as_str());
            bodies.push(t.body.as_str());
            send_ats.push(t.send_at);
        }

        let result = sqlx::query(
            r#"
            INSERT INTO push_queue (campaign_id, device_token, title, body, send_at)
            SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[], $5::timestamptz[])
            "#,
        )
        .bind(&campaign_ids)
        .bind(&tokens)
        .bind(&titles)
        .bind(&bodies)
        .bind(&send_ats)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    pub async fn fetch_and_lock_batch(&self, batch_size: i64) -> Result<Vec<DbPushTask>> {
        let tasks = sqlx::query_as::<_, DbPushTask>(
            r#"
            WITH next_tasks AS (
                SELECT id
                FROM push_queue
                WHERE status = 'pending'
                  AND send_at <= NOW()
                ORDER BY send_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE push_queue
            SET status = 'processing',
                updated_at = NOW()
            FROM next_tasks
            WHERE push_queue.id = next_tasks.id
            RETURNING 
                push_queue.id,
                push_queue.device_token,
                push_queue.title,
                push_queue.body,
                push_queue.send_at,
                push_queue.retry_count
            "#,
        )
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await?;

        Ok(tasks)
    }

    pub async fn mark_sent(&self, id: Uuid) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE push_queue
            SET status = 'sent',
                updated_at = NOW()
            WHERE id = $1
            "#,
        )
        .bind(id)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn mark_failed(&self, id: Uuid, error_msg: &str) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE push_queue
            SET status = 'failed',
                error_message = $2,
                updated_at = NOW()
            WHERE id = $1
            "#,
        )
        .bind(id)
        .bind(error_msg)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn recover_stuck_tasks(&self, timeout_minutes: i32) -> Result<u64> {
        let result = sqlx::query(
            r#"
            UPDATE push_queue
            SET status = 'pending',
                retry_count = retry_count + 1,
                updated_at = NOW()
            WHERE status = 'processing'
              AND updated_at < NOW() - make_interval(mins => $1)
            "#,
        )
        .bind(timeout_minutes)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    pub async fn get_campaign_stats(&self, campaign_id: Uuid) -> Result<Option<CampaignStats>> {
        let stats = sqlx::query_as::<_, CampaignStats>(
            r#"
            SELECT 
                c.id AS campaign_id,
                c.title,
                c.total_recipients AS total_expected,
                COUNT(q.id) AS queued,
                COUNT(q.id) FILTER (WHERE q.status = 'pending') AS pending,
                COUNT(q.id) FILTER (WHERE q.status = 'processing') AS processing,
                COUNT(q.id) FILTER (WHERE q.status = 'sent') AS sent,
                COUNT(q.id) FILTER (WHERE q.status = 'failed') AS failed,
                c.created_at
            FROM campaigns c
            LEFT JOIN push_queue q ON q.campaign_id = c.id
            WHERE c.id = $1
            GROUP BY c.id
            "#,
        )
        .bind(campaign_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(stats)
    }
}
