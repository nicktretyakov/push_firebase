use anyhow::{anyhow, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use ort::{
    session::{builder::GraphOptimizationLevel, Session},
    value::Tensor,
};
use std::{path::Path, sync::Mutex};

pub struct UserFeatures {
    pub local_hour: f32,
    pub day_of_week: f32,
    pub open_rate_30d: f32,
    pub avg_session_mins: f32,
    pub hours_since_last_seen: f32,
}

pub struct MlSendTimeOptimizer {
    session: Option<Mutex<Session>>,
}

impl MlSendTimeOptimizer {
    pub fn new(model_path: &str) -> Result<Self> {
        if !Path::new(model_path).exists() {
            eprintln!(
                "[ML WARN] Файл модели '{}' не найден. Используется эвристический fallback.",
                model_path
            );
            return Ok(Self { session: None });
        }

        let env = ort::init()
            .with_name("fcm_push_scheduler")
            .build()
            .map_err(|e| anyhow!("Ошибка инициализации ORT Environment: {}", e))?;

        let session = Session::builder(&env)
            .map_err(|e| anyhow!("Ошибка создания SessionBuilder: {}", e))?
            .with_optimization_level(GraphOptimizationLevel::Level3)
            .map_err(|e| anyhow!("Ошибка настройки оптимизации: {}", e))?
            .with_intra_threads(4)
            .map_err(|e| anyhow!("Ошибка настройки потоков: {}", e))?
            .commit_from_file(model_path)
            .map_err(|e| anyhow!("Не удалось загрузить ONNX-модель: {}", e))?;

        println!("[ML OK] ONNX-модель успешно загружена из {}", model_path);

        Ok(Self {
            session: Some(Mutex::new(session)),
        })
    }

    pub fn predict_batch(
        &self,
        batch: &[UserFeatures],
        base_time: DateTime<Utc>,
    ) -> Result<Vec<DateTime<Utc>>> {
        let batch_size = batch.len();
        if batch_size == 0 {
            return Ok(Vec::new());
        }

        let Some(session_mutex) = &self.session else {
            let results = batch
                .iter()
                .map(|f| {
                    let delay_mins = if f.local_hour >= 22.0 || f.local_hour < 8.0 {
                        480
                    } else {
                        0
                    };
                    base_time + ChronoDuration::minutes(delay_mins)
                })
                .collect();
            return Ok(results);
        };

        const NUM_FEATURES: usize = 5;
        let mut flat_features = Vec::with_capacity(batch_size * NUM_FEATURES);
        for f in batch {
            flat_features.push(f.local_hour);
            flat_features.push(f.day_of_week);
            flat_features.push(f.open_rate_30d);
            flat_features.push(f.avg_session_mins);
            flat_features.push(f.hours_since_last_seen);
        }

        let input_tensor = Tensor::from_array((vec![batch_size, NUM_FEATURES], flat_features))
            .map_err(|e| anyhow!("Ошибка создания входного тензора: {}", e))?;

        let mut session = session_mutex
            .lock()
            .map_err(|_| anyhow!("Ошибка блокировки ML-сессии"))?;

        let outputs = session
            .run(ort::inputs!["float_input" => input_tensor])
            .map_err(|e| anyhow!("Ошибка выполнения инференса: {}", e))?;

        let (_, predicted_slice) = outputs[0]
            .try_extract_tensor::<f32>()
            .map_err(|e| anyhow!("Ошибка извлечения выходного тензора: {}", e))?;

        let results = predicted_slice
            .iter()
            .map(|&raw_delay| {
                let delay_minutes = raw_delay.clamp(0.0, 720.0) as i64;
                base_time + ChronoDuration::minutes(delay_minutes)
            })
            .collect();

        Ok(results)
    }
}
