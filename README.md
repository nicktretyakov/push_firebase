# FCM Push Scheduler (Rust)

Высокопроизводительный планировщик push-уведомлений поверх Firebase Cloud Messaging HTTP v1 API.

## Возможности
- **FCM HTTP v1 API**: OAuth2 аутентификация через сервисный аккаунт Google (`yup-oauth2`).
- **Отказоустойчивость**: экспоненциальный backoff с jitter (`backon`) и глобальная пауза всех воркеров при `HTTP 429 Retry-After`.
- **ML-оптимизация времени отправки**: батчевый инференс через ONNX Runtime (`ort v2.0.0-rc.15`) с эвристическим fallback.
- **PostgreSQL очередь**: массовая вставка через `UNNEST`, безопасная блокировка батчей через `FOR UPDATE SKIP LOCKED` и восстановление зависших задач.
- **HTTP API (`axum`) & Prometheus**: эндпоинты для запуска кампаний, отслеживания статистики и выгрузки метрик `/metrics`.

## Быстрый старт
1. Скопируйте `.env.example` в `.env` и заполните переменные.
2. Положите JSON-ключ сервисного аккаунта Firebase в `./service-account.json`.
3. Соберите и запустите:
   ```bash
   cargo build --release
   cargo run --release
   ```
