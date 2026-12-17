# ShopLite fulfillment worker (r4)

An independent Node.js Kafka consumer with a health endpoint but no public business API.
It consumes order.created and order.cancelled, talks to r3 Catalog/stock/activity and
updates r2 Orders through the internal fulfillment REST API.

`npm ci && npm start` (Node.js 22+). Config: PORT (3004), BIND_HOST (127.0.0.1),
KAFKA_BROKERS (127.0.0.1:9094), KAFKA_GROUP_ID, ORDERS_API_URL, CATALOG_API_URL,
WORKER_KEY, PROCESSING_DELAY_MS. Use a unique Kafka group and isolated broker per run.
The health check reports ready after Kafka joins the consumer group. Stock reservations
and activity writes are idempotent in Catalog; transient dependency failures are not silently
reported as success. End-to-end verification is in the separate functional test repositories.
