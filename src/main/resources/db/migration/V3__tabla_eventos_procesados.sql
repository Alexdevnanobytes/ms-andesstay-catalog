-- Idempotencia de los consumidores Kafka: un evento (eventId) se procesa una sola vez.
-- Tabla propia de catalog (reservations tiene la suya) porque ambos servicios comparten la base.
CREATE TABLE IF NOT EXISTS as_catalog_processed_events (
    event_id      VARCHAR(36)  NOT NULL,
    event_type    VARCHAR(40)  NOT NULL,
    aggregate_id  VARCHAR(36)  NOT NULL,
    outcome       VARCHAR(200) NOT NULL,
    processed_at  TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    CONSTRAINT as_catalog_processed_events_pkey PRIMARY KEY (event_id)
);

CREATE INDEX IF NOT EXISTS idx_as_catalog_processed_events_at
    ON as_catalog_processed_events (processed_at DESC);
