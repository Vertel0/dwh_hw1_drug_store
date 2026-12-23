-- Raw-слой в бакете S3/MinIO: s3://raw/
CREATE SCHEMA IF NOT EXISTS iceberg.raw
WITH (location = 's3://raw/');

CREATE TABLE IF NOT EXISTS iceberg.raw.cdc_events (
    topic VARCHAR NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    source_system VARCHAR NOT NULL,
    source_table VARCHAR NOT NULL,
    event_key VARCHAR NOT NULL,
    op VARCHAR NOT NULL,
    payload VARCHAR NOT NULL,
    ingested_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['source_system', 'day(ingested_at)'],
    sorted_by = ARRAY['topic', 'partition_id', 'kafka_offset']
);
