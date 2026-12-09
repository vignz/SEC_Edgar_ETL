-- Ops tables: manifest, run log, publish state.

CREATE TABLE IF NOT EXISTS ops.manifest (
  manifest_id STRING,
  file_name STRING,
  source STRING,
  url STRING,
  last_modified TIMESTAMP,
  content_length BIGINT,
  etag STRING,
  sha256 STRING,
  downloaded_at TIMESTAMP,
  status STRING,
  parse_status STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ops.run_log (
  run_id STRING,
  job STRING,
  task STRING,
  started TIMESTAMP,
  ended TIMESTAMP,
  rows_in BIGINT,
  rows_out BIGINT,
  status STRING,
  manifest_id STRING,
  error STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ops.publish_state (
  ticker STRING,
  schema_version STRING,
  content_hash STRING,
  published_at TIMESTAMP,
  manifest_id STRING
) USING DELTA;