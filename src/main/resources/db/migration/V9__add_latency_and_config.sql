ALTER TABLE benchmark_jobs ADD COLUMN IF NOT EXISTS writer_latency_ms DOUBLE PRECISION;
ALTER TABLE benchmark_jobs ADD COLUMN IF NOT EXISTS reader_latency_ms DOUBLE PRECISION;
ALTER TABLE benchmark_requests ADD COLUMN IF NOT EXISTS connection_config TEXT;
