CREATE TABLE benchmark_requests (
    request_id UUID PRIMARY KEY,
    gigabytes DOUBLE PRECISION NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

ALTER TABLE benchmark_jobs ADD COLUMN request_id UUID REFERENCES benchmark_requests(request_id);
CREATE INDEX idx_benchmark_jobs_request_id ON benchmark_jobs(request_id);
