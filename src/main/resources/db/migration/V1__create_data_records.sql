CREATE TABLE data_records (
    id BIGSERIAL PRIMARY KEY,
    batch_id UUID NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_data_records_batch_id ON data_records(batch_id);
