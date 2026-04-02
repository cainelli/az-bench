CREATE TABLE pod_registry (
    pod_name VARCHAR(255) PRIMARY KEY,
    node_name VARCHAR(255),
    db_server_addr VARCHAR(255),
    db_server_port VARCHAR(10),
    aurora_instance_id VARCHAR(255),
    last_heartbeat TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE benchmark_jobs (
    batch_id UUID PRIMARY KEY,
    pod_name VARCHAR(255) NOT NULL,
    node_name VARCHAR(255),
    db_instance_addr VARCHAR(255),
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    phase VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    requested_bytes BIGINT NOT NULL,
    total_rows BIGINT NOT NULL,
    written_rows BIGINT NOT NULL DEFAULT 0,
    read_rows BIGINT NOT NULL DEFAULT 0,
    write_rows_per_second DOUBLE PRECISION NOT NULL DEFAULT 0,
    write_mb_per_second DOUBLE PRECISION NOT NULL DEFAULT 0,
    write_duration_ms BIGINT NOT NULL DEFAULT 0,
    read_rows_per_second DOUBLE PRECISION NOT NULL DEFAULT 0,
    read_mb_per_second DOUBLE PRECISION NOT NULL DEFAULT 0,
    read_duration_ms BIGINT NOT NULL DEFAULT 0,
    error TEXT,
    started_at TIMESTAMP NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMP
);
