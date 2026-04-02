ALTER TABLE pod_registry ADD COLUMN IF NOT EXISTS reader_db_server_addr VARCHAR(255);
ALTER TABLE pod_registry ADD COLUMN IF NOT EXISTS reader_aurora_instance_id VARCHAR(255);
ALTER TABLE pod_registry ADD COLUMN IF NOT EXISTS reader_db_availability_zone VARCHAR(50);
