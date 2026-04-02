ALTER TABLE pod_registry ADD COLUMN IF NOT EXISTS db_availability_zone VARCHAR(50);
ALTER TABLE pod_registry ADD COLUMN IF NOT EXISTS pod_availability_zone VARCHAR(50);

ALTER TABLE benchmark_jobs ADD COLUMN IF NOT EXISTS read_db_instance_addr VARCHAR(255);
