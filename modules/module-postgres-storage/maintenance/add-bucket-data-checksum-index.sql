-- Optional: run against the bucket storage database, outside a transaction.
-- Deliberately not part of automatic storage migrations.
CREATE INDEX CONCURRENTLY bucket_data_checksum_index
  ON powersync.bucket_data (group_id, bucket_name, op_id)
  INCLUDE (checksum, op);
