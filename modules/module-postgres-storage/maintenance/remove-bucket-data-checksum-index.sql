-- Optional rollback: run outside a transaction.
DROP INDEX CONCURRENTLY IF EXISTS powersync.bucket_data_checksum_index;
