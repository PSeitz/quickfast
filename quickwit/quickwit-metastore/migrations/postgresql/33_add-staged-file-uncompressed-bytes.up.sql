ALTER TABLE staged_files
    ADD COLUMN uncompressed_num_bytes BIGINT NOT NULL DEFAULT 0 CHECK (uncompressed_num_bytes >= 0);
