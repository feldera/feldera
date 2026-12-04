-- A staged program is compiled while the pipeline keeps running its active program,
-- and replaces the active program at the next start. All columns are NULL when no
-- program is staged; `staged_program_version` is the marker.
ALTER TABLE pipeline
    ADD COLUMN staged_program_code VARCHAR NULL,
    ADD COLUMN staged_udf_rust VARCHAR NULL,
    ADD COLUMN staged_udf_toml VARCHAR NULL,
    ADD COLUMN staged_program_config VARCHAR NULL,
    ADD COLUMN staged_platform_version VARCHAR NULL,
    ADD COLUMN staged_program_version BIGINT NULL,
    ADD COLUMN staged_program_status VARCHAR NULL,
    ADD COLUMN staged_program_status_since TIMESTAMP WITH TIME ZONE NULL,
    ADD COLUMN staged_program_error VARCHAR NULL,
    ADD COLUMN staged_program_info VARCHAR NULL,
    ADD COLUMN staged_program_binary_source_checksum VARCHAR NULL,
    ADD COLUMN staged_program_binary_integrity_checksum VARCHAR NULL,
    ADD COLUMN staged_program_info_integrity_checksum VARCHAR NULL,
    -- Highest program version ever assigned, so a discarded or replaced program's version is
    -- never reused while a compilation of it may still be running.
    ADD COLUMN max_program_version BIGINT NOT NULL DEFAULT 0;

-- The compiler workers poll for staged programs. Only rows with a staged program are indexed.
CREATE INDEX pipeline_staged_program_status ON pipeline (staged_program_status)
    WHERE staged_program_status IS NOT NULL;
