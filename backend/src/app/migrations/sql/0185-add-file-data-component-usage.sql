-- Leave existing rows at their initial NULL generation. Setting a volatile
-- default separately gives new rows fresh UUIDs without rewriting file_data.
ALTER TABLE file_data ADD COLUMN component_usage_version uuid;
ALTER TABLE file_data ALTER COLUMN component_usage_version SET DEFAULT gen_random_uuid();

CREATE FUNCTION rotate_file_data_component_usage_version()
RETURNS trigger AS $$
BEGIN
  NEW.component_usage_version := gen_random_uuid();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- All application replacements, including older binaries, SET modified_at.
-- Use that to distinguish a replacement that looks like offload, even when
-- the timestamp itself is unchanged. Pinning also SETs modified_at, but
-- does not change location.
CREATE TRIGGER file_data__component_usage_replace__tgr
BEFORE UPDATE OF modified_at ON file_data
FOR EACH ROW
WHEN (OLD.backend = 'db' AND OLD.data IS NOT NULL AND OLD.storage_object_id IS NULL
      AND NEW.backend = 'storage' AND NEW.data IS NULL AND NEW.storage_object_id IS NOT NULL
      AND NEW.type = OLD.type AND NEW.metadata IS NOT DISTINCT FROM OLD.metadata)
EXECUTE FUNCTION rotate_file_data_component_usage_version();

-- Also cover direct SQL replacements. The location-only attach performed by
-- offload has this exact shape and does not SET modified_at. Maintenance
-- moving to Storage with different bytes must SET modified_at as well.
CREATE TRIGGER file_data__component_usage_sql__tgr
BEFORE UPDATE OF data, backend, storage_object_id, metadata, type ON file_data
FOR EACH ROW
WHEN ((OLD.backend = 'db' AND OLD.data IS NOT NULL AND OLD.storage_object_id IS NULL
       AND NEW.backend = 'storage' AND NEW.data IS NULL AND NEW.storage_object_id IS NOT NULL
       AND NEW.type = OLD.type AND NEW.metadata IS NOT DISTINCT FROM OLD.metadata) IS NOT TRUE)
EXECUTE FUNCTION rotate_file_data_component_usage_version();

CREATE TABLE file_data_component_usage (
  file_id        uuid  NOT NULL,
  file_data_id   uuid  NOT NULL,
  source_version uuid,
  dependencies   jsonb NOT NULL,
  evidence       jsonb NOT NULL,
  read_error     boolean NOT NULL,
  PRIMARY KEY (file_id, file_data_id),
  FOREIGN KEY (file_id, file_data_id)
    REFERENCES file_data (file_id, id) ON DELETE CASCADE DEFERRABLE
);
