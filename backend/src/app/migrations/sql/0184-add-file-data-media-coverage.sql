ALTER TABLE file_data_refs ADD COLUMN media_complete boolean;

COMMENT ON COLUMN file_data_refs.media_complete IS
  'Historical payload media coverage: NULL = uncertified, false = partial, true = complete. Always NULL for main.';
