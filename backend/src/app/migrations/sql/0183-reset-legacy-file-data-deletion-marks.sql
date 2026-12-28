UPDATE file_data SET deleted_at = NULL WHERE deleted_at IS NOT NULL;
