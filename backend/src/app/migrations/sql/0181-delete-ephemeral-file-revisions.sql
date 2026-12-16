DELETE FROM file_change AS c
  USING file AS f
 WHERE c.file_id = f.id
   AND c.kind = 2
   AND c.label IS NULL
   AND c.deleted_at IS NOT NULL
   AND c.deleted_at IS DISTINCT FROM f.deleted_at
   AND NOT EXISTS (
     SELECT 1 FROM file_data AS d
      WHERE d.file_id = c.file_id AND d.id = c.id AND d.type = 'revision'
   );
