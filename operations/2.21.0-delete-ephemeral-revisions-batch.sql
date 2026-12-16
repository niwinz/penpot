-- Run one batch per transaction after classifying kind and draining legacy writers.
WITH batch AS MATERIALIZED (
  SELECT c.file_id, c.id, c.deleted_at
    FROM public.file_change AS c
    JOIN public.file AS f ON f.id = c.file_id
   WHERE c.kind = 2
     AND c.label IS NULL
     AND c.deleted_at IS NOT NULL
     AND c.deleted_at IS DISTINCT FROM f.deleted_at
     AND NOT EXISTS (
       SELECT 1 FROM public.file_data AS d
        WHERE d.file_id = c.file_id AND d.id = c.id AND d.type = 'revision'
     )
   ORDER BY c.deleted_at, c.file_id, c.id
   LIMIT 1000
), removed AS (
  DELETE FROM public.file_change AS c
    USING batch AS b, public.file AS f
   WHERE c.file_id = b.file_id AND c.id = b.id
     AND f.id = c.file_id
     AND c.kind = 2
     AND c.label IS NULL
     AND c.deleted_at = b.deleted_at
     AND c.deleted_at IS DISTINCT FROM f.deleted_at
     AND NOT EXISTS (
       SELECT 1 FROM public.file_data AS d
        WHERE d.file_id = c.file_id AND d.id = c.id AND d.type = 'revision'
     )
   RETURNING c.id
)
SELECT count(*) AS removed FROM removed;
