-- Run one batch per transaction after draining writers of legacy marks.
WITH batch AS MATERIALIZED (
  SELECT file_id, id
    FROM public.file_data
   WHERE deleted_at IS NOT NULL
   ORDER BY deleted_at, file_id, id
   LIMIT 1000
), cleared AS (
  UPDATE public.file_data AS d SET deleted_at = NULL
    FROM batch AS b
   WHERE d.file_id = b.file_id AND d.id = b.id AND d.deleted_at IS NOT NULL
   RETURNING d.id
)
SELECT count(*) AS cleared FROM cleared;
