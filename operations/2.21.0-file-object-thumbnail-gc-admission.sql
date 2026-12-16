-- Run one transaction per page with these transaction-local settings:
-- penpot.object_thumbnail_gc_after_file_id (empty on the first page),
-- penpot.object_thumbnail_gc_through_file_id (inclusive; empty for no upper bound),
-- penpot.object_thumbnail_gc_batch_size, and penpot.object_thumbnail_gc_clean_delay (e.g. '48 hours').
WITH input AS MATERIALIZED (
  SELECT NULLIF(current_setting('penpot.object_thumbnail_gc_after_file_id'), '')::uuid AS after_id,
         COALESCE(NULLIF(current_setting('penpot.object_thumbnail_gc_through_file_id'), '')::uuid,
                  'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid) AS through_id,
         LEAST(GREATEST(current_setting('penpot.object_thumbnail_gc_batch_size')::integer, 1), 1000) AS batch_size,
         current_setting('penpot.object_thumbnail_gc_clean_delay')::interval AS clean_delay
), page AS MATERIALIZED (
  SELECT f.id
    FROM public.file f
   WHERE f.id >= (SELECT COALESCE(after_id, '00000000-0000-0000-0000-000000000000'::uuid) FROM input)
     AND f.id IS DISTINCT FROM (SELECT after_id FROM input)
     AND f.id <= (SELECT through_id FROM input)
   ORDER BY f.id
   LIMIT (SELECT batch_size FROM input)
), locked AS MATERIALIZED (
  SELECT f.id, f.modified_at
    FROM page JOIN public.file f USING (id)
   WHERE EXISTS (
     SELECT 1 FROM public.file_tagged_object_thumbnail t WHERE t.file_id = f.id AND t.deleted_at IS NULL
   )
   ORDER BY f.id
   FOR SHARE OF f NOWAIT
), registered AS (
  INSERT INTO public.file_gc_pending (file_id, gc, next_attempt_at)
  SELECT locked.id, 'object-thumbnail', locked.modified_at + input.clean_delay
    FROM locked CROSS JOIN input
   ORDER BY locked.id
  ON CONFLICT (file_id, gc) DO NOTHING
  RETURNING file_id
)
SELECT (SELECT count(*) FROM page) AS scanned,
       (SELECT count(*) FROM registered) AS inserted,
       (SELECT id FROM page ORDER BY id DESC LIMIT 1) AS next_file_id;
