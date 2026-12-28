-- Execute both statements separately, in order, on the same connection and in
-- one READ COMMITTED transaction. Set penpot.thumbnail_gc_after_file_id (empty
-- for the first page) and penpot.thumbnail_gc_batch_size before executing.
-- Set local lock_timeout and statement_timeout for the primary.
WITH input AS MATERIALIZED (
  SELECT NULLIF(current_setting('penpot.thumbnail_gc_after_file_id'), '')::uuid AS after_id,
         LEAST(GREATEST(current_setting('penpot.thumbnail_gc_batch_size')::integer, 1), 1000) AS batch_size
), page AS MATERIALIZED (
  SELECT f.id
    FROM public.file f CROSS JOIN input
   WHERE input.after_id IS NULL OR f.id > input.after_id
   ORDER BY f.id
   LIMIT (SELECT batch_size FROM input)
), locked AS MATERIALIZED (
  SELECT f.id
    FROM page JOIN public.file f USING (id)
   ORDER BY f.id
   FOR SHARE OF f NOWAIT
)
SELECT set_config('penpot.thumbnail_gc_page_ids',
                  COALESCE(array_agg(id ORDER BY id), ARRAY[]::uuid[])::text, true)
  FROM locked;

-- NEXT STATEMENT: use a fresh READ COMMITTED snapshot after acquiring locks.
WITH page AS MATERIALIZED (
  SELECT unnest(current_setting('penpot.thumbnail_gc_page_ids')::uuid[]) AS id
), registered AS (
  INSERT INTO public.file_gc_pending (file_id, gc, next_attempt_at)
  SELECT f.id, 'file-thumbnail', now()
    FROM page JOIN public.file f ON f.id = page.id
   WHERE EXISTS (
     SELECT 1
       FROM public.file_thumbnail t
      WHERE t.file_id = f.id AND t.deleted_at IS NULL AND t.revn < f.revn
        AND t.revn < (SELECT max(latest.revn)
                        FROM public.file_thumbnail latest
                       WHERE latest.file_id = f.id AND latest.deleted_at IS NULL)
   )
   ORDER BY f.id
  ON CONFLICT (file_id, gc) DO NOTHING
  RETURNING file_id
)
SELECT (SELECT count(*) FROM page) AS scanned,
       (SELECT count(*) FROM registered) AS inserted,
       (SELECT id FROM page ORDER BY id DESC LIMIT 1) AS next_file_id;
