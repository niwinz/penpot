-- Run one batch in a transaction after setting these transaction-local
-- settings: penpot.refs_tenant, penpot.refs_from_file_id, penpot.refs_to_file_id,
-- penpot.refs_after_file_id, penpot.refs_after_id, penpot.refs_batch_size.
-- The file range is [from, to); use an empty string for an unbounded end.
-- Use empty strings for both cursor settings on the first page of a range.
WITH input AS MATERIALIZED (
  SELECT NULLIF(current_setting('penpot.refs_tenant'), '') AS tenant,
         current_setting('penpot.refs_from_file_id')::uuid AS from_file_id,
         NULLIF(current_setting('penpot.refs_to_file_id'), '')::uuid AS to_file_id,
         NULLIF(current_setting('penpot.refs_after_file_id'), '')::uuid AS after_file_id,
         NULLIF(current_setting('penpot.refs_after_id'), '')::uuid AS after_id,
         LEAST(GREATEST(current_setting('penpot.refs_batch_size')::integer, 1), 1000) AS batch_size,
         statement_timestamp() AS submitted_at
), batch AS MATERIALIZED (
  SELECT fd.file_id, fd.id, fd.type, fd.component_usage_version
  FROM public.file_data AS fd
  WHERE fd.file_id >= (SELECT from_file_id FROM input)
    -- Keep the bounds usable as index conditions even when a setting is
    -- optional. Exclude the exact upper bound and cursor separately.
    AND fd.file_id <= (SELECT COALESCE(to_file_id, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
                       FROM input)
    AND fd.file_id IS DISTINCT FROM (SELECT to_file_id FROM input)
    AND (fd.file_id, fd.id) >= (SELECT COALESCE(after_file_id, from_file_id),
                                      COALESCE(after_id, '00000000-0000-0000-0000-000000000000'::uuid)
                               FROM input)
    AND (fd.file_id IS DISTINCT FROM (SELECT after_file_id FROM input)
         OR fd.id IS DISTINCT FROM (SELECT after_id FROM input))
    AND (SELECT (after_file_id IS NULL) = (after_id IS NULL) FROM input)
  ORDER BY fd.file_id, fd.id
  LIMIT (SELECT batch_size FROM input)
), admitted AS (
  -- Match app.jobs/submit and job__live_exclusive__uniq. Insert in the
  -- same key order as file-data-refs-scheduler to avoid crossing inserts.
  INSERT INTO public.job (id, name, tenant, params, queue, label, priority,
                          max_retries, status, created_at, modified_at, scheduled_at,
                          exclusive, dedupe, replay_safe, delivery_mode)
  SELECT gen_random_uuid(), 'index-file-data-refs', input.tenant,
         jsonb_build_object('file-id', batch.file_id, 'file-data-id', batch.id),
         'application', batch.file_id::text || '/' || batch.id::text, 100,
         3, 'new', input.submitted_at, input.submitted_at,
         date_trunc('milliseconds', input.submitted_at), true, false, true, 'postgres'
  FROM batch CROSS JOIN input
  WHERE batch.type IN ('main', 'snapshot', 'revision')
     AND (
       NOT EXISTS (
         SELECT 1 FROM public.file_data_refs AS r
         WHERE r.file_id = batch.file_id AND r.file_data_id = batch.id
           AND (batch.type = 'main' OR r.media_complete IS NOT NULL)
       )
       OR (
         ((batch.type = 'main' AND batch.id = batch.file_id)
          OR (batch.type = 'snapshot' AND EXISTS (
                SELECT 1 FROM public.file_change AS c
                WHERE c.file_id = batch.file_id AND c.id = batch.id AND c.kind = 1)))
         AND NOT EXISTS (
           SELECT 1 FROM public.file_data_component_usage AS u
           WHERE u.file_id = batch.file_id AND u.file_data_id = batch.id
             AND u.source_version IS NOT DISTINCT FROM batch.component_usage_version
             AND NOT u.read_error
             AND NOT EXISTS (
               SELECT 1
               FROM jsonb_to_recordset(u.dependencies) AS observed(file_id uuid, id uuid, version uuid, present boolean)
               LEFT JOIN public.file_data AS fragment ON fragment.file_id = observed.file_id AND fragment.id = observed.id
               WHERE observed.present IS DISTINCT FROM (fragment.id IS NOT NULL)
                  OR observed.version IS DISTINCT FROM fragment.component_usage_version
             )
         )
       )
     )
  ORDER BY batch.file_id, batch.id
  ON CONFLICT (tenant, name, queue, label)
      WHERE exclusive AND status IN ('new', 'scheduled', 'running', 'retry')
  DO NOTHING
  RETURNING id
), last_key AS (
  SELECT file_id, id FROM batch ORDER BY file_id DESC, id DESC LIMIT 1
)
SELECT (SELECT count(*) FROM batch) AS scanned,
       (SELECT count(*) FROM admitted) AS inserted,
       (SELECT file_id FROM last_key) AS next_file_id,
       (SELECT id FROM last_key) AS next_id;
