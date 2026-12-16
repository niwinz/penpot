-- Run after the batch passes, before any target process can run migrations.
BEGIN;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM public.file_data WHERE deleted_at IS NOT NULL) THEN
    RAISE EXCEPTION 'file_data still has deletion marks';
  END IF;

  IF EXISTS (SELECT 1 FROM public.file_change WHERE kind IS NULL) THEN
    RAISE EXCEPTION 'file_change.kind has not been classified';
  END IF;

  IF EXISTS (
    SELECT 1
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
  ) THEN
    RAISE EXCEPTION 'file_change still has ephemeral revisions';
  END IF;
END
$$;

INSERT INTO public.migrations (module, step)
VALUES ('main', '0180-reset-legacy-file-data-deletion-marks'),
       ('main', '0181-delete-ephemeral-file-revisions')
ON CONFLICT (module, step) DO NOTHING;

COMMIT;
