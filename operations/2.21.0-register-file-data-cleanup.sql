-- Run after verifying the manual 0160 work and completing the mark reset batches.
-- Keep all target migration runners and legacy writers of deletion marks stopped.
BEGIN;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint
     WHERE conrelid = 'public.file_change'::regclass
       AND conname = 'file_change_payload_fkey' AND convalidated
  ) THEN
    RAISE EXCEPTION 'file_change_payload_fkey must be installed and validated before registering the reset';
  END IF;

  IF EXISTS (SELECT 1 FROM public.file_data WHERE deleted_at IS NOT NULL) THEN
    RAISE EXCEPTION 'file_data still has deletion marks';
  END IF;
END
$$;

INSERT INTO public.migrations (module, step)
VALUES ('main', '0180-reset-legacy-file-data-deletion-marks')
ON CONFLICT (module, step) DO NOTHING;

COMMIT;
