ALTER TABLE file_gc_pending
  ADD COLUMN media_after_id uuid,
  ADD COLUMN media_main_xid text,
  ADD COLUMN media_main_tid text,
  ADD COLUMN media_age_cutoff timestamptz,
  ADD COLUMN media_clean_delay text,
  ADD COLUMN media_young_deadline timestamptz;
