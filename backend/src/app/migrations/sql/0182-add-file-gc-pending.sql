CREATE TABLE file_gc_pending (
  file_id uuid NOT NULL REFERENCES file (id) ON DELETE CASCADE,
  gc text NOT NULL,
  next_attempt_at timestamptz NOT NULL,
  PRIMARY KEY (file_id, gc)
);

CREATE INDEX file_gc_pending__due__idx
    ON file_gc_pending (next_attempt_at, file_id, gc);
