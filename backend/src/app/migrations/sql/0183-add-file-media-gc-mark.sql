-- Keep legacy deadlines separate from marks that the media collector can revoke.
ALTER TABLE file_media_object ADD COLUMN gc_marked boolean NOT NULL DEFAULT false;
