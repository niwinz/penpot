;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-data-refs
  (:require
   [app.db :as db]))

(def ^:private sql:missing-refs
  "NOT EXISTS (
     SELECT 1 FROM file_data_refs r
      WHERE r.file_id = fd.file_id AND r.file_data_id = fd.id
        AND (fd.type = 'main' OR r.media_complete IS NOT NULL)
   )")

(def ^:private sql:indexable-source
  (str "FROM file_data fd
        WHERE fd.type IN ('main', 'snapshot', 'revision') AND " sql:missing-refs))

(def ^:private sql:get-source
  (str "SELECT fd.file_id, fd.id, fd.type, fd.backend, fd.data, fd.storage_object_id,
               (fd.type = 'revision' AND fd.backend = 'db' AND fd.data IS NULL
                AND fd.storage_object_id IS NULL AND EXISTS (
                  SELECT 1 FROM file_change c
                   WHERE c.file_id = fd.file_id AND c.id = fd.id
                     AND c.kind = 2 AND c.base_snapshot_id IS NOT NULL
               )) AS base_revision,
               fd.xmin::text AS row_xid, fd.ctid::text AS row_tid
        " sql:indexable-source "
        AND fd.file_id = ? AND fd.id = ?"))

(def ^:private sql:insert-refs
  "INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids, media_complete)
   VALUES (?, ?, ?::uuid[], ?::uuid[], ?)
   ON CONFLICT (file_id, file_data_id)")

(def ^:private sql:set-main-refs
  (str sql:insert-refs "
        DO UPDATE SET fragment_ids = EXCLUDED.fragment_ids,
                      media_ids = EXCLUDED.media_ids,
                      media_complete = NULL"))

(def ^:private sql:publish-refs
  ;; Recertify historical media without replacing fragment coverage.
  ;; An incomplete read cannot disprove a previously observed reference.
  (str sql:insert-refs "
        DO UPDATE SET media_ids = CASE WHEN EXCLUDED.media_complete THEN EXCLUDED.media_ids
                                   ELSE ARRAY(SELECT DISTINCT media_id
                                                FROM unnest(file_data_refs.media_ids || EXCLUDED.media_ids)
                                                  AS refs(media_id))
                                  END,
                      media_complete = EXCLUDED.media_complete
        WHERE file_data_refs.media_complete IS NULL AND EXCLUDED.media_complete IS NOT NULL
        RETURNING file_data_id"))

(def ^:private sql:lock-source
  "SELECT id FROM file_data
    WHERE file_id = ? AND id = ? AND xmin = ?::xid AND ctid = ?::tid
    FOR SHARE")

(defn get-source
  "Read one uncovered or uncertified payload and its tuple version without locking it."
  [cfg file-id file-data-id]
  (db/exec-one! cfg [sql:get-source file-id file-data-id]))

(defn set-main-refs
  "Publish the main writer's result in the transaction that wrote its payload."
  [{:keys [::db/conn]} file-id id fragment-ids]
  (db/exec-one! conn [sql:set-main-refs file-id id
                      (db/create-array conn "uuid" fragment-ids)
                      (db/create-array conn "uuid" [])
                      nil]))

(defn invalidate
  "Remove any previous result in the transaction that replaced its payload."
  [cfg file-id id]
  (db/delete! cfg :file-data-refs {:file-id file-id :file-data-id id}
              {::db/return-keys false}))

(defn publish
  "Insert or recertify coverage only for the source version that was read.
  The transaction keeps the source locked until the result commits."
  [{:keys [::db/conn]} {:keys [file-id id row-xid row-tid]} {:keys [fragment-ids media-ids media-complete]}]
  (when (db/exec-one! conn [sql:lock-source file-id id row-xid row-tid])
    (db/exec-one! conn [sql:publish-refs
                        file-id id
                        (db/create-array conn "uuid" fragment-ids)
                        (db/create-array conn "uuid" media-ids)
                        media-complete])))

(def ^:private sql:plan-missing-keys
  (str "SELECT fd.file_id, fd.id AS file_data_id
        " sql:indexable-source "
        ORDER BY fd.file_id, fd.id"))

(defn plan-missing-keys
  "Stream uncovered or uncertified keys in the same insertion order as manual admission."
  [cfg]
  (db/plan cfg [sql:plan-missing-keys]))
