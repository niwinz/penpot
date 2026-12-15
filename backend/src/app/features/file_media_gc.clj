;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-media-gc
  (:require
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.features.file-lifecycle :as lifecycle]
   [app.tasks.index-file-data-refs :as index]))

(def ^:private sql:read-main
  "SELECT d.id, d.file_id, d.type, d.backend, d.data, d.storage_object_id,
          d.xmin::text AS row_xid, d.ctid::text AS row_tid, f.modified_at
     FROM file_data d
     JOIN file f ON f.id = d.file_id
    WHERE d.file_id = ? AND d.id = d.file_id AND d.type = 'main'
      AND d.deleted_at IS NULL AND f.deleted_at IS NULL")

(defn get-scope-file-ids
  "Read at most two physical file IDs, including files in the trash."
  [cfg]
  (mapv :id (db/exec! cfg ["SELECT id FROM file LIMIT 2"])))

(defn sole-file?
  [cfg file-id]
  (= [file-id] (get-scope-file-ids cfg)))

(defn read-main
  "Read media and the version of the canonical main before taking write locks."
  [cfg file-id]
  (db/run! cfg
           (fn [cfg]
             (when-let [row (db/exec-one! cfg [sql:read-main file-id])]
               (assoc (select-keys row [:file-id :row-xid :row-tid :modified-at])
                      :media-ids (index/get-main-media-ids cfg row))))))

(def ^:private sql:lock-main
  "SELECT id FROM file_data
    WHERE file_id = ? AND id = file_id AND type = 'main' AND deleted_at IS NULL
      AND xmin = ?::xid AND ctid = ?::tid
      FOR SHARE NOWAIT")

(defn- lock-live-path
  [conn file-id]
  (try
    (lifecycle/lock-live-file-path conn file-id :maintenance)
    (catch clojure.lang.ExceptionInfo cause
      (when-not (= :not-found (:type (ex-data cause)))
        (throw cause)))))

(defn with-locked-scope
  "Validate the exact main and live-reference scope in the caller's transaction.

  The table lock prevents a second file from appearing after the final check.
  Never wait for a writer that may need the media rows this transaction owns."
  [{:keys [::db/conn] :as cfg} {:keys [file-id row-xid row-tid]} f]
  (lifecycle/lock-rows db/exec-one! conn ["LOCK TABLE file IN SHARE MODE NOWAIT"])
  (when (sole-file? conn file-id)
    (when-let [{:keys [team-id]} (lock-live-path conn file-id)]
      (when (and (deletion-model/lock-team-visibility conn team-id)
                 (not (deletion-model/profile-root-hidden-team? conn team-id))
                 (lifecycle/lock-rows db/exec-one! conn [sql:lock-main file-id row-xid row-tid]))
        (f cfg (db/exec-one! conn ["SELECT modified_at FROM file WHERE id = ?" file-id]))))))

(def ^:private sql:coverage
  ;; Legacy saves without a canonical revision payload are ephemeral,
  ;; regardless of any date inherited from the file's trash state.
  "coverage AS MATERIALIZED (
     SELECT NOT EXISTS (
       SELECT 1 FROM file_change c
        WHERE c.kind = 1 AND NOT EXISTS (
          SELECT 1 FROM file_data d
           WHERE d.file_id = c.file_id AND d.id = c.id AND d.type = 'snapshot'
        )
     ) AND NOT EXISTS (
       SELECT 1 FROM file_data d
        WHERE d.type IN ('snapshot', 'revision') AND NOT EXISTS (
          SELECT 1 FROM file_data_refs r
           WHERE r.file_id = d.file_id AND r.file_data_id = d.id AND r.media_complete
        )
     ) AS complete
   )")

(def ^:private sql:used-candidates
  "SELECT DISTINCT wanted.id
     FROM file_data_refs r
     JOIN file_data d ON d.file_id = r.file_id AND d.id = r.file_data_id
     CROSS JOIN LATERAL unnest(r.media_ids) AS ref(id)
     JOIN candidates AS wanted ON wanted.id = ref.id
    WHERE d.type IN ('snapshot', 'revision')")

(def ^:private sql:historical-proof
  (str "WITH candidates AS MATERIALIZED (SELECT unnest(?::uuid[]) AS id), "
       sql:coverage
       " SELECT complete,
                CASE WHEN complete AND EXISTS (SELECT 1 FROM candidates)
                     THEN ARRAY(" sql:used-candidates ")
                     ELSE '{}'::uuid[]
                 END AS used
           FROM coverage"))

(defn get-historical-uses
  "In one snapshot, prove history coverage and find exact uses regardless of owner."
  [{:keys [::db/conn] :as cfg} ids]
  (let [param (db/create-array conn "uuid" ids)
        {:keys [complete used]} (db/exec-one! cfg [sql:historical-proof param])]
    {:complete complete :used (db/pgarray->set used)}))

(defn get-diagnostic-sample
  "Read at most one bounded sample of raw media rows, without marking them."
  [cfg file-id limit]
  (db/exec! cfg ["SELECT id, created_at, deleted_at FROM file_media_object
                   WHERE file_id = ? ORDER BY id LIMIT ?" file-id limit]))

(def ^:private sql:mark-unused
  (str "WITH params AS MATERIALIZED (SELECT ?::uuid AS file_id, ?::timestamptz AS cutoff),
             live AS (SELECT unnest(?::uuid[]) AS id), "
       sql:coverage ",
             unmarked AS MATERIALIZED (
               SELECT m.id, m.created_at
                 FROM file_media_object m JOIN params p ON m.file_id = p.file_id
                WHERE m.deleted_at IS NULL
             ), candidates AS MATERIALIZED (
               SELECT m.id
                 FROM unmarked m CROSS JOIN params p CROSS JOIN coverage c
                WHERE c.complete AND m.created_at <= p.cutoff
                  AND NOT EXISTS (SELECT 1 FROM live WHERE live.id = m.id)
             ), used AS MATERIALIZED (" sql:used-candidates "),
             unused AS MATERIALIZED (
               SELECT c.id FROM candidates c
                WHERE NOT EXISTS (SELECT 1 FROM used WHERE used.id = c.id)
             ), marked AS (
               UPDATE file_media_object m SET deleted_at = now()
                 FROM unused u CROSS JOIN params p
                WHERE m.id = u.id AND m.file_id = p.file_id
                  AND m.deleted_at IS NULL AND m.created_at <= p.cutoff
               RETURNING m.id
             )
        SELECT complete,
               (SELECT count(*) FROM unused) AS candidates,
               (SELECT count(*) FROM marked) AS marked,
               (SELECT min(m.created_at) FROM unmarked m CROSS JOIN params p
                 WHERE m.created_at > p.cutoff) AS next_created_at
          FROM coverage"))

(defn mark-unused-media
  "Mark unused old rows speculatively; the caller must validate before commit."
  [{:keys [::db/conn] :as cfg} {:keys [file-id media-ids]} cutoff]
  (db/exec-one! cfg [sql:mark-unused file-id cutoff (db/create-array conn "uuid" media-ids)]))
