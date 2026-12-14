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
  "SELECT id, file_id, type, backend, data, storage_object_id,
          xmin::text AS row_xid, ctid::text AS row_tid
     FROM file_data
    WHERE file_id = ? AND id = file_id AND type = 'main' AND deleted_at IS NULL")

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
               (assoc (select-keys row [:file-id :row-xid :row-tid])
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
  "Call f only while the exact main and the entire live-reference scope are locked.

  Only a database with one physical file currently has a provable local
  scope. A second file can contain foreign IDs even without a library link.
  The short table lock prevents a concurrent file insert after the proof;
  never request it on the normal multi-file path or during payload reads.
  Expects a pool config and owns the READ COMMITTED write transaction."
  [cfg {:keys [file-id row-xid row-tid] :as source} f]
  (when (and source (sole-file? cfg file-id))
    (db/tx-run! cfg
                (fn [{:keys [::db/conn] :as cfg}]
                  (db/set-tx-isolation cfg :read-committed)
                  (db/exec-one! conn ["SET LOCAL statement_timeout = '1s'"])
                  (db/exec-one! conn ["SET LOCAL lock_timeout = '1s'"])
                  (lifecycle/lock-rows db/exec-one! conn ["LOCK TABLE file IN SHARE MODE NOWAIT"])
                  (when (sole-file? conn file-id)
                    (when-let [{:keys [team-id]} (lock-live-path conn file-id)]
                      (when (and (deletion-model/lock-team-visibility conn team-id)
                                 (not (deletion-model/profile-root-hidden-team? conn team-id))
                                 (lifecycle/lock-rows db/exec-one! conn [sql:lock-main file-id row-xid row-tid]))
                        (f cfg (db/exec-one! conn ["SELECT modified_at FROM file WHERE id = ?" file-id])))))))))

(def ^:private sql:historical-proof
  "WITH candidates AS (SELECT ?::uuid[] AS ids),
        coverage AS MATERIALIZED (
          SELECT NOT EXISTS (
            SELECT 1 FROM file_change c
             WHERE (c.kind = 1 OR (c.kind = 2 AND c.deleted_at IS NULL)) AND NOT EXISTS (
               SELECT 1 FROM file_data d
                WHERE d.file_id = c.file_id AND d.id = c.id
                  AND d.type = CASE c.kind WHEN 1 THEN 'snapshot' ELSE 'revision' END
             )
          ) AND NOT EXISTS (
            SELECT 1 FROM file_data d
             WHERE d.type IN ('snapshot', 'revision') AND NOT EXISTS (
               SELECT 1 FROM file_data_refs r
                WHERE r.file_id = d.file_id AND r.file_data_id = d.id AND r.media_complete
             )
          ) AS complete
        )
   SELECT complete,
          CASE WHEN complete AND cardinality(candidates.ids) > 0
            THEN ARRAY(
              SELECT DISTINCT ref.id
                FROM file_data_refs r
                JOIN file_data d ON d.file_id = r.file_id AND d.id = r.file_data_id
                CROSS JOIN LATERAL unnest(r.media_ids) AS ref(id)
               WHERE d.type IN ('snapshot', 'revision')
                 AND r.media_ids && candidates.ids AND ref.id = ANY(candidates.ids)
            )
            ELSE '{}'::uuid[]
          END AS used
     FROM coverage CROSS JOIN candidates")

(defn get-historical-uses
  "In one snapshot, prove history coverage and find exact uses regardless of owner."
  [{:keys [::db/conn] :as cfg} ids]
  (let [param (db/create-array conn "uuid" ids)
        {:keys [complete used]} (db/exec-one! cfg [sql:historical-proof param])]
    {:complete complete :used (db/pgarray->set used)}))

(def ^:private sql:media-page
  "SELECT id, created_at, deleted_at FROM file_media_object WHERE file_id = ?")

(defn get-media-page
  "Read a bounded raw page before filtering by age, deletion date or use."
  [cfg file-id after-id limit]
  (if after-id
    (db/exec! cfg [(str sql:media-page " AND id > ? ORDER BY id LIMIT ?") file-id after-id limit])
    (db/exec! cfg [(str sql:media-page " ORDER BY id LIMIT ?") file-id limit])))
