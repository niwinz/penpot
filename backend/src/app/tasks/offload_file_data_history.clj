;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.offload-file-data-history
  "Move a bounded batch of canonical history for one active file."
  (:require
   [app.common.exceptions :as ex]
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion]
   [app.features.fdata :as fdata]
   [app.features.file-changes :as changes]
   [app.jobs :as jobs]
   [app.jobs.metrics :as metrics]
   [app.metrics :as mtx]
   [app.storage :as sto]
   [integrant.core :as ig]))

(def ^:private batch-rows 32)
(def ^:private batch-bytes (* 8 1024 1024))

(def ^:private sql:eligible-history
  (str " FROM file_data AS d
         JOIN file_change AS c ON c.file_id = d.file_id AND c.id = d.id
         JOIN file AS f ON f.id = d.file_id
         JOIN project AS p ON p.id = f.project_id
         JOIN team AS t ON t.id = p.team_id
        WHERE f.deleted_at IS NULL AND p.deleted_at IS NULL AND t.deleted_at IS NULL
          AND NOT EXISTS (" deletion/sql:profile-root-hidden-teams " AND owner.team_id = t.id)
          AND ((d.type = 'snapshot' AND c.kind = " changes/snapshot-kind ")
            OR (d.type = 'revision' AND c.kind = " changes/revision-kind "))
          AND d.backend = 'db' AND d.data IS NOT NULL
          AND d.storage_object_id IS NULL AND d.deleted_at IS NULL
          AND d.created_at <= statement_timestamp() - interval '1 hour'
          AND (c.deleted_at IS NULL OR c.deleted_at > statement_timestamp())"))

(def ^:private sql:select-candidates
  (str "SELECT d.file_id, d.id, d.type, octet_length(d.data) AS size,
               d.xmin::text AS row_xid, d.ctid::text AS row_tid"
       sql:eligible-history " AND d.file_id = ?"))

(def ^:private sql:get-candidates
  (str sql:select-candidates " ORDER BY d.created_at, d.id LIMIT ?"))

(def ^:private sql:get-candidate
  (str sql:select-candidates " AND d.id = ?"))

(defn plan-candidates
  "Stream eligible history by payload key in the admission transaction."
  [cfg]
  (db/plan cfg [(str "SELECT d.file_id, d.id AS file_data_id" sql:eligible-history
                     " ORDER BY d.file_id, d.id")]))

(def ^:private sql:payload-version
  " FROM file_data WHERE file_id = ? AND id = ? AND xmin = ?::xid AND ctid = ?::tid")

(def ^:private sql:get-payload
  (str "SELECT data" sql:payload-version))

(def ^:private sql:lock-owner
  "SELECT id FROM file_change
    WHERE file_id = ? AND id = ? FOR SHARE SKIP LOCKED")

(def ^:private sql:lock-payload
  (str "SELECT id" sql:payload-version " FOR NO KEY UPDATE SKIP LOCKED"))

(def ^:private sql:still-eligible
  (str "SELECT d.id" sql:eligible-history " AND d.file_id = ? AND d.id = ?"))

(defn- get-batch
  [cfg file-id]
  (:rows
   (reduce (fn [{:keys [bytes rows] :as batch} {:keys [size] :as row}]
             (let [total (+ bytes size)]
               ;; A single oversized row must still be able to move.
               (if (and (seq rows) (> total batch-bytes))
                 (reduced batch)
                 {:rows (conj rows row) :bytes total})))
           {:rows [] :bytes 0}
           (db/exec! cfg [sql:get-candidates file-id batch-rows]))))

(defn- upload
  [cfg {:keys [file-id id row-xid row-tid] :as row}]
  (jobs/heartbeat cfg)
  (when-let [{:keys [data]} (db/exec-one! cfg [sql:get-payload file-id id row-xid row-tid])]
    (assoc row :storage-object-id (fdata/upload-file-data cfg (assoc row :data data)))))

(defn- publish
  [cfg {:keys [file-id id row-xid row-tid size type] :as row}]
  (db/tx-run!
   cfg
   (fn [cfg]
     (db/exec-one! cfg ["SET LOCAL lock_timeout = '1s'"])
     ;; Purges and pinning lock file_change before file_data. Do not
     ;; acquire a file lock from either row.
     (when (and (db/exec-one! cfg [sql:lock-owner file-id id])
                (db/exec-one! cfg [sql:lock-payload file-id id row-xid row-tid])
                (fdata/attach-offload
                 cfg row
                 :before-attach (fn [cfg]
                                  (when-let [job-id jobs/*job-id*]
                                    (jobs/protect-attempt cfg job-id)))
                 :where-exists [sql:still-eligible file-id id]))
       (db/after-commit
        (fn []
          (metrics/record-offload-rows cfg type 1)
          (metrics/record-offload-bytes cfg type size)))
       row))))

(defn- attempt
  [f row]
  (try
    {:row (f row)}
    (catch Exception cause
      ;; A pool can restore the interrupt flag or wrap InterruptedException
      ;; in a SQL exception. Neither is an ordinary per-row failure.
      (if-let [interruption (ex/instance? InterruptedException cause)]
        (throw interruption)
        (cond
          (.isInterrupted (Thread/currentThread))
          (throw (doto (InterruptedException. "History offload interrupted")
                   (.initCause cause)))

          (= :interrupt (:type (ex-data cause)))
          (throw cause)

          :else
          {:error cause})))))

(defn- move-batch
  [cfg {:keys [file-id file-data-id]}]
  ;; Keep only upload IDs and tuple metadata between stages. A failed
  ;; payload does not undo other attachments or disappear from eligibility.
  (let [rows      (if file-data-id
                    (some-> (db/exec-one! cfg [sql:get-candidate file-id file-data-id]) vector)
                    (get-batch cfg file-id))
        staged    (mapv (partial attempt (partial upload cfg)) rows)
        published (mapv (partial attempt (partial publish cfg)) (keep :row staged))]
    (when-let [error (or (some :error staged) (some :error published))]
      (throw error))
    (let [moved (keep :row published)]
      {:offloaded (count moved)
       :bytes (transduce (map :size) + 0 moved)})))

(defn- execute
  [cfg params]
  (let [tpoint (ct/tpoint)]
    (try
      (let [result (if (contains? cf/flags :tiered-file-data-storage)
                     (move-batch cfg params)
                     {:offloaded 0 :bytes 0})]
        (metrics/record-offload-duration cfg (if (pos? (:offloaded result)) :ok :skip)
                                         (inst-ms (tpoint)))
        result)
      (catch Exception cause
        (metrics/record-offload-duration cfg :error (inst-ms (tpoint)))
        (throw cause)))))

(def ^:private schema:params
  [:map {:closed true}
   [:file-id ::sm/uuid]
   [:file-data-id {:optional true} ::sm/uuid]])

(def ^:private valid-config?
  (sm/validator [:map ::db/pool ::sto/storage ::mtx/metrics]))

(defmethod ig/init-key ::job-def
  [_ cfg]
  (assert (valid-config? cfg) "expected a database pool, storage, and metrics")
  {::jobs/name          :offload-file-data-history
   ::jobs/schema        schema:params
   ::jobs/handler       (fn [_context params] (execute cfg params))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)
   ::jobs/result-schema [:map [:offloaded :int] [:bytes :int]]})
