;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns app.tasks.purge-file-snapshot
  (:require
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.features.file-changes :as fchanges]
   [app.features.file-lifecycle :as lifecycle]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.tasks.file-data-purge :as purge]
   [integrant.core :as ig]))

(def ^:private sql:lock-snapshot
  "SELECT deleted_at
     FROM file_change
    WHERE file_id = ? AND id = ? AND kind = 1
      FOR UPDATE")

(def ^:private sql:unreferenced-snapshot
  (str "SELECT 1 FROM file_change c
         WHERE c.file_id = ? AND c.id = ? AND " fchanges/sql:unreferenced-snapshot))

(def ^:private sql:delete-snapshot-payload
  "DELETE FROM file_data
    WHERE file_id = ? AND id = ? AND type = 'snapshot'
    RETURNING storage_object_id")

(def ^:private sql:get-media-file-ids
  "SELECT DISTINCT m.file_id
     FROM file_data_refs AS r
     CROSS JOIN LATERAL unnest(r.media_ids) AS ref(id)
     JOIN file_media_object AS m ON m.id = ref.id
    WHERE r.file_id = ? AND r.file_data_id = ?
      AND r.media_complete AND m.file_id <> r.file_id
    ORDER BY m.file_id")

(defn- lock-live-path
  [conn file-id]
  (try
    (lifecycle/lock-live-file-path conn file-id :maintenance)
    (catch clojure.lang.ExceptionInfo cause
      (let [{:keys [type code]} (ex-data cause)]
        (when-not (and (= :not-found type) (= :object-not-found code))
          (throw cause))))))

(defn- execute
  [{:keys [::db/conn] :as cfg} context {:keys [file-id snapshot-id]}]
  (db/exec-one! conn ["SET LOCAL lock_timeout = '3s'"])
  (when-let [{:keys [team-id]} (lock-live-path conn file-id)]
    (when (and (deletion-model/lock-team-visibility conn team-id)
               (not (deletion-model/profile-root-hidden-team? conn team-id)))
      (let [{:keys [deleted-at]} (db/exec-one! conn [sql:lock-snapshot file-id snapshot-id])]
        ;; Read references after locking the snapshot. The foreign keys
        ;; prevent a new branch or base from attaching while the row is locked.
        (when (and deleted-at
                   (ct/is-before-or-equal? deleted-at (ct/now))
                   (db/exec-one! conn [sql:unreferenced-snapshot file-id snapshot-id]))
          ;; Keep the same lock order as pinning and the whole-file purge.
          (let [media-file-ids (when (contains? cf/flags :file-media-gc)
                                 (mapv :file-id (db/exec! conn [sql:get-media-file-ids file-id snapshot-id])))]
            (db/delete! conn :file-change {:file-id file-id :id snapshot-id})
            (let [{:keys [storage-object-id]} (db/exec-one! conn [sql:delete-snapshot-payload file-id snapshot-id])]
              (purge/record-deletion cfg context :purge-file-snapshot "file-snapshots-gc"
                                     (cond-> {:file-id file-id :snapshot-id snapshot-id}
                                       (seq media-file-ids) (assoc :media-file-ids media-file-ids))
                                     snapshot-id storage-object-id))))))))

(def ^:private schema:params
  [:map {:closed true}
   [:file-id ::sm/uuid]
   [:snapshot-id ::sm/uuid]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (sto/valid-storage? (::sto/storage cfg)) "expected valid storage to be provided"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :purge-file-snapshot
   ::jobs/schema    schema:params
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)
   ::jobs/handler   (fn [context params]
                      (db/tx-run! cfg execute context params))})
