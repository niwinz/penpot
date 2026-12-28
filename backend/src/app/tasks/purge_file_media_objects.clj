;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.purge-file-media-objects
  (:require
   [app.common.logging :as l]
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.tasks.legacy-purge :as legacy-purge]
   [app.tasks.purge-storage :as storage]
   [integrant.core :as ig]))

(defn- get-page
  [cfg cutoff chunk-size cursor]
  (let [sql (str "SELECT id, file_id, deleted_at
                    FROM file_media_object
                   WHERE deleted_at <= ?"
                 (when cursor " AND (deleted_at, id) > (?, ?)")
                 " ORDER BY deleted_at, id LIMIT ?")]
    (db/exec! cfg (cond-> [sql cutoff]
                    cursor (conj (:deleted-at cursor) (:id cursor))
                    true (conj chunk-size)))))

(def ^:private sql:lock-media
  "SELECT id FROM file_media_object
    WHERE id = ANY(?::uuid[]) AND file_id = ANY(?::uuid[])
       AND deleted_at <= ?
    ORDER BY id
      FOR UPDATE SKIP LOCKED")

(defn- get-locked-ids
  [conn cutoff file-ids ids]
  (into #{} (map :id)
        (db/exec! conn [sql:lock-media
                        (db/create-array conn "uuid" ids)
                        (db/create-array conn "uuid" file-ids)
                        cutoff])))

(def ^:private sql:delete-media
  "DELETE FROM file_media_object WHERE id = ANY(?::uuid[])
   RETURNING media_id, thumbnail_id")

(defn- delete-media
  [{:keys [::db/conn] :as cfg} ids]
  (db/exec-one! conn ["SET LOCAL rules.deletion_protection TO off"])
  (let [deleted (db/exec! conn [sql:delete-media (db/create-array conn "uuid" ids)])
        refs    (into #{} (comp (mapcat (juxt :media-id :thumbnail-id)) (remove nil?)) deleted)]
    (when (seq refs)
      (storage/touch-released cfg refs))
    (count deleted)))

(defn- purge-batch
  [cfg cutoff rows]
  (db/tx-run! cfg
              (fn [{:keys [::db/conn] :as cfg}]
                (db/exec-one! conn ["SET LOCAL lock_timeout = '3s'"])
                ;; Preserve restore eligibility before taking child locks.
                (let [allowed (legacy-purge/get-unblocked-rows cfg :file :file-id rows)
                      ids     (when (seq allowed)
                                (get-locked-ids conn cutoff (into #{} (map :file-id) allowed)
                                                (map :id allowed)))
                      deleted (if (seq ids)
                                (do
                                  (when-let [job-id jobs/*job-id*]
                                    (jobs/protect-attempt cfg job-id))
                                  (delete-media cfg ids))
                                0)]
                  {:processed deleted
                   :path-skipped (- (count rows) (count allowed))
                   :row-skipped (- (count allowed) deleted)}))))

(defn- run-batch
  [cfg cutoff rows]
  (jobs/heartbeat cfg)
  (try
    (purge-batch cfg cutoff rows)
    (catch Exception cause
      (when (or (instance? InterruptedException cause)
                (= :interrupt (:type (ex-data cause))))
        (throw cause))
      (l/err :hint "error purging file media batch, deferring it"
             :chunk-size (count rows)
             :cause cause)
      {:batch-deferred (count rows)})))

(defn- execute
  [cfg {:keys [chunk-size] :or {chunk-size 100}}]
  (let [cfg    (db/own-transaction cfg)
        cutoff (ct/now)]
    (loop [cursor nil
           total  {:processed 0 :examined 0 :path-skipped 0 :row-skipped 0 :batch-deferred 0}]
      (let [page (get-page cfg cutoff chunk-size cursor)]
        (if (seq page)
          (let [total (merge-with + total (assoc (run-batch cfg cutoff page) :examined (count page)))]
            (if (< (count page) chunk-size)
              total
              (recur (peek page) total)))
          total)))))

(def ^:private schema:params
  [:map {:closed true}
   [:chunk-size {:optional true} [:int {:min 1 :max 100}]]])

(def ^:private schema:result
  [:map
   [:processed :int]
   [:examined :int]
   [:path-skipped :int]
   [:row-skipped :int]
   [:batch-deferred :int]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (sto/valid-storage? (::sto/storage cfg)) "expected valid storage to be provided"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name          :purge-file-media-objects
   ::jobs/schema        schema:params
   ::jobs/result-schema schema:result
   ::jobs/handler       (fn [_ params] (execute cfg params))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)})
