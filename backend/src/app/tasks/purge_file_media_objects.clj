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
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-media-gc :as media-gc]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.tasks.legacy-purge :as legacy-purge]
   [app.tasks.purge-storage :as storage]
   [clojure.set :as set]
   [integrant.core :as ig]))

(defn- get-page
  [cfg cutoff chunk-size purge-gc? cursor]
  (let [sql (str "SELECT id, file_id, deleted_at, gc_marked
                    FROM file_media_object
                   WHERE deleted_at <= ?"
                 (when-not purge-gc? " AND NOT gc_marked")
                 (when cursor " AND (deleted_at, id) > (?, ?)")
                 " ORDER BY deleted_at, id LIMIT ?")]
    (db/exec! cfg (cond-> [sql cutoff]
                    cursor (conj (:deleted-at cursor) (:id cursor))
                    true (conj chunk-size)))))

(def ^:private sql:lock-media
  "SELECT id FROM file_media_object
    WHERE id = ANY(?::uuid[]) AND file_id = ANY(?::uuid[])
      AND deleted_at <= ? AND gc_marked = ?
    ORDER BY id
      FOR UPDATE SKIP LOCKED")

(defn- get-locked-ids
  [conn cutoff file-ids ids gc-marked]
  (into #{} (map :id)
        (db/exec! conn [sql:lock-media
                        (db/create-array conn "uuid" ids)
                        (db/create-array conn "uuid" file-ids)
                        cutoff
                        gc-marked])))

(def ^:private sql:delete-media
  "DELETE FROM file_media_object WHERE id = ANY(?::uuid[])
   RETURNING media_id, thumbnail_id")

(defn- delete-media
  [{:keys [::db/conn] :as cfg} ids]
  (when (seq ids)
    (db/exec-one! conn ["SET LOCAL rules.deletion_protection TO off"])
    (let [deleted (db/exec! conn [sql:delete-media (db/create-array conn "uuid" ids)])
          refs    (into #{} (comp (mapcat (juxt :media-id :thumbnail-id)) (remove nil?)) deleted)]
      (when (seq refs)
        (storage/touch-released cfg refs))
      (count deleted))))

(defn- purge-legacy
  [cfg cutoff rows]
  (db/tx-run! cfg
              (fn [{:keys [::db/conn] :as cfg}]
                (db/exec-one! conn ["SET LOCAL lock_timeout = '3s'"])
                ;; Lock the same live paths as file-assets-gc before taking child locks.
                (when-let [allowed (seq (legacy-purge/get-unblocked-rows cfg :file :file-id rows))]
                  (let [files (into #{} (map :file-id) allowed)
                        ids   (get-locked-ids conn cutoff files (map :id allowed) false)]
                    (when (seq ids)
                      (when-let [job-id jobs/*job-id*]
                        (jobs/protect-attempt cfg job-id))
                      (delete-media cfg ids)))))))

(def ^:private sql:clear-gc-marks
  "UPDATE file_media_object SET deleted_at = NULL, gc_marked = false
    WHERE id = ANY(?::uuid[]) AND gc_marked")

(defn- purge-marked
  [cfg cutoff file-id rows]
  (when-let [source (when (media-gc/sole-file? cfg file-id)
                      (media-gc/read-main cfg file-id))]
    (media-gc/with-locked-scope
      cfg source
      (fn [{:keys [::db/conn] :as cfg} _file]
        (let [ids (get-locked-ids conn cutoff [file-id] (map :id rows) true)]
          (when (seq ids)
            (let [{:keys [complete used]} (media-gc/get-historical-uses cfg ids)
                  used                    (set/intersection ids (set/union (:media-ids source) used))
                  unused                  (when complete (set/difference ids used))]
              (when (or (seq used) (seq unused))
                (when-let [job-id jobs/*job-id*]
                  (jobs/protect-attempt cfg job-id))
                (when (seq used)
                  (db/exec-one! conn [sql:clear-gc-marks (db/create-array conn "uuid" used)]))
                (delete-media cfg unused)))))))))

(defn- run-batch
  [cfg rows file-id f]
  (jobs/heartbeat cfg)
  (try
    (or (f) 0)
    (catch Exception cause
      (when (or (instance? InterruptedException cause)
                (= :interrupt (:type (ex-data cause))))
        (throw cause))
      (l/err :hint "error purging file media batch, deferring it"
             :file-id file-id
             :chunk-size (count rows)
             :cause cause)
      0)))

(defn- purge-page
  [cfg cutoff page]
  (let [{marked true legacy false} (group-by :gc-marked page)
        deleted (if (seq legacy)
                  (run-batch cfg legacy nil #(purge-legacy cfg cutoff legacy))
                  0)]
    (reduce-kv (fn [total file-id rows]
                 (+ total (run-batch cfg rows file-id #(purge-marked cfg cutoff file-id rows))))
               deleted
               (group-by :file-id marked))))

(defn- execute
  [cfg {:keys [chunk-size] :or {chunk-size 100}}]
  (let [cfg       (db/own-transaction cfg)
        cutoff    (ct/now)
        purge-gc? (contains? cf/flags :file-media-gc-purge)]
    (loop [cursor nil
           total  0]
      (let [page (get-page cfg cutoff chunk-size purge-gc? cursor)]
        (if (seq page)
          (let [total (+ total (purge-page cfg cutoff page))]
            (if (< (count page) chunk-size)
              {:processed total}
              (recur (peek page) total)))
          {:processed total})))))

(def ^:private schema:params
  [:map {:closed true}
   [:chunk-size {:optional true} [:int {:min 1 :max 100}]]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (sto/valid-storage? (::sto/storage cfg)) "expected valid storage to be provided"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name          :purge-file-media-objects
   ::jobs/schema        schema:params
   ::jobs/result-schema [:map [:processed :int]]
   ::jobs/handler       (fn [_ params] (execute cfg params))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)})
