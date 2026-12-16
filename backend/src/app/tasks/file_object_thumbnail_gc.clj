;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-object-thumbnail-gc
  "Mark canonical object thumbnails absent from the current file."
  (:require
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.features.file-lifecycle :as lifecycle]
   [app.features.file-object-thumbnail-gc :as thumbnails]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [integrant.core :as ig]))

(def ^:private sql:lock-file
  "SELECT id, modified_at FROM file
    WHERE id = ? AND deleted_at IS NULL FOR UPDATE SKIP LOCKED")

(def ^:private sql:lock-main
  "SELECT id FROM file_data
    WHERE file_id = ? AND id = file_id AND type = 'main' AND deleted_at IS NULL
      AND xmin = ?::xid AND ctid = ?::tid FOR SHARE NOWAIT")

(def ^:private sql:get-pending
  "SELECT file_id, xmin::text AS row_xid, ctid::text AS row_tid FROM file_gc_pending
    WHERE file_id = ? AND gc = 'object-thumbnail' AND next_attempt_at <= now()")

(def ^:private sql:get-thumbnails
  "SELECT object_id, tag
      FROM file_tagged_object_thumbnail
    WHERE file_id = ? AND (tag, object_id) > (?, ?)
    ORDER BY tag, object_id LIMIT ?")

(def ^:private sql:get-first-thumbnails
  "SELECT object_id, tag
     FROM file_tagged_object_thumbnail
    WHERE file_id = ?
    ORDER BY tag, object_id LIMIT ?")

(def ^:private sql:recheck-thumbnails
  "SELECT object_id, tag, created_at, updated_at, deleted_at
     FROM file_tagged_object_thumbnail
    WHERE file_id = ?
      AND (object_id, tag) IN (SELECT * FROM unnest(?::text[], ?::text[]))")

(def ^:private batch-size 100)

(def ^:private sql:mark
  "UPDATE file_tagged_object_thumbnail SET deleted_at = now()
    WHERE file_id = ? AND deleted_at IS NULL
      AND (object_id, tag) IN (SELECT * FROM unnest(?::text[], ?::text[]))")

(defn- latest-activity
  [{:keys [created-at updated-at]}]
  (if (and updated-at (ct/is-after? updated-at created-at))
    updated-at
    created-at))

(defn- check-file
  [{:keys [::db/conn] :as cfg} {:keys [file-id row-xid row-tid page-objects]}
   pending rows next-time final]
  (db/exec-one! conn ["SET LOCAL lock_timeout = '1s'"])
  (when-let [file (db/exec-one! conn [sql:lock-file file-id])]
    (when (= pending (db/exec-one! conn [sql:get-pending file-id]))
      (let [{:keys [team-id]} (lifecycle/lock-live-file-path conn file-id :maintenance)]
        (when (and (deletion-model/lock-team-visibility conn team-id)
                   (not (deletion-model/profile-root-hidden-team? conn team-id))
                   (lifecycle/lock-rows db/exec-one! conn [sql:lock-main file-id row-xid row-tid]))
          (let [now      (ct/now)
                delay    (cf/get-file-clean-delay)
                deadline (ct/plus (:modified-at file) delay)
                where    {:file-id file-id :gc "object-thumbnail"}]
            (when-let [job-id jobs/*job-id*]
              (jobs/protect-attempt cfg job-id))
            (if (ct/is-after? deadline now)
              (do (db/update! conn :file-gc-pending {:next-attempt-at deadline} where)
                  nil)
              (let [rows      (if (seq rows)
                                (db/exec! conn [sql:recheck-thumbnails file-id
                                                (db/create-array conn "text" (map :object-id rows))
                                                (db/create-array conn "text" (map :tag rows))])
                                [])
                    unused    (filterv #(and (nil? (:deleted-at %))
                                             (thumbnails/obsolete? file-id page-objects %)) rows)
                    cutoff    (ct/minus now delay)
                    eligible  (filterv #(not (ct/is-after? (latest-activity %) cutoff)) unused)
                    future    (filter #(ct/is-after? (latest-activity %) cutoff) unused)
                    next-time (reduce (fn [earliest row]
                                        (let [at (latest-activity row)]
                                          (if (or (nil? earliest) (ct/is-after? earliest at))
                                            at earliest)))
                                      next-time future)]
                (when (seq eligible)
                  (db/exec-one! conn [sql:mark file-id
                                      (db/create-array conn "text" (map :object-id eligible))
                                      (db/create-array conn "text" (map :tag eligible))]))
                (when final
                  (if next-time
                    (db/update! conn :file-gc-pending {:next-attempt-at (ct/plus next-time delay)} where)
                    (db/delete! conn :file-gc-pending where)))
                {:next-time next-time}))))))))

(defn- execute
  [cfg file-id]
  (when-let [pending (db/exec-one! cfg [sql:get-pending file-id])]
    (jobs/heartbeat cfg)
    (when-let [source (thumbnails/get-main cfg file-id)]
      (loop [tag nil object-id nil next-time nil]
        (jobs/heartbeat cfg)
        (let [rows   (if tag
                       (db/exec! cfg [sql:get-thumbnails file-id tag object-id batch-size])
                       (db/exec! cfg [sql:get-first-thumbnails file-id batch-size]))
              final  (< (count rows) batch-size)
              result (db/tx-run! (db/own-transaction cfg)
                                 (fn [cfg]
                                   (db/set-tx-isolation cfg :read-committed)
                                   (check-file cfg source pending rows next-time final)))]
          (when (and result (not final))
            (let [{:keys [tag object-id]} (peek rows)]
              (recur tag object-id (:next-time result)))))))))

(def ^:private schema:params
  [:map {:closed true} [:file-id ::sm/uuid]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (sto/valid-storage? (::sto/storage cfg)) "expected valid storage to be provided"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :file-object-thumbnail-gc
   ::jobs/schema    schema:params
   ::jobs/handler   (fn [_ {:keys [file-id]}] (execute cfg file-id))
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)})
