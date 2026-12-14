;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-media-gc
  (:require
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [integrant.core :as ig]))

(def ^:private mark-limit 100)

(def ^:private sql:pending-check
  "SELECT xmin::text AS row_xid, ctid::text AS row_tid
     FROM file_gc_pending
    WHERE file_id = ? AND gc = 'media' AND next_attempt_at <= now()")

(defn- result
  [status]
  {:status status :candidates 0 :marked 0})

(defn- get-next-media-deadline
  [cfg file-id cutoff delay]
  (when-let [created-at (:created-at (db/exec-one! cfg ["SELECT min(created_at) AS created_at
                                                         FROM file_media_object
                                                        WHERE file_id = ? AND deleted_at IS NULL AND created_at > ?"
                                                        file-id cutoff]))]
    (ct/plus created-at delay)))

(defn- protect-attempt
  [cfg]
  (when-let [job-id jobs/*job-id*]
    (jobs/protect-attempt cfg job-id)))

(defn- mark
  [{:keys [::db/conn] :as cfg} file-id cutoff candidates]
  (if (seq candidates)
    (db/get-update-count
     (db/exec-one! cfg ["UPDATE file_media_object SET deleted_at = now(), gc_marked = true
                         WHERE file_id = ? AND id = ANY(?::uuid[])
                           AND deleted_at IS NULL AND created_at <= ?"
                        file-id (db/create-array conn "uuid" candidates) cutoff]))
    0))

(defn- check-locked-file
  [cfg {:keys [file-id] :as source} check {:keys [modified-at]}]
  (let [where    {:file-id file-id :gc "media"}
        marking (contains? cf/flags :file-media-gc-mark)
        delay    (cf/get-file-clean-delay)
        now      (ct/now)
        cutoff   (ct/minus now delay)
        deadline (ct/plus modified-at delay)]
    (cond
      (not= check (db/exec-one! cfg [sql:pending-check file-id]))
      (result "superseded")

      (ct/is-after? deadline now)
      (do (protect-attempt cfg)
          (db/update! cfg :file-gc-pending {:next-attempt-at deadline} where)
          (result "recent-edit"))

      (not (:complete (media/get-historical-uses cfg [])))
      (result "incomplete-history")

      :else
      (let [candidates (media/get-mark-candidates cfg source cutoff (inc mark-limit))
            page       (take mark-limit candidates)
            more       (> (count candidates) mark-limit)]
        (if-not marking
          {:status "diagnostic" :candidates (count candidates) :marked 0}
          (do
            (protect-attempt cfg)
            (let [marked (mark cfg file-id cutoff page)]
              (when-not more
                (if-let [deadline (get-next-media-deadline cfg file-id cutoff delay)]
                  (db/update! cfg :file-gc-pending {:next-attempt-at deadline} where)
                  (db/delete! cfg :file-gc-pending where)))
              {:status (if more "more" "checked") :candidates (count candidates) :marked marked})))))))

(defn- execute
  [cfg file-id]
  (cond
    (not (contains? cf/flags :file-media-gc))
    (result "disabled")

    :else
    (if-let [check (db/exec-one! cfg [sql:pending-check file-id])]
      (if (media/sole-file? cfg file-id)
        (if-let [source (media/read-main cfg file-id)]
          (or (media/with-locked-scope cfg source (fn [cfg file] (check-locked-file cfg source check file)))
              (result "scope-or-version-changed"))
          (result "missing-main"))
        (result "unverified-scope"))
      (result "not-due"))))

(def ^:private schema:params [:map {:closed true} [:file-id ::sm/uuid]])
(def ^:private schema:result [:map [:status :string] [:candidates :int] [:marked :int]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (sto/valid-storage? (::sto/storage cfg)) "expected valid storage to be provided"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name          :file-media-gc
   ::jobs/schema        schema:params
   ::jobs/handler       (fn [_ {:keys [file-id]}] (execute cfg file-id))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)
   ::jobs/result-schema schema:result})
