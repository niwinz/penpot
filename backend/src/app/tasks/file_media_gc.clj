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
   [app.features.file-lifecycle :as lifecycle]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [integrant.core :as ig]))

(def ^:private mark-limit 100)

(def ^:private sql:pending-check
  "SELECT xmin::text AS row_xid, ctid::text AS row_tid,
          media_after_id, media_main_xid, media_main_tid, media_age_cutoff,
          media_clean_delay, media_young_deadline
     FROM file_gc_pending
    WHERE file_id = ? AND gc = 'media' AND next_attempt_at <= now()")

(def ^:private sql:lock-pending-check
  (str sql:pending-check " FOR UPDATE NOWAIT"))

(def ^:private empty-progress
  {:media-after-id nil
   :media-main-xid nil
   :media-main-tid nil
   :media-age-cutoff nil
   :media-clean-delay nil
   :media-young-deadline nil})

(defn- result
  [status]
  {:status status :candidates 0 :marked 0})

(defn- get-progress
  [check {:keys [row-xid row-tid]} now delay]
  (let [version {:media-main-xid row-xid
                 :media-main-tid row-tid
                 :media-clean-delay (str delay)}]
    (if (and (:media-after-id check)
             (= version (select-keys check (keys version))))
      (select-keys check (keys empty-progress))
      (assoc (merge empty-progress version)
             :media-age-cutoff (ct/truncate (ct/minus now delay) :micros)))))

(defn- get-page-work
  [page media-ids cutoff delay young-deadline]
  (reduce (fn [work {:keys [id created-at deleted-at]}]
            (cond
              deleted-at
              work

              (ct/is-after? created-at cutoff)
              (let [deadline (ct/plus created-at delay)
                    earliest (:young-deadline work)]
                (if (or (nil? earliest) (ct/is-before? deadline earliest))
                  (assoc work :young-deadline deadline)
                  work))

              (contains? media-ids id)
              work

              :else
              (update work :eligible conj id)))
          {:eligible [] :young-deadline young-deadline}
          page))

(defn- protect-attempt
  [cfg]
  (when-let [job-id jobs/*job-id*]
    (jobs/protect-attempt cfg job-id)))

(defn- mark
  [{:keys [::db/conn] :as cfg} file-id cutoff candidates]
  (if (seq candidates)
    (db/get-update-count
     (db/exec-one! cfg ["UPDATE file_media_object SET deleted_at = now()
                         WHERE file_id = ? AND id = ANY(?::uuid[])
                           AND deleted_at IS NULL AND created_at <= ?"
                        file-id (db/create-array conn "uuid" candidates) cutoff]))
    0))

(defn- check-page
  [cfg {:keys [file-id media-ids] :as source} check now delay marking]
  (let [{:keys [media-after-id media-age-cutoff media-young-deadline] :as progress}
        (get-progress check source now delay)
        page     (media/get-media-page cfg file-id media-after-id mark-limit)
        {:keys [eligible young-deadline]}
        (get-page-work page media-ids media-age-cutoff delay media-young-deadline)
        {:keys [complete used]} (media/get-historical-uses cfg eligible)]
    (if-not complete
      (result "incomplete-history")
      (let [candidates (into [] (remove used) eligible)]
        (if-not marking
          {:status "diagnostic" :candidates (count candidates) :marked 0}
          (let [where {:file-id file-id :gc "media"}
                more  (= (count page) mark-limit)]
            (protect-attempt cfg)
            (let [marked (mark cfg file-id media-age-cutoff candidates)]
              (cond
                more
                (db/update! cfg :file-gc-pending
                            (assoc progress
                                   :media-after-id (:id (peek page))
                                   :media-young-deadline young-deadline)
                            where)

                young-deadline
                (db/update! cfg :file-gc-pending (assoc empty-progress :next-attempt-at young-deadline) where)

                :else
                (db/delete! cfg :file-gc-pending where))
              {:status (if more "more" "checked") :candidates (count candidates) :marked marked})))))))

(defn- check-locked-file
  [cfg {:keys [file-id] :as source} check {:keys [modified-at]}]
  (let [marking  (contains? cf/flags :file-media-gc-mark)
        delay    (cf/get-file-clean-delay)
        now      (ct/now)
        deadline (ct/plus modified-at delay)]
    (cond
      (not= check (lifecycle/lock-rows db/exec-one! cfg [sql:lock-pending-check file-id]))
      (result "superseded")

      (ct/is-after? deadline now)
      (do
        (when marking
          (protect-attempt cfg)
          (db/update! cfg :file-gc-pending {:next-attempt-at deadline} {:file-id file-id :gc "media"}))
        (result "recent-edit"))

      :else
      (check-page cfg source check now delay marking))))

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
