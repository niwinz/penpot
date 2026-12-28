;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-media-gc
  (:require
   [app.common.exceptions :as ex]
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-lifecycle :as lifecycle]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [integrant.core :as ig]))

(def ^:private diagnostic-limit 100)

(def ^:private sql:pending-check
  "SELECT xmin::text AS row_xid, ctid::text AS row_tid
     FROM file_gc_pending
    WHERE file_id = ? AND gc = 'media' AND next_attempt_at <= now()")

(def ^:private sql:lock-pending-check
  (str sql:pending-check " FOR UPDATE NOWAIT"))

(defn- result
  [status]
  {:status status :candidates 0 :marked 0})

(defn- get-diagnostic
  [cfg {:keys [file-id media-ids]} cutoff]
  (let [sample (media/get-diagnostic-sample cfg file-id diagnostic-limit)
        ids    (into []
                     (keep (fn [{:keys [id created-at deleted-at]}]
                             (when (and (nil? deleted-at)
                                        (not (ct/is-after? created-at cutoff))
                                        (not (contains? media-ids id)))
                               id)))
                     sample)
        {:keys [complete used]} (media/get-historical-uses cfg ids)]
    {:complete complete :candidates (count (remove used ids)) :marked 0}))

(defn- protect-attempt
  [cfg]
  (when-let [job-id jobs/*job-id*]
    (jobs/protect-attempt cfg job-id)))

(defn- decline-check
  "Unwind the transaction rather than return a result that would commit marks."
  [status]
  (ex/raise :type :internal :code ::declined :status status))

(defn- complete-check
  [cfg file-id check scan marking now delay {:keys [modified-at]}]
  (when-not (= check (lifecycle/lock-rows db/exec-one! cfg [sql:lock-pending-check file-id]))
    (decline-check "superseded"))
  (let [where    {:file-id file-id :gc "media"}
        deadline (ct/plus modified-at delay)]
    (cond
      (ct/is-after? deadline now)
      (if scan
        (decline-check "recent-edit")
        (do
          (when marking
            (protect-attempt cfg)
            (db/update! cfg :file-gc-pending {:next-attempt-at deadline} where))
          (result "recent-edit")))

      (nil? scan)
      (decline-check "scope-or-version-changed")

      (not marking)
      {:status "diagnostic" :candidates (:candidates scan) :marked 0}

      :else
      (do
        (protect-attempt cfg)
        (if-let [created-at (:next-created-at scan)]
          (db/update! cfg :file-gc-pending {:next-attempt-at (ct/plus created-at delay)} where)
          (db/delete! cfg :file-gc-pending where))
        {:status "checked" :candidates (:candidates scan) :marked (:marked scan)}))))

(defn- run-check
  [cfg {:keys [file-id modified-at] :as source} check]
  (let [marking (contains? cf/flags :file-media-gc-mark)
        delay   (cf/get-file-clean-delay)
        now     (ct/now)
        cutoff  (ct/truncate (ct/minus now delay) :micros)
        recent? (ct/is-after? (ct/plus modified-at delay) now)]
    (try
      (db/tx-run! (db/own-transaction cfg)
                  (fn [cfg]
                    (db/set-tx-isolation cfg :read-committed)
                    (let [scan (when-not recent?
                                 (if marking
                                   (media/mark-unused-media cfg source cutoff)
                                   (get-diagnostic cfg source cutoff)))]
                      (if (and scan (not (:complete scan)))
                        (result "incomplete-history")
                        (or (media/with-locked-scope cfg source
                              #(complete-check %1 file-id check scan marking now delay %2))
                            (decline-check "scope-or-version-changed"))))))
      (catch clojure.lang.ExceptionInfo cause
        (let [{:keys [code status]} (ex-data cause)]
          (if (= ::declined code)
            (result status)
            (throw cause)))))))

(defn- execute
  [cfg file-id]
  (cond
    (not (contains? cf/flags :file-media-gc))
    (result "disabled")

    :else
    (if-let [check (db/exec-one! cfg [sql:pending-check file-id])]
      (if (media/sole-file? cfg file-id)
        (if-let [source (media/read-main cfg file-id)]
          (run-check cfg source check)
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
