;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-gc-scheduler
  (:require
   [app.common.logging :as l]
   [app.common.schema :as sm]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [integrant.core :as ig]))

(def ^:private sql:get-due-files
  "SELECT pending.file_id, t.id AS team_id
     FROM file_gc_pending AS pending
     JOIN file AS f ON f.id = pending.file_id
     JOIN project AS p ON p.id = f.project_id
     JOIN team AS t ON t.id = p.team_id
    WHERE pending.gc = ? AND pending.next_attempt_at <= now()
      AND f.deleted_at IS NULL AND p.deleted_at IS NULL AND t.deleted_at IS NULL")

(def ^:private sql:get-due-fragment-checks
  (str sql:get-due-files " ORDER BY pending.next_attempt_at, pending.file_id"))

(def ^:private sql:get-due-media-check
  (str sql:get-due-files " AND pending.file_id = ?"))

(defn- schedule-check
  [cfg job-name {:keys [file-id team-id]}]
  (jobs/heartbeat cfg)
  (when-not (deletion-model/profile-root-hidden-team? cfg team-id)
    (jobs/submit cfg {::jobs/name job-name
                      ::jobs/params {:file-id file-id}
                      ::jobs/label (str file-id)
                      ::jobs/skip-if-active true}))
  nil)

(defn- schedule-fragment-checks
  [cfg]
  (reduce (fn [_ check]
            (schedule-check cfg :file-fragments-gc check))
          nil
          (db/plan cfg [sql:get-due-fragment-checks "fragments"] {:fetch-size 100})))

(defn- schedule-file-thumbnail-checks
  [cfg]
  (reduce (fn [_ check]
            (schedule-check cfg :file-thumbnail-gc check))
          nil
          (db/plan cfg [sql:get-due-fragment-checks "file-thumbnail"] {:fetch-size 100})))

(defn- schedule-object-thumbnail-checks
  [cfg]
  (reduce (fn [_ check]
            (schedule-check cfg :file-object-thumbnail-gc check))
          nil
          (db/plan cfg [sql:get-due-fragment-checks "object-thumbnail"] {:fetch-size 100})))

(defn- schedule-media-check
  [cfg]
  ;; Admission is only a hint; the worker proves the scope under lock.
  (let [[file-id other-file-id] (media/get-scope-file-ids cfg)]
    (cond
      other-file-id
      (l/info :hint "skipping file-media-gc admission in a database with multiple files"
              :reason :unverified-scope)

      file-id
      (when-let [check (db/exec-one! cfg [sql:get-due-media-check "media" file-id])]
        (schedule-check cfg :file-media-gc check)))))

(def ^:private schema:params [:map {:closed true}])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :file-gc-scheduler
   ::jobs/schema    schema:params
   ::jobs/handler   (fn [_ _]
                      (db/tx-run! cfg schedule-file-thumbnail-checks)
                      (db/tx-run! cfg schedule-object-thumbnail-checks)
                      (when (contains? cf/flags :feature-fdata-pointer-map)
                        (db/tx-run! cfg schedule-fragment-checks))
                      (when (contains? cf/flags :file-media-gc)
                        (db/tx-run! cfg schedule-media-check)))
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)})
