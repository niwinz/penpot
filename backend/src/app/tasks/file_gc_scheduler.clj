;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-gc-scheduler
  (:require
   [app.common.schema :as sm]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.jobs :as jobs]
   [integrant.core :as ig]))

(def ^:private sql:get-due-files
  "SELECT pending.file_id, t.id AS team_id
     FROM file_gc_pending AS pending
     JOIN file AS f ON f.id = pending.file_id
     JOIN project AS p ON p.id = f.project_id
     JOIN team AS t ON t.id = p.team_id
    WHERE pending.gc = ? AND pending.next_attempt_at <= now()
      AND f.deleted_at IS NULL AND p.deleted_at IS NULL AND t.deleted_at IS NULL
    ORDER BY pending.next_attempt_at, pending.file_id")

(defn- schedule-checks
  [cfg gc job-name]
  (reduce (fn [_ {:keys [file-id team-id]}]
            (jobs/heartbeat cfg)
            (when-not (deletion-model/profile-root-hidden-team? cfg team-id)
              (jobs/submit cfg {::jobs/name job-name
                                ::jobs/params {:file-id file-id}
                                ::jobs/label (str file-id)
                                ::jobs/skip-if-active true}))
            nil)
          nil
          (db/plan cfg [sql:get-due-files gc] {:fetch-size 100})))

(def ^:private schema:params [:map {:closed true}])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :file-gc-scheduler
   ::jobs/schema    schema:params
   ::jobs/handler   (fn [_ _]
                      (when (contains? cf/flags :feature-fdata-pointer-map)
                        (db/tx-run! cfg schedule-checks "fragments" :file-fragments-gc))
                      (when (contains? cf/flags :file-media-gc)
                        (db/tx-run! cfg schedule-checks "media" :file-media-gc)))
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)})
