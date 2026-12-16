;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-fragment-purge-scheduler
  (:require
   [app.common.schema :as sm]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.tasks.file-data-purge :as purge]
   [integrant.core :as ig]))

(def ^:private sql:get-due-marks
  "SELECT file_id, id FROM file_data
    WHERE type = 'fragment' AND deleted_at <= now()
    ORDER BY deleted_at, file_id, id")

(defn- schedule-fragment-purges
  [cfg]
  (reduce (fn [_ {:keys [file-id id]}]
            (jobs/heartbeat cfg)
            (purge/submit cfg :purge-fragment {:file-id file-id :fragment-id id} id)
            nil)
          nil
          (db/plan cfg [sql:get-due-marks] {:fetch-size 100})))

(def ^:private schema:params [:map {:closed true}])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :file-fragment-purge-scheduler
   ::jobs/schema    schema:params
   ::jobs/handler   (fn [_ _]
                      (when (contains? cf/flags :feature-fdata-pointer-map)
                        (db/tx-run! cfg schedule-fragment-purges)))
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)})
