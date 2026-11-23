;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-data-refs-scheduler
  (:require
   [app.common.schema :as sm]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-data-refs :as refs]
   [app.jobs :as jobs]
   [app.metrics :as mtx]
   [integrant.core :as ig]))

(defn execute
  "Scan uncovered payload keys and count newly queued jobs."
  [cfg _params]
  (if (contains? cf/flags :file-data-refs-scheduler)
    (db/tx-run!
     cfg
     (fn [cfg]
       {:scheduled
        (reduce (fn [scheduled {:keys [file-id file-data-id]}]
                  (jobs/heartbeat cfg)
                  (if (jobs/submit cfg {::jobs/name :index-file-data-refs
                                        ::jobs/params {:file-id file-id :file-data-id file-data-id}
                                        ::jobs/label (str file-id "/" file-data-id)
                                        ::jobs/replay-safe true
                                        ::jobs/skip-if-active true})
                    (inc scheduled)
                    scheduled))
                0
                (refs/plan-missing-keys cfg))}))
    {:scheduled 0}))

(def ^:private schema:params
  [:map {:closed true}])

(def ^:private schema:result
  [:map {:closed true}
   [:scheduled [:int {:min 0}]]])

(def ^:private valid-config?
  (sm/validator [:map ::db/pool ::mtx/metrics]))

(defmethod ig/init-key ::job-def
  [_ cfg]
  (assert (valid-config? cfg) "expected a database pool and metrics")
  {::jobs/name          :file-data-refs-scheduler
   ::jobs/schema        schema:params
   ::jobs/handler       (fn [_context params]
                          (execute cfg params))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)
   ::jobs/result-schema schema:result})
