;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.offload-file-data-history-scheduler
  (:require
   [app.common.schema :as sm]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.metrics :as mtx]
   [app.tasks.offload-file-data-history :as history]
   [integrant.core :as ig]))

(defn- admit
  [cfg]
  (let [result (reduce (fn [result {:keys [file-id file-data-id]}]
                         (jobs/heartbeat cfg)
                         (if (jobs/submit cfg {::jobs/name :offload-file-data-history
                                               ::jobs/params {:file-id file-id :file-data-id file-data-id}
                                               ::jobs/label (str file-id "/" file-data-id)
                                               ::jobs/queue :maintenance
                                               ::jobs/priority 50
                                               ::jobs/replay-safe true
                                               ::jobs/skip-if-active true})
                           (update result :scheduled inc)
                           (update result :skipped inc)))
                       {:scheduled 0 :skipped 0}
                       (history/plan-candidates cfg))]
    ;; Lock the attempt last: heartbeats use another connection.
    (when-let [job-id jobs/*job-id*]
      (jobs/protect-attempt cfg job-id))
    result))

(def ^:private schema:params
  [:map {:closed true}])

(def ^:private valid-config?
  (sm/validator [:map ::db/pool ::mtx/metrics]))

(defmethod ig/init-key ::job-def
  [_ cfg]
  (assert (valid-config? cfg) "expected a database pool and metrics")
  {::jobs/name          :offload-file-data-history-scheduler
   ::jobs/schema        schema:params
   ::jobs/handler       (fn [_context _params]
                          (if (contains? cf/flags :tiered-file-data-storage)
                            (db/tx-run! cfg admit)
                            {:scheduled 0 :skipped 0}))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)
   ::jobs/result-schema [:map [:scheduled :int] [:skipped :int]]})
