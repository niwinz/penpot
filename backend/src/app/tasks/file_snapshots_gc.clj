;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns app.tasks.file-snapshots-gc
  (:require
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.db :as db]
   [app.features.file-changes :as fchanges]
   [app.jobs :as jobs]
   [app.metrics :as mtx]
   [app.tasks.file-data-purge :as purge]
   [integrant.core :as ig]))

(def ^:private sql:get-expired-snapshots
  (str "SELECT c.file_id, c.id
          FROM file_change c
         WHERE c.kind = 1
           AND c.deleted_at <= ?
           AND " fchanges/sql:unreferenced-snapshot "
         ORDER BY c.deleted_at, c.file_id, c.id"))

(defn- enqueue-snapshots
  [cfg cutoff]
  (let [scheduled (reduce (fn [scheduled {:keys [file-id id]}]
                            (jobs/heartbeat cfg)
                            (if (purge/submit cfg :purge-file-snapshot {:file-id file-id :snapshot-id id} id)
                              (inc scheduled)
                              scheduled))
                          0
                          (db/plan cfg [sql:get-expired-snapshots cutoff] {:fetch-size 100}))]
    {:scheduled scheduled}))

(def ^:private schema:params
  [:map {:closed true}])

(def ^:private valid-config?
  (sm/validator [:map ::db/pool ::mtx/metrics]))

(defmethod ig/init-key ::job-def
  [_ cfg]
  (assert (valid-config? cfg) "expected a database pool and metrics")
  {::jobs/name          :file-snapshots-gc
   ::jobs/schema        schema:params
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)
   ::jobs/result-schema [:map [:scheduled :int]]
   ::jobs/handler       (fn [_context _params]
                          (db/tx-run! cfg enqueue-snapshots (ct/now)))})
