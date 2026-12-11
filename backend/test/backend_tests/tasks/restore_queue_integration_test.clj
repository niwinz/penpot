;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns backend-tests.tasks.restore-queue-integration-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.main :as main]
   [app.metrics :as-alias mtx]
   [app.msgbus :as-alias mbus]
   [app.redis :as rds]
   [app.rpc :as-alias rpc]
   [app.tasks.purge-queue :as purge-queue]
   [app.worker :as wrk]
   [app.worker.dispatcher :as wdisp]
   [app.worker.runner :as wrkr]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each (th/serial th/database-reset th/clean-storage))

(defn- get-free-purge-slots
  []
  (db/tx-run! th/*system*
              (fn [{:keys [::db/conn]}]
                (purge-queue/get-free-slots conn (cf/get :tenant)))))

(defn- dispatch
  []
  (wdisp/run-batch {::db/pool th/*pool*
                    ::rds/client (get th/*system* :app.redis/client)
                    ::mtx/metrics (get th/*system* :app.metrics/metrics)
                    ::wrk/tenant (cf/get :tenant)
                    ::wdisp/lease (cf/get-jobs-lease)
                    ::wdisp/batch-size 100
                    ::wdisp/timeout (ct/duration "10s")}))

(defn- run-one
  [queue defs]
  (with-open [conn (rds/connect {::rds/client (get th/*system* :app.redis/client)
                                 ::mtx/metrics (get th/*system* :app.metrics/metrics)})]
    (@#'wrkr/run-worker-loop
     {::db/pool th/*pool*
      ::rds/conn conn
      ::jobs/defs defs
      ::mtx/metrics (get th/*system* :app.metrics/metrics)
      ::mbus/msgbus (get th/*system* :app.msgbus/msgbus)
      ::wrkr/id "restore-queue-test"
      ::wrkr/queue (name queue)
      ::wrk/tenant (cf/get :tenant)
      ::wrkr/timeout (ct/duration {:millis 200})})))

(t/deftest restore-runner-is-wired-to-a-dedicated-queue
  (let [restore (get main/worker-config [:app.main/restore ::wrk/runner])
        purge   (get main/worker-config [:app.main/purge ::wrk/runner])]
    (t/is (= :restore (::wrk/queue restore)))
    (t/is (pos? (::wrk/parallelism restore)))
    (t/is (= :purge (::wrk/queue purge)))
    (t/is (pos? (::wrk/parallelism purge)))))

(t/deftest restore-bypasses-old-default-runner-and-full-purge-queue
  (let [profile  (th/create-profile* 1)
        file-id  (:id (th/create-file* 1 {:profile-id (:id profile)
                                          :project-id (:default-project-id profile)}))
        defs     (jobs/get-defs th/*system*)
        old-defs (dissoc defs :restore-deleted-team-files
                         :propagate-restore-file-deletions)
        capacity (get-free-purge-slots)]
    (th/db-update! :file {:deleted-at (ct/in-future "24h")} {:id file-id})
    (let [out    (th/command! {::th/type :restore-deleted-team-files
                               ::rpc/profile-id (:id profile)
                               :team-id (:default-team-id profile)
                               :ids #{file-id}})
          job    (first (th/db-query :job {:name "restore-deleted-team-files"}))
          job-id (:id job)]
      (t/is (th/success? out))
      (t/is (some? job-id))
      (t/is (= "restore" (:queue job)))
      (t/is (pos? capacity))
      (t/is (= capacity (get-free-purge-slots)))
      ;; Delayed jobs still occupy the purge admission budget.
      (let [purge-ids (vec
                       (repeatedly capacity
                                   #(jobs/submit th/*system*
                                                 {::jobs/name :purge-file
                                                  ::jobs/queue :purge
                                                  ::jobs/delay (ct/duration "1h")
                                                  ::jobs/params {:file-id (uuid/next)
                                                                 :legacy true}})))]
        (t/is (zero? (get-free-purge-slots)))
        (dispatch)
        (t/is (= "scheduled" (:status (jobs/get-job th/*system* job-id))))
        (run-one :default old-defs)
        (t/is (= "scheduled" (:status (jobs/get-job th/*system* job-id))))
        (run-one :restore defs)
        (let [result (jobs/get-job th/*system* job-id)]
          (t/is (= "completed" (:status result)))
          (t/is (= #{file-id} (:result result))))
        (t/is (nil? (:deleted-at (th/db-get :file {:id file-id}
                                            {::db/remove-deleted false}))))
        (t/is (= [:end #{file-id}] (last (th/consume-sse (:result out)))))
        (t/is (zero? (get-free-purge-slots)))
        (jobs/cancel th/*system* (first purge-ids))
        (t/is (= 1 (get-free-purge-slots)))))))
