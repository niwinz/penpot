;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.demo-purge-test
  (:require
   [app.common.time :as ct]
   [app.db :as db]
   [app.jobs :as jobs]
   [backend-tests.helpers :as th]
   [backend-tests.job-attempt-fixture :as attempt]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- get-profile-deadline
  [profile-id]
  (:deleted-at (th/db-get :profile {:id profile-id} {::db/remove-deleted false})))

(defn- get-delete-jobs
  []
  (th/db-query :job {:name "delete-object"}))

(t/deftest revoked-demo-purge-rolls-back-profile-and-delete-job
  (let [profile-id (:id (th/create-profile* 1 {:is-demo true}))
        params     {:profile-id profile-id}
        job-id     (attempt/submit-and-claim :demo-purge :default params)
        submit     jobs/submit
        cause      (attempt/run-with-revocation
                    job-id
                    (fn [pause]
                      (with-redefs [jobs/submit (fn [cfg options]
                                                  (let [id (submit cfg options)]
                                                    (when (= :delete-object (::jobs/name options))
                                                      (pause))
                                                    id))]
                        (th/run-claimed-handler th/*system* job-id params))))]
    (t/is (= :job-interrupted (:code (ex-data cause))))
    (t/is (nil? (get-profile-deadline profile-id)))
    (t/is (empty? (get-delete-jobs)))
    (t/is (= "cancelled" (:status (jobs/get-job th/*system* job-id))))))

(defn- check-profile-and-delete-job
  [profile-id deleted-at]
  (let [rows       (get-delete-jobs)
        definition (jobs/get-job-def (jobs/get-defs th/*system*) :delete-object)]
    (t/is (= deleted-at (get-profile-deadline profile-id)))
    (t/is (= 1 (count rows)))
    (t/is (= {:object :profile :id profile-id :deleted-at deleted-at}
             (some->> rows first :params (jobs/decode-params definition))))))

(t/deftest active-demo-purge-commits-profile-and-delete-job
  (let [profile-id (:id (th/create-profile* 1 {:is-demo true}))
        params     {:profile-id profile-id}
        job-id     (attempt/submit-and-claim :demo-purge :default params)
        now        (ct/inst "2025-10-31T00:00:00Z")]
    (binding [ct/*clock* (ct/fixed-clock now)]
      (th/run-claimed-handler th/*system* job-id params))
    (check-profile-and-delete-job profile-id now)))

(t/deftest direct-demo-purge-works-without-an-attempt
  (let [profile-id (:id (th/create-profile* 1 {:is-demo true}))
        now        (ct/inst "2025-10-31T00:00:00Z")]
    (binding [ct/*clock* (ct/fixed-clock now)]
      (th/run-task! :demo-purge {:profile-id profile-id}))
    (check-profile-and-delete-job profile-id now)))
