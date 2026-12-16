;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-data-refs-job-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.jobs :as jobs]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- submit-index
  [params]
  (jobs/submit th/*system* {::jobs/name :index-file-data-refs
                            ::jobs/params params
                            ::jobs/label (str (:file-id params) "/" (:file-data-id params))
                            ::jobs/skip-if-active true
                            ::jobs/replay-safe true}))

(defn- run-ready-retry
  [job-id]
  (th/db-exec-one! ["UPDATE job SET scheduled_at = clock_timestamp() WHERE id = ?" job-id])
  (th/execute-job th/*system* {:id job-id}))

(defn- submit-index-with-fragments
  [fragment-count]
  (let [profile   (th/create-profile* 1)
        file-id   (:id (th/create-file* 1 {:profile-id (:id profile)
                                           :project-id (:default-project-id profile)}))
        data-id   (uuid/next)
        pages     (into {}
                        (repeatedly fragment-count
                                    (fn []
                                      (let [page (uuid/next)
                                            id   (uuid/next)]
                                        (th/db-insert! :file-data
                                                       {:file-id file-id :id id :type "fragment"
                                                        :backend "db" :data (blob/encode {})})
                                        [page (th/fragment-pointer file-id id page)]))))]
    (th/db-insert! :file-data {:file-id file-id :id data-id :type "snapshot" :backend "db"
                               :data (blob/encode {:pages-index pages})})
    (let [params {:file-id file-id :file-data-id data-id}]
      {:params params :job-id (submit-index params)})))

(t/deftest the-index-job-requires-a-payload-id
  (let [failure (ex/try! (jobs/submit th/*system* {::jobs/name :index-file-data-refs
                                                   ::jobs/params {:file-id (uuid/next)}}))]
    (t/is (= :data-validation (:code (ex-data failure))))
    (t/is (empty? (th/db-query :job {:name "index-file-data-refs"})))))

(t/deftest index-renews-its-lease-between-fragment-reads
  (let [{:keys [job-id]} (submit-index-with-fragments 2)
        now              (atom (ct/now))
        load-pointer     fdata/load-pointer
        leases           (atom [])]
    (with-redefs [ct/now #(deref now)
                  cf/get-jobs-lease (constantly (ct/duration "5m"))
                  fdata/load-pointer
                  (fn [& args]
                    (let [body  (apply load-pointer args)
                          lease (if (empty? @leases)
                                  ;; Shorten, but do not expire, the first lease so a
                                  ;; renewal before the next read is observable.
                                  (th/db-exec-one! ["UPDATE job
                                                      SET lease_until = clock_timestamp() + interval '1 minute'
                                                    WHERE id = ? RETURNING lease_until" job-id])
                                  (th/db-get :job {:id job-id}))]
                      (swap! leases conj (:lease-until lease))
                      (swap! now ct/plus (ct/duration "4s"))
                      body))]
      (let [{:keys [status result]} (th/execute-job th/*system* {:id job-id})]
        (t/is (= "completed" status))
        (t/is (true? (:indexed result)))))
    (let [[shortened renewed] @leases]
      (t/is (= 2 (count @leases)))
      (t/is (and shortened renewed (ct/is-after? renewed shortened))))))

(t/deftest an-index-attempt-expired-during-its-final-read-does-not-publish
  (let [{:keys [params job-id]} (submit-index-with-fragments 1)
        load-pointer            fdata/load-pointer]
    (with-redefs [fdata/load-pointer
                  (fn [& args]
                    (let [body (apply load-pointer args)]
                      (th/expire-job-attempt job-id)
                      body))]
      (t/is (= "interrupted" (:status (th/execute-job th/*system* {:id job-id})))))
    (t/is (= "running" (:status (jobs/get-job th/*system* job-id))))
    (t/is (nil? (th/db-get :file-data-refs params)))
    (jobs/reconcile-expired th/*system* (cf/get :tenant))
    (t/is (= "retry" (:status (jobs/get-job th/*system* job-id))))
    (let [{:keys [status result attempt-no retry-num]} (run-ready-retry job-id)]
      (t/is (= "completed" status))
      (t/is (= (assoc params :indexed true) result))
      (t/is (= [2 0] [attempt-no retry-num])))))

(t/deftest an-expired-recertification-attempt-preserves-existing-fragment-coverage
  (let [{:keys [params job-id]} (submit-index-with-fragments 1)
        {:keys [file-id file-data-id]} params
        [fragment]              (th/db-query :file-data {:file-id file-id :type "fragment"})
        load-pointer            fdata/load-pointer]
    (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                   VALUES (?, ?, ARRAY[?]::uuid[], '{}'::uuid[])" file-id file-data-id (:id fragment)])
    (with-redefs [fdata/load-pointer
                  (fn [& args]
                    (let [body (apply load-pointer args)]
                      (th/expire-job-attempt job-id)
                      body))]
      (t/is (= "interrupted" (:status (th/execute-job th/*system* {:id job-id})))))
    (let [coverage (th/db-get :file-data-refs params)]
      (t/is (nil? (:media-complete coverage)))
      (t/is (= [(:id fragment)] (db/pgarray->vector (:fragment-ids coverage)))))
    (jobs/reconcile-expired th/*system* (cf/get :tenant))
    (t/is (= (assoc params :indexed true) (:result (run-ready-retry job-id))))
    (t/is (true? (:media-complete (th/db-get :file-data-refs params))))))

(t/deftest committed-index-coverage-survives-a-lost-attempt-and-replay
  (let [{:keys [params job-id]} (submit-index-with-fragments 1)
        {:keys [attempt-token]} (th/claim-job th/*system* job-id)]
    (try
      (let [result (th/run-claimed-handler th/*system* job-id params)]
        (t/is (= (assoc params :indexed true) result))
        (th/expire-job-attempt job-id)
        (t/is (zero? (jobs/complete th/*system* :job-id job-id
                                    :attempt-token attempt-token :result result))))
      (finally
        (jobs/cleanup-throttle job-id attempt-token)))
    (jobs/reconcile-expired th/*system* (cf/get :tenant))
    (t/is (= "retry" (:status (jobs/get-job th/*system* job-id))))
    (let [fragments (some-> (th/db-get :file-data-refs params) :fragment-ids db/pgarray->vector)]
      (t/is (= 1 (count fragments)))
      (let [{:keys [status result attempt-no retry-num]} (run-ready-retry job-id)]
        (t/is (= "completed" status))
        (t/is (= (assoc params :indexed false) result))
        (t/is (= [2 0] [attempt-no retry-num])))
      (t/is (= fragments
               (some-> (th/db-get :file-data-refs params) :fragment-ids db/pgarray->vector))))))

(t/deftest an-index-failure-only-retries-the-affected-payload
  (let [{:keys [params job-id]}        (submit-index-with-fragments 1)
        {:keys [file-id file-data-id]} params
        later-id                       (uuid/next)
        later-params                   (assoc params :file-data-id later-id)]
    (th/db-update! :file-data {:data (byte-array [1])} {:file-id file-id :id file-data-id})
    (th/db-insert! :file-data {:file-id file-id :id later-id :type "snapshot" :backend "db"
                               :data (blob/encode {})})
    (let [{:keys [status error retry-num]} (th/execute-job th/*system* {:id job-id})]
      (t/is (= "retry" status))
      (t/is (= :file-data-index-failed (:code error)))
      (t/is (= 1 retry-num)))
    (let [later-job               (submit-index later-params)
          {:keys [status result]} (th/execute-job th/*system* {:id later-job})]
      (t/is (= "completed" status))
      (t/is (= (assoc later-params :indexed true) result)))
    (t/is (nil? (th/db-get :file-data-refs params)))
    (th/db-update! :file-data {:data (blob/encode {})} {:file-id file-id :id file-data-id})
    (let [{:keys [status result attempt-no retry-num]} (run-ready-retry job-id)]
      (t/is (= "completed" status))
      (t/is (= (assoc params :indexed true) result))
      (t/is (= [2 1] [attempt-no retry-num])))
    (t/is (some? (th/db-get :file-data-refs params)))))
