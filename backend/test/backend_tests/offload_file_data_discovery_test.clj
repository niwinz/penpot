;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.offload-file-data-discovery-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-changes :as changes]
   [app.jobs :as jobs]
   [app.main :as main]
   [app.util.blob :as blob]
   [app.worker.cron :as cron]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(def ^:private scheduler :offload-file-data-history-scheduler)

(defn- create-file
  []
  (let [profile (th/create-profile* 1)]
    (:id (th/create-file* 1 {:profile-id (:id profile)
                             :project-id (:default-project-id profile)}))))

(defn- insert-snapshot
  [file-id revn & {:keys [created-at deleted-at] :or {created-at (ct/in-past "2h")}}]
  (let [id (uuid/next)]
    (th/db-insert! :file-change {:file-id file-id :id id :kind changes/snapshot-kind
                                 :revn revn :deleted-at deleted-at})
    (th/db-insert! :file-data {:file-id file-id :id id :type "snapshot" :backend "db"
                               :data (blob/encode {:pages-index {}}) :created-at created-at})
    id))

(defn- get-jobs
  []
  (th/db-query :job {:name "offload-file-data-history"}))

(defn- run-scheduler
  []
  (th/run-task! scheduler {}))

(t/deftest cron-registers-an-exclusive-job-only-when-enabled
  (binding [cf/flags (disj cf/flags :tiered-file-data-storage)]
    (t/is (not-any? #(= scheduler (:job %)) (main/worker-cron-entries))))
  (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
    (let [entry (first (filter #(= scheduler (:job %)) (main/worker-cron-entries)))
          entry (assoc entry :id scheduler)]
      (t/is (some? (:cron entry)))
      (t/is (uuid? (cron/submit-cron-job th/*system* entry)))
      (t/is (nil? (cron/submit-cron-job th/*system* entry))))))

(t/deftest pending-cleanup-takes-precedence-over-history
  (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
    (insert-snapshot (create-file) 1)
    (t/is (= {:scheduled 1 :skipped 0} (run-scheduler)))
    (let [[move] (get-jobs)
          entry  (first (filter #(= :storage-pending-gc (:job %)) (main/worker-cron-entries)))
          _      (th/db-update! :job {:scheduled-at (ct/in-past "1m")} {:id (:id move)})
          id     (cron/submit-cron-job th/*system* (assoc entry :id (:job entry)))
          scope  {:tenant (cf/get :tenant) :queue :maintenance}]
      (t/is (= "postgres/maintenance" (:queue move)))
      (t/is (= id (:id (jobs/claim-next th/*system* scope))))
      (t/is (= (:id move) (:id (jobs/claim-next th/*system* scope)))))))

(t/deftest admits-only-eligible-history-and-recovers-after-terminal-failure
  (let [file-id  (create-file)
        good     (insert-snapshot file-id 1)
        _        (insert-snapshot file-id 2 :created-at (ct/in-past "59m"))
        _        (insert-snapshot file-id 3 :deleted-at (ct/in-past "1m"))]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (t/is (= {:scheduled 1 :skipped 0} (run-scheduler)))
      (t/is (= {:scheduled 0 :skipped 1} (run-scheduler)))
      (let [[job] (get-jobs)]
        (t/is (= (str file-id "/" good) (:label job)))
        (with-redefs [fdata/upload-file-data (fn [& _] (throw (ex-info "test storage failure" {})))]
          (th/db-update! :job {:max-retries 0} {:id (:id job)})
          (t/is (= "failed" (:status (th/execute-job th/*system* job))))))
      (t/is (= {:scheduled 1 :skipped 0} (run-scheduler)))
      (let [job (first (filter #(= "new" (:status %)) (get-jobs)))]
        (t/is (= "completed" (:status (th/execute-job th/*system* job)))))
      (t/is (= {:scheduled 0 :skipped 0} (run-scheduler))))))

(t/deftest rolls-back-the-whole-pass-when-a-submit-fails
  (let [file-id (create-file)
        _       (insert-snapshot file-id 1)
        _       (insert-snapshot file-id 2)
        submit  jobs/submit
        calls   (atom 0)]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (with-redefs [jobs/submit (fn [cfg opts]
                                  (if (= 2 (swap! calls inc))
                                    (do
                                      (t/is (empty? (get-jobs)))
                                      (throw (ex-info "test admission failure" {})))
                                    (submit cfg opts)))]
        (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"test admission failure" (run-scheduler))))
      (t/is (empty? (get-jobs)))
      (t/is (= {:scheduled 2 :skipped 0} (run-scheduler))))))

(t/deftest a-lost-scheduler-attempt-cannot-admit-jobs
  (let [file-id (create-file)
        _       (insert-snapshot file-id 1)
        job-id  (jobs/submit th/*system* {::jobs/name scheduler ::jobs/params {}})
        submit  jobs/submit]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (with-redefs [jobs/submit (fn [cfg opts]
                                  (let [id (submit cfg opts)]
                                    (th/expire-job-attempt job-id)
                                    id))]
        (t/is (= "interrupted" (:status (th/execute-job th/*system* {:id job-id})))))
      (t/is (empty? (get-jobs)))
      (t/is (= {:scheduled 1 :skipped 0} (run-scheduler))))))

(defn- recover-unsettled-attempt
  [job-id]
  (th/expire-job-attempt job-id)
  (jobs/reconcile-expired th/*system* (cf/get :tenant))
  (t/is (= "retry" (:status (jobs/get-job th/*system* job-id))))
  ;; Make the attempt claimable without waiting for the recovery backoff.
  (th/db-update! :job {:scheduled-at (ct/in-past "1m")} {:id job-id}))

(t/deftest replay-after-a-business-commit-does-not-duplicate-admission-or-movement
  (let [file-id      (create-file)
        data-id      (insert-snapshot file-id 1)
        scheduler-id (jobs/submit th/*system* {::jobs/name scheduler
                                               ::jobs/params {}
                                               ::jobs/replay-safe true})]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (t/is (some? (th/claim-job th/*system* scheduler-id)))
      (t/is (= {:scheduled 1 :skipped 0}
               (th/run-claimed-handler th/*system* scheduler-id {})))
      (recover-unsettled-attempt scheduler-id)
      (let [outcome (th/execute-job th/*system* {:id scheduler-id})
            [move :as moves] (get-jobs)]
        (t/is (= "completed" (:status outcome)))
        (t/is (= {:scheduled 0 :skipped 1} (:result outcome)))
        (t/is (= 1 (count moves)))
        (t/is (some? (th/claim-job th/*system* (:id move))))
        (t/is (= 1 (:offloaded (th/run-claimed-handler th/*system* (:id move)
                                                       (db/decode-json-pgobject (:params move))))))
        (let [where     {:file-id file-id :id data-id}
              object-id (:storage-object-id (th/db-get :file-data where))]
          (t/is (uuid? object-id))
          (recover-unsettled-attempt (:id move))
          (with-redefs [fdata/upload-file-data (fn [& _] (throw (AssertionError. "Unexpected repeat upload")))]
            (let [outcome (th/execute-job th/*system* move)]
              (t/is (= "completed" (:status outcome)))
              (t/is (= {:offloaded 0 :bytes 0} (:result outcome)))))
          (t/is (= object-id (:storage-object-id (th/db-get :file-data where)))))))))

(t/deftest a-failed-payload-does-not-block-other-payloads-in-the-same-file
  (let [file-id (create-file)
        broken  (insert-snapshot file-id 1)
        good    (insert-snapshot file-id 2)
        upload  fdata/upload-file-data]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (t/is (= {:scheduled 2 :skipped 0} (run-scheduler)))
      (let [by-label (into {} (map (juxt :label identity)) (get-jobs))
            failed   (get by-label (str file-id "/" broken))
            other    (get by-label (str file-id "/" good))]
        (th/db-update! :job {:max-retries 0} {:id (:id failed)})
        (with-redefs [fdata/upload-file-data (fn [cfg row]
                                               (if (= broken (:id row))
                                                 (throw (ex-info "test storage failure" {}))
                                                 (upload cfg row)))]
          (t/is (= "failed" (:status (th/execute-job th/*system* failed))))
          (t/is (= "completed" (:status (th/execute-job th/*system* other))))))
      (t/is (= "db" (:backend (th/db-get :file-data {:file-id file-id :id broken}))))
      (t/is (= "storage" (:backend (th/db-get :file-data {:file-id file-id :id good})))))))

(t/deftest a-queued-scheduler-cannot-start-work-with-the-flag-off
  (insert-snapshot (create-file) 1)
  (binding [cf/flags (disj cf/flags :tiered-file-data-storage)]
    (t/is (= {:scheduled 0 :skipped 0} (run-scheduler)))
    (t/is (empty? (get-jobs)))))

(t/deftest a-blocked-upload-does-not-hold-the-default-queue
  (let [file-id (create-file)
        started (promise)
        resume  (promise)
        upload  fdata/upload-file-data]
    (insert-snapshot file-id 1)
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (run-scheduler)
      (let [[job]    (get-jobs)
            other-id (jobs/submit th/*system* {::jobs/name :file-data-refs-scheduler
                                               ::jobs/params {}})]
        (with-redefs [fdata/upload-file-data (fn [cfg row]
                                               (deliver started true)
                                               (assert (true? (deref resume 10000 false)))
                                               (upload cfg row))]
          (let [worker (future (th/execute-job th/*system* job))]
            (try
              (t/is (true? (deref started 10000 false)))
              (t/is (= "completed" (:status (th/execute-job th/*system* {:id other-id}))))
              (finally
                (deliver resume true)
                (t/is (= "completed" (:status (deref worker 10000 nil))))))))))))
