;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-data-refs-scheduler-test
  (:require
   [app.common.flags :as flags]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.util.blob :as blob]
   [app.worker.runner :as runner]
   [backend-tests.helpers :as th]
   [clojure.java.io :as io]
   [clojure.test :as t])
  (:import
   java.util.UUID))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n id]
  (let [profile (th/create-profile* n)
        file-id (:id (th/create-file* n {:id id
                                         :create-page false
                                         :profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))]
    (th/delete-initial-file-base file-id)
    ;; Start these legacy admission cases with fully covered main.
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id file-id})
    file-id))

(defn- insert-payload
  [file-id id type payload]
  (th/db-insert! :file-data {:file-id file-id :id id :type type :backend "db"
                             :data payload
                             :created-at (ct/in-past "400h")}))

(defn- run-scheduler
  []
  (th/run-task! :file-data-refs-scheduler {}))

(defn- run-index
  [file-id id]
  (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id id}))

(defn- index-jobs
  [tenant]
  (th/db-query :job {:name "index-file-data-refs" :tenant tenant}))

(defn- get-job-by-payload
  [tenant file-id id]
  (th/db-get :job {:name "index-file-data-refs" :tenant tenant :label (str file-id "/" id)}))

(defn- admit-batch
  [tenant from to after-file-id after-id batch-size]
  (let [sql (slurp (io/file ".." "operations" "2.21.0-file-data-refs-admission.sql"))]
    (db/tx-run!
     th/*system*
     (fn [cfg]
       (db/exec-one! cfg ["SELECT set_config('penpot.refs_tenant', ?, true),
                                  set_config('penpot.refs_from_file_id', ?, true),
                                  set_config('penpot.refs_to_file_id', ?, true),
                                  set_config('penpot.refs_after_file_id', ?, true),
                                  set_config('penpot.refs_after_id', ?, true),
                                  set_config('penpot.refs_batch_size', ?, true)"
                          tenant (str from) (str to) (str after-file-id) (str after-id) (str batch-size)])
       (db/exec-one! cfg [sql])))))

(t/deftest scheduler-flag-defaults-on-and-can-be-disabled
  (t/is (contains? (flags/parse flags/default) :file-data-refs-scheduler))
  (t/is (not (contains? (flags/parse flags/default [:disable-file-data-refs-scheduler])
                        :file-data-refs-scheduler))))

(t/deftest streams-all-uncovered-file-data-keys-without-reading-payloads
  (let [file-id    (create-file 1 (uuid/next))
        ids        (mapv #(UUID. 0 (long %)) (range 1 1005))
        revision   (uuid/next)
        fragment   (uuid/next)
        covered    (uuid/next)]
    (doseq [id ids]
      (insert-payload file-id id "snapshot" (byte-array [1])))
    (insert-payload file-id revision "revision" (byte-array [2]))
    (insert-payload file-id fragment "fragment" (byte-array [3]))
    (insert-payload file-id covered "snapshot" (blob/encode {}))
    (t/is (:indexed (run-index file-id covered)))
    (th/db-delete! :file-data-refs {:file-id file-id :file-data-id file-id})

    (binding [cf/flags (-> cf/flags
                           (disj :feature-fdata-pointer-map)
                           (conj :file-data-refs-scheduler))]
      (t/is (= {:scheduled (+ 2 (count ids))} (run-scheduler)))
      (t/is (= {:scheduled 0} (run-scheduler))))
    (let [queued (index-jobs (cf/get :tenant))]
      (t/is (= (set (map str (into [file-id revision] ids)))
               (into #{} (map (comp :file-data-id db/decode-json-pgobject :params)) queued))))
    (t/is (= [covered] (mapv :file-data-id (th/db-query :file-data-refs {:file-id file-id}))))))

(t/deftest schedules-uncertified-history-but-not-legacy-only-partial-results-or-covered-main
  (let [file-id  (create-file 1 (uuid/next))
        snapshot (uuid/next)
        revision (uuid/next)
        partial  (uuid/next)
        body     (blob/encode {:components (th/fragment-pointer file-id (uuid/next))})]
    (insert-payload file-id snapshot "snapshot" (blob/encode {}))
    (insert-payload file-id revision "revision" (blob/encode {:commits [{:redo-changes []}]}))
    (insert-payload file-id partial "snapshot" body)
    (doseq [id [snapshot revision]]
      (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                     VALUES (?, ?, '{}'::uuid[], '{}'::uuid[])" file-id id]))
    (t/is (:indexed (run-index file-id partial)))
    (binding [cf/flags (conj cf/flags :file-data-refs-scheduler)]
      (t/is (= {:scheduled 2} (run-scheduler))))
    (t/is (= (set (map #(str file-id "/" %) [snapshot revision]))
             (set (map :label (index-jobs (cf/get :tenant))))))))

(t/deftest a-disabled-scheduler-job-does-not-admit-work
  (let [file-id (create-file 1 (uuid/next))
        id      (uuid/next)
        job-id  (jobs/submit th/*system* {::jobs/name :file-data-refs-scheduler
                                          ::jobs/params {}})]
    (insert-payload file-id id "snapshot" (blob/encode {}))
    (binding [cf/flags (disj cf/flags :file-data-refs-scheduler)]
      (t/is (= {:status "completed" :result {:scheduled 0}}
               (select-keys (th/execute-job th/*system* {:id job-id}) [:status :result])))
      (t/is (empty? (index-jobs (cf/get :tenant))))
      (t/is (some? (th/db-get :file-data-refs {:file-id file-id :file-data-id file-id}))))))

(t/deftest scheduler-rolls-back-partial-admission-on-failure
  (let [file-id (create-file 1 (uuid/next))
        submit  jobs/submit
        calls   (atom 0)]
    (insert-payload file-id (uuid/next) "snapshot" (blob/encode {}))
    (insert-payload file-id (uuid/next) "snapshot" (blob/encode {}))
    (binding [cf/flags (conj cf/flags :file-data-refs-scheduler)]
      (with-redefs [jobs/submit (fn [cfg options]
                                  (if (= 2 (swap! calls inc))
                                    (throw (ex-info "submission failed" {}))
                                    (submit cfg options)))]
        (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"submission failed"
                                (run-scheduler))))
      (t/is (empty? (index-jobs (cf/get :tenant))))
      (t/is (= {:scheduled 2} (run-scheduler))))))

(t/deftest admission-advances-past-covered-and-ineligible-keys-before-filtering
  (let [file-id (create-file 1 (UUID. 0 100))
        end     (create-file 2 (UUID. 0 200))
        tenant  (cf/get :tenant)
        a       (UUID. 0 1)
        b       (UUID. 0 2)
        c       (UUID. 0 3)
        d       (UUID. 0 4)
        redo    (blob/encode {:commits [{:redo-changes []}]})]
    (insert-payload file-id a "snapshot" (blob/encode {}))
    (insert-payload file-id b "snapshot" (blob/encode {}))
    (insert-payload file-id c "fragment" (blob/encode {}))
    (insert-payload file-id d "revision" redo)
    (insert-payload end d "revision" redo)
    (t/is (:indexed (run-index file-id a)))
    (t/is (:indexed (run-index file-id b)))
    (t/is (= {:scanned 2 :inserted 0 :next-file-id file-id :next-id b}
             (admit-batch tenant file-id end nil nil 2)))
    (t/is (= {:scanned 2 :inserted 1 :next-file-id file-id :next-id d}
             (admit-batch tenant file-id end file-id b 2)))
    (t/is (= {:scanned 2 :inserted 0 :next-file-id file-id :next-id d}
             (admit-batch tenant file-id end file-id b 2)))
    (t/is (= {:scanned 1 :inserted 0 :next-file-id file-id :next-id file-id}
             (admit-batch tenant file-id end file-id d 2)))
    (let [{:keys [scanned inserted next-file-id next-id]}
          (admit-batch tenant file-id end file-id file-id 2)]
      (t/is (= [0 0 nil nil] [scanned inserted next-file-id next-id])))
    (t/is (= [(str file-id "/" d)] (mapv :label (index-jobs tenant))))
    (t/is (nil? (th/db-get :file-data-refs {:file-id file-id :file-data-id d})))))

(t/deftest manual-admission-includes-component-usage-without-recertifying-covered-media
  (let [file-id (create-file 1 (UUID. 0 100))
        id      (UUID. 0 10)
        tenant  (cf/get :tenant)]
    (th/insert-history {:file-id file-id :id id :kind 1 :revn 1}
                       {:type "snapshot" :data (blob/encode {:pages-index {}})})
    (th/db-exec! ["INSERT INTO file_data_refs
                     (file_id, file_data_id, fragment_ids, media_ids, media_complete)
                   VALUES (?, ?, '{}'::uuid[], '{}'::uuid[], TRUE)" file-id id])
    (t/is (= 1 (:inserted (admit-batch tenant file-id nil nil nil 10))))
    (t/is (some? (get-job-by-payload tenant file-id id)))
    (t/is (:indexed (run-index file-id id)))
    (t/is (= 0 (:inserted (admit-batch tenant file-id nil nil nil 10))))))

(defn- run-queued-index
  [tenant id]
  (let [job (jobs/claim th/*system* {:tenant tenant :queue :default})]
    (t/is (= id (:id job)))
    (when (= id (:id job))
      (#'runner/run-job th/*system* job {:heartbeat-sink (constantly true)}))
    (jobs/get-job th/*system* id)))

(t/deftest manual-admission-uses-the-same-tenant-scoped-job-contract-as-the-cron
  (let [file-id    (create-file 1 (uuid/next))
        id         (uuid/next)
        tenant     (cf/get :tenant)
        other      (str "refs-" (uuid/next))
        media-id   (uuid/next)
        job-fields [:name :queue :delivery-mode :label :priority :retry-num :max-retries :status
                    :profile-id :resource-id :expires-at :is-user-job :exclusive :dedupe
                    :attempt-no :attempt-token :lease-until :start-before :replay-safe]]
    (insert-payload file-id id "revision" (blob/encode {:commits [{:redo-changes [{:type :add-media
                                                                                   :object {:id media-id}}]}]}))
    (t/is (= 1 (:inserted (admit-batch other file-id nil nil nil 10))))
    (binding [cf/flags (conj cf/flags :file-data-refs-scheduler)]
      (t/is (= {:scheduled 1} (run-scheduler))))
    (let [manual        (get-job-by-payload other file-id id)
          via-scheduler (get-job-by-payload tenant file-id id)]
      (t/is (= (select-keys via-scheduler job-fields) (select-keys manual job-fields)))
      (t/is (= {:queue "application" :delivery-mode "postgres" :replay-safe true}
               (select-keys manual [:queue :delivery-mode :replay-safe])))
      (t/is (= (db/decode-json-pgobject (:params via-scheduler))
               (db/decode-json-pgobject (:params manual))))
      (t/is (= (ct/truncate (:created-at manual) :millisecond) (:scheduled-at manual)))
      (t/is (= (:created-at manual) (:modified-at manual)))
      (t/is (= 0 (:inserted (admit-batch tenant file-id nil nil nil 10))))
      (binding [cf/flags (disj cf/flags :file-data-refs-scheduler :feature-fdata-pointer-map)]
        (let [completed (run-queued-index other (:id manual))]
          (t/is (= "completed" (:status completed)))
          (t/is (= {:file-id file-id :file-data-id id :indexed true} (:result completed)))))
      (t/is (= "new" (:status (jobs/get-job th/*system* (:id via-scheduler))))))
    (let [coverage (th/db-get :file-data-refs {:file-id file-id :file-data-id id})]
      (t/is (= [media-id] (db/pgarray->vector (:media-ids coverage)))))
    (t/is (= 0 (:inserted (admit-batch other file-id nil nil nil 10))))
    (binding [cf/flags (conj cf/flags :file-data-refs-scheduler)]
      (t/is (= {:scheduled 0} (run-scheduler))))))

(t/deftest the-first-cron-pass-recovers-uncovered-payloads-from-a-partial-manual-pass
  (let [file-id (create-file 1 (UUID. 0 100))
        tenant  (cf/get :tenant)
        a       (UUID. 0 1)
        b       (UUID. 0 2)
        c       (UUID. 0 3)
        d       (UUID. 0 4)]
    (doseq [id [a b c d]]
      (insert-payload file-id id "snapshot" (blob/encode {})))
    (binding [cf/flags (disj cf/flags :file-data-refs-scheduler)]
      (t/is (= 3 (:inserted (admit-batch tenant file-id nil nil nil 3)))))
    (th/db-update! :job {:status "failed"} {:id (:id (get-job-by-payload tenant file-id a))})
    (th/db-update! :job {:status "aborted"} {:id (:id (get-job-by-payload tenant file-id b))})
    (binding [cf/flags (conj cf/flags :file-data-refs-scheduler)]
      (t/is (= {:scheduled 3} (run-scheduler)))
      (t/is (= {:scheduled 0} (run-scheduler))))
    (let [queued (filter #(= "new" (:status %)) (index-jobs tenant))]
      (t/is (= (set (map #(str file-id "/" %) [a b c d])) (set (map :label queued))))
      (t/is (= 4 (count queued))))))
