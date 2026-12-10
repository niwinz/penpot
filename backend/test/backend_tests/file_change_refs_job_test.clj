;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-change-refs-job-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-change-refs :as refs]
   [app.features.file-changes :as fchanges]
   [app.jobs :as jobs]
   [app.util.blob :as blob]
   [app.worker :as wrk]
   [app.worker.runner :as runner]
   [backend-tests.helpers :as th]
   [clojure.test :as t])
  (:import
   java.util.UUID))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  []
  (let [profile (th/create-profile* 1)]
    (:id (th/create-file* 1 {:profile-id (:id profile)
                             :project-id (:default-project-id profile)}))))

(defn- run-file-index
  [file-id]
  (th/run-task! :index-file-refs {:file-id file-id}))

(defn- run-index
  [file-id change-id]
  (th/run-task! :index-file-change-refs {:file-id file-id :change-id change-id}))

(defn- index-jobs
  []
  (th/db-query :job {:name "index-file-change-refs"}))

(defn- finish-queued-job
  [{:keys [id queue tenant] :as job}]
  (let [cfg                         (assoc th/*system*
                                           ::runner/id "file-change-refs-test"
                                           ::runner/queue queue
                                           ::wrk/tenant tenant)
        {:keys [status result error]} (#'runner/execute-job cfg job)]
    (when-not (= "completed" status)
      (throw (ex-info "queued job did not complete" {:id id :status status} error)))
    (t/is (= 1 (jobs/complete cfg :job-id id :result result)))
    (jobs/get-job cfg id)))

(defn- insert-snapshot
  [file-id id revn payload]
  (th/db-insert! :file-change {:file-id file-id :id id :kind fchanges/snapshot-kind
                               :revn revn :label "snapshot"})
  (th/db-insert! :file-data {:file-id file-id :id id :type "snapshot" :backend "db"
                             :data payload}))

(defn- insert-revision
  [file-id id revn redo]
  (th/db-insert! :file-change {:file-id file-id :id id :kind fchanges/revision-kind :revn revn})
  (th/db-insert! :file-data {:file-id file-id :id id :type "revision" :backend "db"
                             :data (blob/encode {:commits [{:redo-changes redo}]})}))

(defn- missing-change-ids
  [file-id]
  (db/tx-run! th/*system*
              (fn [cfg]
                (into #{} (map :id) (refs/plan-missing-change-ids cfg file-id)))))

(t/deftest the-index-job-requires-a-change-id
  (let [failure (ex/try! (jobs/submit th/*system* {::jobs/name :index-file-change-refs
                                                   ::jobs/params {:file-id (uuid/next)}}))]
    (t/is (= :data-validation (:code (ex-data failure))))
    (t/is (empty? (index-jobs)))))

(t/deftest queued-jobs-index-both-arrays-for-only-eligible-changes
  (let [file-id        (create-file)
        snapshot-id    (uuid/next)
        revision-id    (uuid/next)
        ephemeral-id   (uuid/next)
        page-id        (uuid/next)
        fragment-id    (uuid/next)
        snapshot-media (uuid/next)
        revision-media (uuid/next)
        page           {:objects {(uuid/next) {:fills [{:fill-image {:id snapshot-media}}]}}}]
    (th/db-insert! :file-data {:file-id file-id :id fragment-id :type "fragment" :backend "db"
                               :data (blob/encode page)})
    (insert-snapshot file-id snapshot-id 0
                     (blob/encode {:pages-index {page-id (th/fragment-pointer file-id fragment-id page-id)}}))
    (insert-revision file-id revision-id 1 [{:type :add-media :object {:id revision-media}}])
    (th/db-insert! :file-change {:file-id file-id :id ephemeral-id :kind fchanges/revision-kind
                                 :revn 0 :deleted-at (ct/in-future "1h")})

    (let [job-id (jobs/submit th/*system* {::jobs/name :index-file-refs
                                           ::jobs/params {:file-id file-id}})
          job    (finish-queued-job (th/db-get :job {:id job-id}))]
      (t/is (= "completed" (:status job)))
      (t/is (= {:file-id file-id :scheduled 2} (:result job))))
    (t/is (empty? (th/db-query :file-change-refs {:file-id file-id})))
    (t/is (= #{snapshot-id revision-id} (missing-change-ids file-id)))

    (let [queued (index-jobs)]
      (t/is (= 2 (count queued)))
      (t/is (= #{(str file-id "/" snapshot-id) (str file-id "/" revision-id)}
               (into #{} (map :label) queued)))
      (let [completed (mapv finish-queued-job queued)]
        (t/is (every? #(= "completed" (:status %)) completed))
        (t/is (= #{{:file-id file-id :change-id snapshot-id :indexed true}
                   {:file-id file-id :change-id revision-id :indexed true}}
                 (into #{} (map :result) completed)))))

    (t/is (= {snapshot-id [[fragment-id] [snapshot-media]]
              revision-id [[] [revision-media]]}
             (into {}
                   (map (fn [{:keys [file-change-id fragment-ids media-ids]}]
                          [file-change-id [(db/pgarray->vector fragment-ids)
                                           (db/pgarray->vector media-ids)]]))
                   (th/db-query :file-change-refs {:file-id file-id}))))
    (t/is (empty? (refs/get-missing-change-ids th/*system* file-id 10)))
    (t/is (= {:file-id file-id :scheduled 0} (run-file-index file-id)))
    (t/is (= 2 (count (index-jobs))))))

(t/deftest scheduler-queues-uncovered-changes-without-indexing
  (let [file-id    (create-file)
        change-ids (mapv #(UUID. 0 (long %)) (range 1 1035))
        first-id   (first change-ids)]
    (doseq [[i id] (map-indexed vector change-ids)]
      (th/db-insert! :file-change {:file-id file-id :id id :kind fchanges/snapshot-kind
                                   :revn (inc i)
                                   :data (if (= id first-id) (blob/encode {}) (byte-array [1]))}))
    (db/run! th/*system* refs/index-change file-id first-id)
    (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
      (let [id  (jobs/submit th/*system* {::jobs/name :index-file-refs
                                          ::jobs/params {:file-id file-id}})
            job (jobs/get-job th/*system* id)]
        (t/is (= 1 (jobs/claim th/*system* id (:scheduled-at job))))
        (let [failure (ex/try! (jobs/complete th/*system* :job-id id
                                              :result {:file-id file-id :scheduled -1}))]
          (t/is (= :invalid-result (:code (ex-data failure)))))
        (let [result (run-file-index file-id)]
          (t/is (= {:file-id file-id :scheduled 1033} result))
          (t/is (= 1 (jobs/complete th/*system* :job-id id :result result)))
          (t/is (= result (:result (jobs/get-job th/*system* id))))))
      (t/is (= {:file-id file-id :scheduled 0} (run-file-index file-id)))
      (let [missing-id (uuid/next)]
        (t/is (= {:file-id missing-id :scheduled 0} (run-file-index missing-id)))))
    (t/is (= (set (map str (rest change-ids)))
             (into #{} (map (comp :change-id db/decode-json-pgobject :params)) (index-jobs))))
    (t/is (= (set (rest change-ids)) (missing-change-ids file-id)))
    (t/is (empty? (th/db-query :job {:name "file-fragments-gc"})))))

(t/deftest scheduler-rolls-back-all-submissions-on-failure
  (let [file-id (create-file)
        submit  jobs/submit
        calls   (atom 0)]
    (doseq [revn [1 2]]
      (insert-snapshot file-id (uuid/next) revn (blob/encode {})))
    (with-redefs [jobs/submit (fn [cfg options]
                                (if (= 2 (swap! calls inc))
                                  (throw (ex-info "submission failed" {}))
                                  (submit cfg options)))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"submission failed"
                              (run-file-index file-id))))
    (t/is (empty? (index-jobs)))
    (t/is (= {:file-id file-id :scheduled 2} (run-file-index file-id)))))

(t/deftest a-running-index-job-is-not-scheduled-again
  (let [file-id   (create-file)
        change-id (uuid/next)]
    (insert-revision file-id change-id 1 [])
    (t/is (= {:file-id file-id :scheduled 1} (run-file-index file-id)))
    (let [{:keys [id scheduled-at]} (first (index-jobs))]
      (t/is (= 1 (jobs/claim th/*system* id scheduled-at)))
      (t/is (= {:file-id file-id :scheduled 0} (run-file-index file-id)))
      (let [failure (ex/try! (jobs/complete th/*system* :job-id id
                                            :result {:file-id file-id :change-id change-id :indexed 1}))]
        (t/is (= :invalid-result (:code (ex-data failure)))))
      (let [result (run-index file-id change-id)]
        (t/is (= {:file-id file-id :change-id change-id :indexed true} result))
        (t/is (= 1 (jobs/complete th/*system* :job-id id :result result)))
        (t/is (= result (:result (jobs/get-job th/*system* id))))))
    (t/is (= {:file-id file-id :change-id change-id :indexed false} (run-index file-id change-id)))
    (t/is (= 1 (count (index-jobs))))))

(t/deftest index-skips-a-snapshot-without-a-payload
  (let [file-id  (create-file)
        snapshot (UUID. 0 1)
        revision (UUID. 0 2)]
    (th/db-insert! :file-change {:file-id file-id :id snapshot :kind fchanges/snapshot-kind
                                 :label "missing"})
    (insert-revision file-id revision 1 [])

    (t/is (= {:file-id file-id :change-id snapshot :indexed false} (run-index file-id snapshot)))
    (t/is (= {:file-id file-id :change-id revision :indexed true} (run-index file-id revision)))
    (t/is (= #{snapshot} (missing-change-ids file-id)))))

(t/deftest an-index-failure-only-retries-the-affected-change
  (let [file-id    (create-file)
        first-id   (UUID. 0 1)
        failing-id (UUID. 0 2)
        later-id   (UUID. 0 3)
        fragment   (uuid/next)
        payload    (blob/encode {:components (th/fragment-pointer file-id fragment)})]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {})})
    (doseq [[revn id] (map-indexed vector [first-id failing-id later-id])]
      (insert-snapshot file-id id revn (if (= id failing-id) (byte-array [1]) payload)))

    (t/is (= {:file-id file-id :scheduled 3} (run-file-index file-id)))
    (t/is (:indexed (run-index file-id first-id)))
    (let [failure (ex/try! (run-index file-id failing-id))]
      (t/is (= ::wrk/retry (:type (ex-data failure))))
      (t/is (= :file-change-index-failed (:code (ex-data failure))))
      (t/is (= failing-id (:change-id (ex-data failure))))
      (t/is (= (ct/duration "1m") (:delay (ex-data failure)))))
    (t/is (= #{failing-id later-id} (missing-change-ids file-id)))
    (t/is (:indexed (run-index file-id later-id)))
    (t/is (= #{failing-id} (missing-change-ids file-id)))

    (th/db-update! :file-data {:data payload} {:file-id file-id :id failing-id})
    (t/is (:indexed (run-index file-id failing-id)))
    (t/is (empty? (missing-change-ids file-id)))))
