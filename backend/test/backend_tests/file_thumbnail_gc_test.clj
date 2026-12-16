;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-thumbnail-gc-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.rpc :as-alias rpc]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [profile n]
  (let [file (:id (th/create-file* n {:profile-id (:id profile)
                                      :project-id (:default-project-id profile)}))]
    (th/db-update! :file {:revn 43} {:id file})
    file))

(defn- insert-thumbnail
  [file-id revn deleted-at]
  (th/db-insert! :file-thumbnail {:file-id file-id :revn revn :deleted-at deleted-at}))

(defn- get-thumbnail
  [file-id revn]
  (th/db-get :file-thumbnail {:file-id file-id :revn revn} {::db/remove-deleted false}))

(defn- register-check
  [file-id deadline]
  (th/db-insert! :file-gc-pending {:file-id file-id :gc "file-thumbnail" :next-attempt-at deadline}))

(defn- run-claimed
  [file-id]
  (let [id (jobs/submit th/*system* {::jobs/name :file-thumbnail-gc
                                     ::jobs/params {:file-id file-id}})]
    (th/execute-job th/*system* {:id id})))

(defn- admit-check
  [file-id]
  (register-check file-id (ct/in-past "1h"))
  (binding [cf/flags (disj cf/flags :file-media-gc :feature-fdata-pointer-map)]
    (th/run-task! :file-gc-scheduler))
  (let [rows (th/db-query :job {:name "file-thumbnail-gc" :status "new"})]
    (t/is (= 1 (count rows)))
    (t/is (= (str file-id) (:label (first rows))))
    (:id (first rows))))

(defn- get-check
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"}))

(t/deftest keeps-latest-preview-until-current-thumbnail-arrives
  (let [file-id (create-file (th/create-profile* 1) 1)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 41 nil)
    (insert-thumbnail file-id 42 nil)
    (register-check file-id (ct/in-past "1h"))
    (t/is (= "completed" (:status (run-claimed file-id))))
    (t/is (some? (:deleted-at (get-thumbnail file-id 40))))
    (t/is (some? (:deleted-at (get-thumbnail file-id 41))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 42))))
    (t/is (nil? (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"})))
    (insert-thumbnail file-id 43 nil)
    (register-check file-id (ct/in-past "1h"))
    (t/is (= "completed" (:status (run-claimed file-id))))
    (t/is (some? (:deleted-at (get-thumbnail file-id 42))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 43))))))

(t/deftest preserves-future-rows-existing-dates-and-other-files
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        other   (create-file profile 2)
        date    (ct/truncate (ct/in-past "2h") :micros)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 41 date)
    (insert-thumbnail file-id 42 nil)
    (insert-thumbnail file-id 43 nil)
    (insert-thumbnail file-id 44 nil)
    (insert-thumbnail file-id 45 date)
    (insert-thumbnail other 40 nil)
    (register-check file-id (ct/in-past "1h"))
    (t/is (= "completed" (:status (run-claimed file-id))))
    (t/is (some? (:deleted-at (get-thumbnail file-id 40))))
    (t/is (= date (:deleted-at (get-thumbnail file-id 41))))
    (t/is (some? (:deleted-at (get-thumbnail file-id 42))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 43))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 44))))
    (t/is (= date (:deleted-at (get-thumbnail file-id 45))))
    (t/is (nil? (:deleted-at (get-thumbnail other 40))))))

(t/deftest no-due-pending-or-trashed-file-does-not-mark
  (let [file-id (create-file (th/create-profile* 1) 1)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (register-check file-id (ct/in-future "1h"))
    (t/is (= "completed" (:status (run-claimed file-id))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
    (th/db-update! :file-gc-pending {:next-attempt-at (ct/in-past "1h")}
                   {:file-id file-id :gc "file-thumbnail"})
    (th/db-update! :file {:deleted-at (ct/now)} {:id file-id})
    (t/is (= "completed" (:status (run-claimed file-id))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"})))))

(t/deftest lost-attempt-does-not-mark-or-acknowledge
  (let [file-id (create-file (th/create-profile* 1) 1)
        params  {:file-id file-id}
        job-id  (jobs/submit th/*system* {::jobs/name :file-thumbnail-gc ::jobs/params params})]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (register-check file-id (ct/in-past "1h"))
    (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
    (th/db-update! :job {:status "aborted"} {:id job-id})
    (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
      (t/is (= :interrupt (:type (ex-data failure)))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"})))))

(t/deftest failure-after-mark-rolls-back-the-whole-check
  (let [file-id (create-file (th/create-profile* 1) 1)
        delete  db/delete!]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [db/delete! (fn [conn table & args]
                               (if (= :file-gc-pending table)
                                 (throw (ex-info "simulated failure" {}))
                                 (apply delete conn table args)))]
      (t/is (some? (ex/try! (th/run-task! :file-thumbnail-gc {:file-id file-id})))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"})))))

(t/deftest locked-file-defers-check-without-waiting
  (let [file-id (create-file (th/create-profile* 1) 1)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (register-check file-id (ct/in-past "1h"))
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" file-id])
                  (t/is (= "completed" (:status (run-claimed file-id))))))
    (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"})))))

(t/deftest project-deleted-after-admission-defers-marking
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (let [job-id (admit-check file-id)
          check  (get-check file-id)]
      (th/db-update! :project {:deleted-at (ct/in-future "1h")}
                     {:id (:default-project-id profile)})
      (let [job (th/execute-job th/*system* {:id job-id})]
        (t/is (= "failed" (:status job)))
        (t/is (= :not-found (get-in job [:error :type]))))
      (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
      (t/is (nil? (:deleted-at (get-thumbnail file-id 42))))
      (t/is (= check (get-check file-id))))))

(t/deftest team-deleted-after-admission-defers-marking
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (let [job-id (admit-check file-id)
          check  (get-check file-id)]
      (th/db-update! :team {:deleted-at (ct/in-future "1h")}
                     {:id (:default-team-id profile)})
      (t/is (nil? (:deleted-at (th/db-get :file {:id file-id}))))
      (t/is (nil? (:deleted-at (th/db-get :project {:id (:default-project-id profile)}))))
      (let [job (th/execute-job th/*system* {:id job-id})]
        (t/is (= "failed" (:status job)))
        (t/is (= :not-found (get-in job [:error :type]))))
      (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
      (t/is (nil? (:deleted-at (get-thumbnail file-id 42))))
      (t/is (= check (get-check file-id))))))

(t/deftest deleted-sole-owner-after-admission-defers-marking
  (let [profile (th/create-profile* 1)
        team-id (:default-team-id profile)
        file-id (create-file profile 1)]
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (let [members (th/db-query :team-profile-rel {:team-id team-id})
          job-id  (admit-check file-id)
          check   (get-check file-id)]
      (t/is (= 1 (count members)))
      (t/is (= (:id profile) (:profile-id (first members))))
      (t/is (true? (:is-owner (first members))))
      (th/db-update! :profile {:deleted-at (ct/in-future "1h")} {:id (:id profile)})
      (t/is (nil? (:deleted-at (th/db-get :file {:id file-id}))))
      (t/is (nil? (:deleted-at (th/db-get :project {:id (:default-project-id profile)}))))
      (t/is (nil? (:deleted-at (th/db-get :team {:id team-id}))))
      (t/is (= "completed" (:status (th/execute-job th/*system* {:id job-id}))))
      (t/is (nil? (:deleted-at (get-thumbnail file-id 40))))
      (t/is (nil? (:deleted-at (get-thumbnail file-id 42))))
      (t/is (= check (get-check file-id))))))

(t/deftest snapshot-restored-after-admission-keeps-invalidation-dates
  (let [profile  (th/create-profile* 1)
        file-id  (create-file profile 1)
        snapshot (th/command! {::th/type :create-file-snapshot
                               ::rpc/profile-id (:id profile)
                               :file-id file-id
                               :label "Before restore"})]
    (t/is (th/success? snapshot))
    (insert-thumbnail file-id 40 nil)
    (insert-thumbnail file-id 42 nil)
    (insert-thumbnail file-id 43 (ct/in-past "1h"))
    (let [job-id  (admit-check file-id)
          check   (get-check file-id)
          restore (th/command! {::th/type :restore-file-snapshot
                                ::rpc/profile-id (:id profile)
                                :file-id file-id
                                :id (get-in snapshot [:result :id])})]
      (t/is (th/success? restore))
      (t/is (= check (get-check file-id)))
      (let [dates (mapv #(-> (get-thumbnail file-id %) :deleted-at) [40 42 43])]
        (t/is (every? some? dates))
        (t/is (= "completed" (:status (th/execute-job th/*system* {:id job-id}))))
        (t/is (= dates (mapv #(-> (get-thumbnail file-id %) :deleted-at) [40 42 43])))
        (t/is (nil? (get-check file-id)))))))
