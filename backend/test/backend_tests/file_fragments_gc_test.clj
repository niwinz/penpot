;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-fragments-gc-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.jobs :as jobs]
   [app.loggers.audit :as audit]
   [app.loggers.audit.consumers :as consumers]
   [app.loggers.audit.consumers.file-change :as file-change]
   [app.rpc :as-alias rpc]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(def ^:private submit-audit audit/submit)

(defn- create-file
  ([] (create-file (th/create-profile* 1)))
  ([profile]
   (let [file (th/create-file* 1 {:profile-id (:id profile)
                                  :project-id (:default-project-id profile)
                                  :features #{"fdata/objects-map"}})]
     (th/db-update! :file {:modified-at (ct/in-past "72h")} {:id (:id file)})
     file)))

(defn- add-payload
  [file-id type]
  (let [id (uuid/next)]
    (th/db-insert! :file-data {:file-id file-id :id id :type type})
    id))

(defn- add-snapshot
  [file-id id]
  (th/db-insert! :file-change {:file-id file-id :id id :kind 1 :deleted-at (ct/in-past "1h")}))

(defn- save-check
  [file-id gc]
  (th/db-insert! :file-gc-pending {:file-id file-id :gc gc :next-attempt-at (ct/in-past "1h")}))

(defn- get-check
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "fragments"}))

(defn- mark
  [file-id]
  (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
    (th/run-task! :file-fragments-gc {:file-id file-id})))

(defn- get-fragment
  [file-id fragment-id]
  (th/db-get :file-data {:file-id file-id :id fragment-id :type "fragment"}
             {::db/remove-deleted false}))

(defn- marked?
  [file-id fragment-id]
  (some? (:deleted-at (get-fragment file-id fragment-id))))

(defn- get-new-job
  [job label]
  (th/db-get :job {:tenant (cf/get :tenant) :name job :label label :status "new"
                   :delivery-mode "postgres" :queue "postgres/default"}))

(defn- admit-check
  [file-id]
  (th/run-task! :file-gc-scheduler)
  (let [job (get-new-job "file-fragments-gc" (str file-id))]
    (t/is (uuid? (:id job)))
    job))

(defn- run-check
  [job]
  (let [outcome (th/execute-job th/*system* job)]
    (t/is (= {:status "completed" :attempt-no 1}
             (select-keys outcome [:status :attempt-no])))))

(defn- assert-check-preserved
  [file-id fragment-id check]
  (let [fragment (get-fragment file-id fragment-id)]
    (t/is (some? fragment))
    (t/is (nil? (:deleted-at fragment)))
    (t/is (= check (get-check file-id)))))

(defn- assert-readmission-marks
  [file-id fragment-id previous-job]
  (when-let [job (admit-check file-id)]
    (t/is (not= (:id previous-job) (:id job)))
    (run-check job)
    (t/is (marked? file-id fragment-id))
    (t/is (nil? (get-check file-id)))
    (t/is (= {:status "completed" :attempt-no 1}
             (select-keys (jobs/get-job th/*system* (:id previous-job))
                          [:status :attempt-no])))))

(defn- cover
  [cfg file-id payload-id ids]
  (db/run! cfg
           (fn [{:keys [::db/conn]}]
             (db/exec-one! conn ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                                  VALUES (?, ?, ?, '{}'::uuid[])
                                  ON CONFLICT (file_id, file_data_id) DO UPDATE SET fragment_ids = excluded.fragment_ids"
                                 file-id payload-id (db/create-array conn "uuid" ids)]))))

(t/deftest marks-only-unreferenced-fragments-and-keeps-other-gcs
  (let [file-id (:id (create-file))
        kept    (add-payload file-id "fragment")
        unused  (add-payload file-id "fragment")]
    (cover th/*system* file-id file-id [kept])
    (save-check file-id "fragments")
    (save-check file-id "other")
    (with-redefs [fdata/resolve-file-data (fn [& _] (throw (ex-info "Unexpected blob read" {})))]
      (mark file-id))
    (t/is (marked? file-id unused))
    (t/is (not (marked? file-id kept)))
    (t/is (nil? (get-check file-id)))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "other"})))
    (t/is (empty? (th/db-exec! ["SELECT id FROM job"])))))

(t/deftest an-edit-since-admission-defers-until-the-new-inactivity-deadline
  (let [file-id (:id (create-file))
        id      (add-payload file-id "fragment")
        now     (ct/truncate (ct/now) :millisecond)]
    (save-check file-id "fragments")
    (th/db-update! :file {:modified-at now} {:id file-id})
    (mark file-id)
    (t/is (= (ct/plus now (cf/get-file-clean-delay)) (:next-attempt-at (get-check file-id))))
    (t/is (not (marked? file-id id)))))

(t/deftest missing-main-is-not-empty-coverage
  (let [file-id (:id (create-file))
        id      (add-payload file-id "fragment")]
    (save-check file-id "fragments")
    (th/db-delete! :file-data {:file-id file-id :id file-id})
    (mark file-id)
    (t/is (some? (get-check file-id)))
    (t/is (not (marked? file-id id)))))

(t/deftest inline-legacy-snapshot-bytes-do-not-fill-a-canonical-coverage-gap
  (let [file-id (:id (create-file))
        id      (add-payload file-id "fragment")]
    (save-check file-id "fragments")
    (th/db-insert! :file-change {:file-id file-id :id (uuid/next) :kind 1 :data (byte-array [1])})
    (mark file-id)
    (t/is (some? (get-check file-id)))
    (t/is (not (marked? file-id id)))))

(t/deftest a-queued-check-preserves-work-when-the-file-enters-trash
  (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
    (let [profile     (th/create-profile* 1)
          file-id     (:id (create-file profile))
          fragment-id (add-payload file-id "fragment")
          modified-at (:modified-at (th/db-get :file {:id file-id}))]
      (cover th/*system* file-id file-id [])
      (save-check file-id "fragments")
      (let [check (get-check file-id)
            job   (admit-check file-id)]
        (t/is (th/success? (th/command! {::th/type :delete-file
                                         ::rpc/profile-id (:id profile)
                                         :id file-id})))
        (let [deadline (:deleted-at (th/db-get :file {:id file-id} {::db/remove-deleted false}))]
          (t/is (and deadline (ct/is-after? deadline (ct/now)))))
        (run-check job)
        (assert-check-preserved file-id fragment-id check)

        (t/is (th/success? (th/command! {::th/type :restore-deleted-team-files
                                         ::rpc/profile-id (:id profile)
                                         :team-id (:default-team-id profile)
                                         :ids #{file-id}})))
        (t/is (= {:status "completed" :result #{file-id}}
                 (select-keys (th/run-pending-restore) [:status :result])))
        (let [restored (th/db-get :file {:id file-id} {::db/remove-deleted false})]
          (t/is (some? restored))
          (t/is (nil? (:deleted-at restored)))
          (t/is (= modified-at (:modified-at restored))))
        (assert-check-preserved file-id fragment-id check)
        (assert-readmission-marks file-id fragment-id job)))))

(t/deftest a-queued-check-waits-for-coverage-of-a-canonical-revision
  (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map :file-data-refs-scheduler)]
    (let [file-id     (:id (create-file))
          fragment-id (add-payload file-id "fragment")
          snapshot-id (add-payload file-id "snapshot")
          revision-id (uuid/next)
          index-key   {:file-id file-id :file-data-id revision-id}]
      (add-snapshot file-id snapshot-id)
      (th/db-insert! :file-change {:file-id file-id :id revision-id :kind 2})
      (th/db-insert! :file-data {:file-id file-id :id revision-id :type "revision" :backend "db"
                                 :data (blob/encode {:commits [{:redo-changes []}]})})
      (cover th/*system* file-id file-id [])
      (cover th/*system* file-id snapshot-id [])
      (th/db-exec-one! ["UPDATE file_data_refs SET media_complete = true WHERE file_id = ? AND file_data_id = ?"
                        file-id snapshot-id])
      (t/is (= #{file-id snapshot-id}
               (into #{} (map :file-data-id) (th/db-query :file-data-refs {:file-id file-id}))))
      (save-check file-id "fragments")
      (let [check (get-check file-id)
            job   (admit-check file-id)]
        (run-check job)
        (assert-check-preserved file-id fragment-id check)

        (t/is (= {:scheduled 1} (th/run-task! :file-data-refs-scheduler)))
        (let [index-job (get-new-job "index-file-data-refs" (str file-id "/" revision-id))
              outcome   (th/execute-job th/*system* index-job)]
          (t/is (= "completed" (:status outcome)))
          (t/is (= (assoc index-key :indexed true) (:result outcome)))
          (t/is (some? (th/db-get :file-data-refs index-key))))
        (assert-readmission-marks file-id fragment-id job)))))

(t/deftest a-queued-check-does-not-mark-with-pointer-maps-disabled
  (let [file-id     (:id (create-file))
        fragment-id (add-payload file-id "fragment")
        enabled     (conj cf/flags :feature-fdata-pointer-map)]
    (cover th/*system* file-id file-id [])
    (save-check file-id "fragments")
    (let [check (get-check file-id)
          job   (binding [cf/flags enabled]
                  (admit-check file-id))]
      (binding [cf/flags (disj enabled :feature-fdata-pointer-map)]
        (run-check job))
      (assert-check-preserved file-id fragment-id check)

      (binding [cf/flags enabled]
        (assert-readmission-marks file-id fragment-id job)))))

(t/deftest an-expired-snapshot-remains-a-root-until-the-purge-commits
  (th/with-audit-config (conj cf/flags :audit-log :feature-fdata-pointer-map)
    [audit/submit submit-audit]
    (let [file-id     (:id (create-file))
          fragment-id (add-payload file-id "fragment")
          snapshot-id (add-payload file-id "snapshot")]
      (add-snapshot file-id snapshot-id)
      (save-check file-id "fragments")
      (mark file-id)
      (t/is (some? (get-check file-id)) "unindexed snapshot retains pending work")
      (cover th/*system* file-id snapshot-id [fragment-id])
      (th/db-insert! :file-change {:file-id file-id :id (uuid/next) :kind 2
                                   :deleted-at (ct/in-past "1h") :revn 1})
      (mark file-id)
      (t/is (nil? (get-check file-id)) "an ephemeral revision is not a coverage gap")
      (t/is (not (marked? file-id fragment-id)))
      (th/run-task! :file-snapshots-gc)
      (t/is (= 1 (count (th/db-query :job {:name "purge-file-snapshot"}))))
      (th/run-task! :purge-file-snapshot {:file-id file-id :snapshot-id snapshot-id})
      (consumers/run-pass th/*system* file-change/consumer)
      (t/is (some? (get-check file-id)))
      (th/run-task! :file-gc-scheduler)
      (t/is (= 1 (count (th/db-query :job {:name "file-fragments-gc"}))))
      (mark file-id)
      (t/is (marked? file-id fragment-id))
      (th/run-task! :file-fragment-purge-scheduler)
      (t/is (= 1 (count (th/db-query :job {:name "purge-fragment"}))))
      (th/run-task! :purge-fragment {:file-id file-id :fragment-id fragment-id})
      (t/is (nil? (th/db-get :file-data {:file-id file-id :id fragment-id}
                             {::db/remove-deleted false}))))))

(t/deftest a-live-marking-batch-cannot-close-work-if-more-fragments-remain
  (let [file-id (:id (create-file))]
    (dotimes [_ 101] (add-payload file-id "fragment"))
    (save-check file-id "fragments")
    (mark file-id)
    (t/is (= 1 (count (th/db-query :file-data {:file-id file-id :type "fragment" :deleted-at nil}))))
    (t/is (some? (get-check file-id)))
    (mark file-id)
    (t/is (nil? (get-check file-id)))))

(t/deftest an-expired-attempt-cannot-mark-or-close-the-check
  (let [file-id (:id (create-file))
        id      (add-payload file-id "fragment")
        params  {:file-id file-id}]
    (save-check file-id "fragments")
    (let [job-id (jobs/submit th/*system* {::jobs/name :file-fragments-gc ::jobs/params params})]
      (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
      (th/expire-job-attempt job-id)
      (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
        ;; Bypass the runner's initial check to exercise the write fence.
        (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
          (t/is (= :interrupt (:type (ex-data failure))))))
      (jobs/reconcile-expired th/*system* (cf/get :tenant))
      (t/is (= "aborted" (:status (jobs/get-job th/*system* job-id)))))
    (t/is (some? (get-check file-id)))
    (t/is (not (marked? file-id id)))))

(t/deftest a-published-reference-wins-against-marking-after-it-held-the-file-lock
  (let [file-id (:id (create-file))
        id      (add-payload file-id "fragment")]
    (save-check file-id "fragments")
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" file-id])
                  (cover cfg file-id file-id [id])
                  (mark file-id)
                  (t/is (some? (get-check file-id)))
                  (t/is (not (marked? file-id id)))))
    (mark file-id)
    (t/is (nil? (get-check file-id)))
    (t/is (not (marked? file-id id)))))
