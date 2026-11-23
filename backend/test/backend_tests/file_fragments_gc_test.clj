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
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(def ^:private submit-audit audit/submit)

(defn- create-file
  []
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :features #{"fdata/objects-map"}})]
    (th/db-update! :file {:modified-at (ct/in-past "72h")} {:id (:id file)})
    file))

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

(defn- marked?
  [file-id fragment-id]
  (some? (:deleted-at (th/db-get :file-data {:file-id file-id :id fragment-id}
                                 {::db/remove-deleted false}))))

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
