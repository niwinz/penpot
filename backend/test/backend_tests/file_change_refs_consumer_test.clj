;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-change-refs-consumer-test
  (:require
   [app.common.features :as cfeat]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-gc-pending :as pending]
   [app.loggers.audit :as audit]
   [app.loggers.audit.consumers :as consumers]
   [app.loggers.audit.consumers.file-change :as consumer]
   [app.rpc :as-alias rpc]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(def ^:private submit-audit audit/submit)

(defn- create-file
  ([] (create-file 1))
  ([i]
   (let [profile (th/create-profile* i)]
     (th/create-file* i {:profile-id (:id profile)
                         :project-id (:default-project-id profile)
                         :features #{"fdata/objects-map"}}))))

(defn- insert-fragment
  [file-id deleted-at]
  (th/db-insert! :file-data {:file-id file-id :id (uuid/next)
                             :type "fragment" :deleted-at deleted-at}))

(defn- insert-event
  [name source props context]
  (th/db-exec-one!
   ["INSERT INTO audit_log (id, name, type, source, profile_id, ip_addr, props, context, created_at)
     VALUES (?, ?, 'action', ?, ?, '127.0.0.1', ?, ?, now())"
    (uuid/next) name source uuid/zero (db/tjson props) (db/tjson context)]))

(defn- save-event
  [file-id outcome]
  (insert-event "update-file" "backend" {:id file-id :outcome outcome} {:initiator "app"}))

(defn- consume
  []
  (consumers/run-pass th/*system* consumer/consumer))

(defn- get-check
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "fragments"}))

(defn- get-cursor
  []
  (th/db-get :audit-log-consumer-cursor {:consumer 5}))

(defn- insert-thumbnail
  [file-id revn deleted-at]
  (th/db-insert! :file-thumbnail {:file-id file-id :revn revn :deleted-at deleted-at}))

(defn- get-thumbnail-check
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"}))

(t/deftest effective-saves-register-object-thumbnail-checks
  (let [file        (create-file)
        file-id     (:id file)
        modified-at (:modified-at (th/db-get :file {:id file-id}))
        storage-id  (uuid/next)]
    (th/db-insert! :storage-object {:id storage-id :size 1 :backend "test"})
    (th/db-insert! :file-tagged-object-thumbnail {:file-id file-id :object-id "unknown"
                                                  :tag "frame" :media-id storage-id})
    (save-event file-id "saved")
    (save-event file-id "partial")
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map :file-media-gc)]
      (consume))
    (let [check (th/db-get :file-gc-pending {:file-id file-id :gc "object-thumbnail"})]
      (t/is (= (ct/plus modified-at (cf/get-file-clean-delay)) (:next-attempt-at check)))
      (t/is (= 1 (count (th/db-query :file-gc-pending {:file-id file-id :gc "object-thumbnail"})))))
    (t/is (empty? (th/db-query :job {:name "file-object-thumbnail-gc"})))))

(t/deftest effective-saves-register-only-obsolete-thumbnail-candidates
  (let [file-id (:id (create-file))]
    (th/db-update! :file {:revn 43} {:id file-id})
    (insert-thumbnail file-id 42 nil)
    (insert-thumbnail file-id 44 (ct/now))
    (save-event file-id "saved")
    (consume)
    (t/is (nil? (get-thumbnail-check file-id)))
    (insert-thumbnail file-id 43 nil)
    (save-event file-id "saved")
    (save-event file-id "partial")
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (consume))
    (let [check (get-thumbnail-check file-id)]
      (t/is (some? check))
      (save-event file-id "saved")
      (consume)
      (t/is (= check (get-thumbnail-check file-id))))
    (t/is (empty? (th/db-query :job {:name "file-thumbnail-gc"})))))

(t/deftest thumbnail-checks-ignore-untrusted-and-non-save-events
  (let [file-id (:id (create-file))]
    (th/db-update! :file {:revn 43} {:id file-id})
    (insert-thumbnail file-id 42 nil)
    (insert-thumbnail file-id 43 nil)
    (save-event file-id "rejected")
    (insert-event "update-file" "backend" {:id file-id :outcome "saved"} {:initiator "management"})
    (insert-event "get-file" "backend" {:id file-id} {:initiator "app" :fragment-gc-needed true})
    (insert-event "purge-file-snapshot" "worker" {:file-id file-id} {})
    (consume)
    (t/is (nil? (get-thumbnail-check file-id)))))

(t/deftest thumbnail-registration-failure-rolls-back-the-cursor
  (let [file-id  (:id (create-file))
        register pending/register-file-thumbnail]
    (th/db-update! :file {:revn 43} {:id file-id})
    (insert-thumbnail file-id 42 nil)
    (insert-thumbnail file-id 43 nil)
    (consumers/ensure-cursor th/*system* 5)
    (save-event file-id "saved")
    (let [cursor (get-cursor)]
      (with-redefs [pending/register-file-thumbnail (fn [cfg id]
                                                      (register cfg id)
                                                      (throw (ex-info "Abort registration" {})))]
        (t/is (thrown-with-msg? Exception #"Abort registration" (consume))))
      (t/is (= cursor (get-cursor)))
      (t/is (nil? (get-thumbnail-check file-id)))
      (consume)
      (t/is (some? (get-thumbnail-check file-id))))))

(t/deftest successive-saves-register-thumbnail-checks-through-audit
  (th/with-audit-config #{} [audit/submit submit-audit]
    (let [profile (th/create-profile* 1)
          file    (th/create-file* 1 {:profile-id (:id profile)
                                      :project-id (:default-project-id profile)})
          file-id (:id file)
          page-id (first (get-in file [:data :pages]))
          common  {::rpc/profile-id (:id profile)
                   :id file-id
                   :session-id (uuid/next)
                   :vern 0
                   :features cfeat/supported-features}]
      (insert-thumbnail file-id 0 nil)
      (insert-thumbnail file-id 1 nil)
      (insert-thumbnail file-id 2 nil)
      (t/is (th/success? (th/command! (assoc common ::th/type :update-file-v2
                                             :revn 0
                                             :commits [(th/editor-commit [(th/add-rect-change page-id (uuid/next))])]))))
      (consume)
      (t/is (some? (get-thumbnail-check file-id)))
      (th/db-delete! :file-gc-pending {:file-id file-id :gc "file-thumbnail"})
      (t/is (th/success? (th/command! (assoc common ::th/type :update-file-v2
                                             :revn 1
                                             :commits [(th/editor-commit [(th/add-rect-change page-id (uuid/next))] 1)]))))
      (consume)
      (t/is (some? (get-thumbnail-check file-id)))
      (th/run-task! :file-gc-scheduler)
      (let [job (first (th/db-query :job {:name "file-thumbnail-gc" :status "new"}))]
        (t/is (= "completed" (:status (th/execute-job th/*system* job)))))
      (t/is (some? (:deleted-at (th/db-get :file-thumbnail {:file-id file-id :revn 0}
                                           {::db/remove-deleted false}))))
      (t/is (nil? (:deleted-at (th/db-get :file-thumbnail {:file-id file-id :revn 2}))))
      (t/is (= {:processed 2} (th/run-task! :file-assets-gc)))
      (t/is (nil? (th/db-get :file-thumbnail {:file-id file-id :revn 0}
                             {::db/remove-deleted false})))
      (t/is (some? (th/db-get :file-thumbnail {:file-id file-id :revn 2}))))))

(t/deftest saved-changes-register-once-even-with-pointer-maps-off
  (let [file-id     (:id (create-file))
        modified-at (:modified-at (th/db-get :file {:id file-id}))]
    (insert-fragment file-id nil)
    (save-event file-id "saved")
    (save-event file-id "partial")
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (consume))
    (t/is (= (ct/plus modified-at (cf/get-file-clean-delay)) (:next-attempt-at (get-check file-id))))
    (t/is (= 1 (count (th/db-query :file-gc-pending {:file-id file-id}))))
    (t/is (empty? (th/db-exec! ["SELECT id FROM job"])))))

(t/deftest a-committed-save-registers-work-through-the-real-audit-consumer
  (th/with-audit-config #{:feature-fdata-pointer-map} [audit/submit submit-audit]
    (let [profile (th/create-profile* 1)
          file    (th/create-file* 1 {:profile-id (:id profile)
                                      :project-id (:default-project-id profile)})
          file-id (:id file)
          page-id (first (get-in file [:data :pages]))
          saved   (th/command! {::th/type :update-file-v2
                                ::rpc/profile-id (:id profile)
                                :id file-id
                                :session-id (uuid/next)
                                :vern 0
                                :revn 0
                                :features cfeat/supported-features
                                :commits [(th/editor-commit [(th/add-rect-change page-id (uuid/next))])]})]
      (t/is (th/success? saved))
      (t/is (nil? (get-check file-id)) "the writer does not register work directly")
      (consume)
      (t/is (some? (get-check file-id)))
      (t/is (empty? (th/db-exec! ["SELECT id FROM job"]))))))

(t/deftest no-unmarked-fragments-does-not-change-a-pending-row
  (let [file-id (:id (create-file))]
    (save-event file-id "saved")
    (consume)
    (t/is (nil? (get-check file-id)))
    (let [cursor   (get-cursor)
          deadline (ct/truncate (ct/in-past "12h") :millisecond)]
      (insert-fragment file-id (ct/now))
      (th/db-insert! :file-gc-pending {:file-id file-id :gc "fragments" :next-attempt-at deadline})
      (save-event file-id "partial")
      (consume)
      (t/is (not= cursor (get-cursor)))
      (t/is (= deadline (:next-attempt-at (get-check file-id)))))))

(t/deftest committed-purge-and-persisted-migration-each-register-work
  (let [file-id (:id (create-file))]
    (insert-fragment file-id nil)
    (insert-event "purge-file-snapshot" "worker"
                  {:file-id file-id :snapshot-id (uuid/next)}
                  {:triggered-by "file-snapshots-gc"})
    (consume)
    (t/is (some? (get-check file-id)))
    (th/db-delete! :file-gc-pending {:file-id file-id})
    (insert-event "get-file" "backend" {:id file-id}
                  {:initiator "app" :fragment-gc-needed true})
    (consume)
    (t/is (some? (get-check file-id)))
    (t/is (empty? (th/db-exec! ["SELECT id FROM job"])))))

(t/deftest unrelated-and-untrusted-events-do-not-register
  (let [file-id (:id (create-file))]
    (insert-fragment file-id nil)
    (save-event file-id "rejected")
    (insert-event "create-file-snapshot" "backend" {:file-id file-id} {:initiator "app"})
    (insert-event "delete-file-snapshot" "backend" {:file-id file-id} {:initiator "app"})
    (insert-event "purge-fragment" "worker" {:file-id file-id} {})
    (insert-event "purge-file-snapshot" "browser" {:file-id file-id} {})
    (insert-event "purge-file-snapshot" "backend" {:file-id file-id} {:initiator "management"})
    (insert-event "update-file" "backend" {:id file-id :outcome "saved"} {:initiator "management"})
    (insert-event "get-file" "backend" {:id file-id} {:initiator "management" :fragment-gc-needed true})
    (consume)
    (t/is (some? (get-cursor)))
    (t/is (nil? (get-check file-id)))))

(t/deftest a-busy-file-does-not-consume-the-signal
  (let [file-id (:id (create-file))]
    (insert-fragment file-id nil)
    (consumers/ensure-cursor th/*system* 5)
    (save-event file-id "saved")
    (let [cursor (get-cursor)]
      (db/tx-run! th/*system*
                  (fn [cfg]
                    (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" file-id])
                    (t/is (= "55P03" (try
                                       (consume)
                                       (catch java.sql.SQLException cause
                                         (.getSQLState cause)))))
                    (t/is (= cursor (get-cursor)))
                    (t/is (nil? (get-check file-id)))))
      (consume)
      (t/is (not= cursor (get-cursor)))
      (t/is (some? (get-check file-id))))))

(t/deftest a-rolled-back-upsert-leaves-the-cursor-and-pending-row-unchanged
  (let [file-id  (:id (create-file))
        register pending/register-fragments]
    (insert-fragment file-id nil)
    (consumers/ensure-cursor th/*system* 5)
    (save-event file-id "partial")
    (let [cursor (get-cursor)]
      (with-redefs [pending/register-fragments (fn [cfg id]
                                                 (register cfg id)
                                                 (throw (ex-info "Abort the cursor transaction" {})))]
        (t/is (thrown-with-msg? Exception #"Abort the cursor transaction" (consume))))
      (t/is (= cursor (get-cursor)))
      (t/is (nil? (get-check file-id)))
      (consume)
      (t/is (some? (get-check file-id)))
      (t/is (not= cursor (get-cursor))))))

(defn- insert-media
  [file-id]
  (let [object-id (uuid/next)]
    (th/db-insert! :storage-object {:id object-id :size 1 :backend "test"})
    (th/create-file-media-object* {:file-id file-id :media-id object-id :mtype "image/png"})))

(t/deftest saved-changes-register-media-without-fragments
  (let [file-id (:id (create-file))]
    (insert-media file-id)
    (save-event file-id "partial")
    (binding [cf/flags (-> cf/flags (disj :feature-fdata-pointer-map) (conj :file-media-gc))]
      (consume))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "media"})))
    (t/is (nil? (get-check file-id)))
    (t/is (empty? (th/db-exec! ["SELECT id FROM job"])))))

(t/deftest only-worker-snapshot-purges-register-the-media-owners-they-report
  (let [file-id   (:id (create-file))
        owner-id  (:id (create-file 2))
        untrusted (:id (create-file 3))]
    (insert-media owner-id)
    (insert-media untrusted)
    (insert-event "purge-file-snapshot" "backend" {:file-id file-id :media-file-ids [untrusted]} {})
    (insert-event "purge-file-snapshot" "worker" {:file-id file-id :media-file-ids [owner-id]} {})
    (binding [cf/flags (conj cf/flags :file-media-gc)]
      (consume))
    (t/is (some? (th/db-get :file-gc-pending {:file-id owner-id :gc "media"})))
    (t/is (nil? (th/db-get :file-gc-pending {:file-id untrusted :gc "media"})))
    (t/is (nil? (get-check owner-id)))))
