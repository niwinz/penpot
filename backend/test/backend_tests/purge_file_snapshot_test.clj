;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns backend-tests.purge-file-snapshot-test
  (:require
   [app.binfile.common :as bfc]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-changes :as fchanges]
   [app.features.file-snapshots :as fsnap]
   [app.loggers.audit :as audit]
   [app.storage :as sto]
   [app.tasks.purge-storage :as purge-storage]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [backend-tests.job-attempt-fixture :as attempt]
   [clojure.test :as t])
  (:import
   java.sql.SQLTransientException))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset th/clean-storage)

(def ^:private submit-audit audit/submit)

(defn- create-file
  ([]
   (create-file (th/create-profile* 1 {:is-active true}) 1))
  ([profile n]
   (th/create-file* n {:profile-id (:id profile)
                       :project-id (:default-project-id profile)})))

(defn- insert-snapshot
  [file-id attrs]
  (:id (th/insert-history (merge {:file-id file-id
                                  :kind fchanges/snapshot-kind
                                  :revn 1
                                  :deleted-at (ct/in-past "1h")}
                                 attrs)
                          {:type "snapshot" :deleted-at nil})))

(defn- set-payload
  [file-id id attrs]
  (th/db-update! :file-data attrs {:file-id file-id :id id}))

(defn- insert-coverage
  [file-id id]
  (th/db-exec-one! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                      VALUES (?, ?, '{}', '{}')" file-id id]))

(defn- get-coverage
  [file-id id]
  (th/db-exec-one! ["SELECT file_data_id FROM file_data_refs WHERE file_id = ? AND file_data_id = ?"
                    file-id id]))

(defn- get-change
  [file-id id]
  (th/db-get :file-change {:file-id file-id :id id} {::db/remove-deleted false}))

(defn- get-data
  [file-id id]
  (th/db-get :file-data {:file-id file-id :id id} {::db/remove-deleted false}))

(defn- get-events
  []
  (mapv (fn [row]
          (-> row
              (select-keys [:type :source :profile-id :props :context])
              (update :props db/decode-transit-pgobject)
              (update :context db/decode-transit-pgobject)))
        (th/db-query :audit-log {:name "purge-file-snapshot" :source "worker"})))

(defn- get-touched-at
  [id]
  (:touched-at (th/db-get :storage-object {:id id})))

(defn- purge-snapshot
  [file-id id]
  (th/run-task! :purge-file-snapshot {:file-id file-id :snapshot-id id}))

(t/deftest purge-reports-foreign-media-owners-from-complete-coverage
  (th/with-audit-config #{:file-media-gc} [audit/submit submit-audit]
    (let [profile   (th/create-profile* 1 {:is-active true})
          file-id   (:id (create-file profile 1))
          owner-id  (:id (create-file profile 2))
          object-id (uuid/next)
          id        (insert-snapshot file-id {})]
      (th/db-insert! :storage-object {:id object-id :size 1 :backend "test"})
      (let [image (th/create-file-media-object* {:file-id owner-id :media-id object-id})]
        (set-payload file-id id {:backend "db" :data (blob/encode {:pages-index {} :media {(:id image) {}}})}))
      (t/is (:indexed (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id id})))
      (purge-snapshot file-id id)
      (t/is (= [{:file-id file-id :snapshot-id id :media-file-ids [owner-id]}]
               (mapv :props (get-events))))
      (t/is (nil? (get-coverage file-id id))))))

(t/deftest manually-deleted-snapshot-keeps-its-payload-until-the-purge
  (let [profile (th/create-profile* 1 {:is-active true})
        file-id (:id (create-file profile 1))
        _       (th/db-update! :file {:revn 1} {:id file-id})
        id      (:id (db/tx-run! th/*system*
                                 (fn [cfg]
                                   (fsnap/create cfg (bfc/get-file cfg file-id :lock-for-update? true)
                                                 {:profile-id (:id profile) :created-by "user"}))))
        past    (ct/truncate (ct/in-past "1h") :millisecond)]
    (db/tx-run! th/*system* fsnap/delete {:file-id file-id :id id :deleted-at past})
    (t/is (= past (:deleted-at (get-change file-id id))))
    (t/is (some? (get-data file-id id)))
    (t/is (nil? (:deleted-at (get-data file-id id))))
    (purge-snapshot file-id id)
    (t/is (nil? (get-change file-id id)))
    (t/is (nil? (get-data file-id id)))))

(t/deftest queued-purge-removes-one-snapshot-and-touches-storage-without-reading-content
  (th/with-audit-config cf/flags
    [audit/submit submit-audit]
    (let [profile (th/create-profile* 1)
          file-id (:id (create-file profile 1))
          other   (:id (create-file profile 2))
          before  (:modified-at (th/db-get :file {:id file-id}))
          id      (insert-snapshot file-id {})
          sibling (insert-snapshot file-id {:revn 2})
          storage (::sto/storage th/*system*)
          object  (sto/put-object! storage {::sto/content (sto/content "Not a snapshot payload")
                                            :content-type "application/octet-stream"
                                            :bucket "file-data"
                                            :file-id file-id
                                            :id id})
          ref-id  (:id object)]
      (insert-snapshot other {:id id :deleted-at nil})
      (set-payload file-id id {:backend "storage" :storage-object-id ref-id})
      (insert-coverage file-id id)
      (insert-coverage other id)
      (t/is (nil? (get-touched-at ref-id)))
      (th/run-task! :file-snapshots-gc)
      (let [job (th/db-get :job {:name "purge-file-snapshot" :label (str file-id "/" id)})]
        (t/is (= "completed" (:status (th/execute-job th/*system* job)))))
      (t/is (nil? (get-change file-id id)))
      (t/is (nil? (get-data file-id id)))
      (t/is (nil? (get-coverage file-id id)))
      (t/is (some? (get-change file-id sibling)))
      (t/is (some? (get-data file-id sibling)))
      (t/is (some? (get-change other id)))
      (t/is (some? (get-data other id)))
      (t/is (some? (get-coverage other id)))
      (t/is (= before (:modified-at (th/db-get :file {:id file-id}))))
      (t/is (empty? (th/db-query :file-gc-pending {:file-id file-id})))
      (let [touched-at (get-touched-at ref-id)]
        (t/is (some? touched-at))
        (purge-snapshot file-id id)
        (t/is (= touched-at (get-touched-at ref-id))))
      (t/is (= "Not a snapshot payload" (String. ^bytes (sto/get-object-bytes storage object))))
      (t/is (= [{:type "action" :source "worker" :profile-id uuid/zero
                 :props {:file-id file-id :snapshot-id id}
                 :context {:triggered-by "file-snapshots-gc"}}]
               (get-events))))))

(t/deftest purge-may-delete-paired-snapshots-with-inline-or-no-bytes
  (th/with-audit-config cf/flags
    [audit/submit submit-audit]
    (let [file-id (:id (create-file))
          legacy  (insert-snapshot file-id {:data (blob/encode {:legacy true})})
          absent  (insert-snapshot file-id {:revn 2})]
      (set-payload file-id legacy {:backend "legacy-db"})
      (purge-snapshot file-id legacy)
      (purge-snapshot file-id absent)
      (t/is (nil? (get-change file-id legacy)))
      (t/is (nil? (get-change file-id absent)))
      (t/is (nil? (get-data file-id legacy)))
      (t/is (nil? (get-data file-id absent)))
      (let [events (get-events)]
        (t/is (= 2 (count events)))
        (t/is (every? (comp empty? :context) events))
        (t/is (= #{legacy absent} (into #{} (map (comp :snapshot-id :props)) events)))))))

(t/deftest a-deadline-changed-after-admission-preserves-the-snapshot
  (th/with-audit-config cf/flags
    [audit/submit submit-audit]
    (let [file-id (:id (create-file))
          id      (insert-snapshot file-id {})
          later   (ct/truncate (ct/in-future "1h") :millisecond)]
      (set-payload file-id id {:deleted-at (ct/in-past "1h")})
      (th/run-task! :file-snapshots-gc)
      (th/db-update! :file-change {:deleted-at later} {:file-id file-id :id id})
      (let [job (th/db-get :job {:name "purge-file-snapshot"})]
        (t/is (= "completed" (:status (th/execute-job th/*system* job)))))
      (t/is (= later (:deleted-at (get-change file-id id))))
      (t/is (some? (get-data file-id id)))
      (t/is (empty? (get-events))))))

(t/deftest purge-leaves-a-different-payload-type-at-the-same-key-alone
  (let [file-id (:id (create-file))
        id      (insert-snapshot file-id {})]
    (set-payload file-id id {:type "fragment"})
    (insert-coverage file-id id)
    (purge-snapshot file-id id)
    (t/is (nil? (get-change file-id id)))
    (t/is (= "fragment" (:type (get-data file-id id))))
    (t/is (some? (get-coverage file-id id)))))

(t/deftest a-deleted-sole-owner-protects-the-snapshot
  (let [profile (th/create-profile* 1 {:is-active true})
        file-id (:id (create-file profile 1))
        id      (insert-snapshot file-id {})]
    (th/db-update! :profile {:deleted-at (ct/in-future "1h")} {:id (:id profile)})
    (purge-snapshot file-id id)
    (t/is (some? (get-change file-id id)))
    (t/is (some? (get-data file-id id)))))

(t/deftest a-trashed-project-protects-the-snapshot
  (let [{file-id :id project-id :project-id} (create-file)
        id (insert-snapshot file-id {})]
    (th/db-update! :project {:deleted-at (ct/in-future "1h")} {:id project-id})
    (purge-snapshot file-id id)
    (t/is (some? (get-change file-id id)))
    (t/is (some? (get-data file-id id)))))

(t/deftest file-row-contention-retries-instead-of-deleting-the-snapshot
  (let [file-id (:id (create-file))
        id      (insert-snapshot file-id {})]
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" file-id])
                  (t/is (thrown? SQLTransientException (purge-snapshot file-id id)))))
    (t/is (some? (get-change file-id id)))
    (t/is (some? (get-data file-id id)))
    (purge-snapshot file-id id)
    (t/is (nil? (get-change file-id id)))))

(t/deftest audit-failure-rolls-back-the-snapshot-payload-coverage-and-touch
  (th/with-audit-config cf/flags
    [audit/submit (fn [cfg event]
                    (submit-audit cfg event)
                    (when (= "purge-file-snapshot" (:name event))
                      (throw (ex-info "Audit unavailable" {}))))]
    (let [file-id (:id (create-file))
          id      (insert-snapshot file-id {})
          ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))]
      (set-payload file-id id {:backend "storage" :storage-object-id ref-id})
      (insert-coverage file-id id)
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"Audit unavailable"
                              (purge-snapshot file-id id)))
      (t/is (some? (get-change file-id id)))
      (t/is (some? (get-data file-id id)))
      (t/is (some? (get-coverage file-id id)))
      (t/is (nil? (get-touched-at ref-id)))
      (t/is (empty? (get-events))))))

(t/deftest touch-failure-rolls-back-the-snapshot-and-its-payload
  (let [file-id (:id (create-file))
        id      (insert-snapshot file-id {})
        ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
        touch   purge-storage/touch-released]
    (set-payload file-id id {:backend "storage" :storage-object-id ref-id})
    (with-redefs [purge-storage/touch-released (fn [cfg ids]
                                                 (touch cfg ids)
                                                 (throw (ex-info "Storage touch failed" {})))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"Storage touch failed"
                              (purge-snapshot file-id id))))
    (t/is (some? (get-change file-id id)))
    (t/is (some? (get-data file-id id)))
    (t/is (nil? (get-touched-at ref-id)))))

(t/deftest a-revoked-attempt-rolls-back-snapshot-purge
  (th/with-audit-config cf/flags [audit/submit submit-audit]
    (let [file-id (:id (create-file))
          id      (insert-snapshot file-id {})
          ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
          params  {:file-id file-id :snapshot-id id}
          touch   purge-storage/touch-released]
      (set-payload file-id id {:backend "storage" :storage-object-id ref-id})
      (insert-coverage file-id id)
      (let [job-id (attempt/submit-and-claim :purge-file-snapshot :default params)
            cause  (attempt/run-with-revocation
                    job-id
                    (fn [pause]
                      (with-redefs [purge-storage/touch-released
                                    (fn [cfg ids]
                                      (touch cfg ids)
                                      (pause))]
                        (th/run-claimed-handler th/*system* job-id params))))]
        (t/is (= {:type :interrupt :code :job-interrupted}
                 (select-keys (ex-data cause) [:type :code])))
        (t/is (some? (get-change file-id id)))
        (t/is (= ref-id (:storage-object-id (get-data file-id id))))
        (t/is (some? (get-coverage file-id id)))
        (t/is (nil? (get-touched-at ref-id)))
        (t/is (empty? (get-events)))))))

(t/deftest snapshot-purge-wins-the-lock-before-file-purge
  (th/with-audit-config cf/flags
    [audit/submit submit-audit]
    (let [file-id (:id (create-file))
          id      (insert-snapshot file-id {})
          ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
          touch   purge-storage/touch-released
          raced   (atom false)]
      (set-payload file-id id {:backend "storage" :storage-object-id ref-id})
      (with-redefs [purge-storage/touch-released
                    (fn [cfg ids]
                      (when (compare-and-set! raced false true)
                        (t/is (= "retry" (:status (th/run-file-purge file-id)))))
                      (touch cfg ids))]
        (purge-snapshot file-id id))
      (t/is @raced)
      (t/is (nil? (get-data file-id id)))
      (let [touched-at (get-touched-at ref-id)]
        (t/is (some? touched-at))
        (th/db-update! :file {:deleted-at (ct/in-past "1h")} {:id file-id})
        (t/is (= {:deleted true} (:result (th/run-file-purge file-id))))
        (t/is (= touched-at (get-touched-at ref-id))))
      (t/is (= 1 (count (get-events)))))))

(t/deftest file-purge-wins-and-the-snapshot-job-does-not-touch-or-audit
  (th/with-audit-config cf/flags
    [audit/submit submit-audit]
    (let [file-id (:id (create-file))
          id      (insert-snapshot file-id {})
          ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
          touch   purge-storage/touch-released
          raced   (atom false)]
      (set-payload file-id id {:backend "storage" :storage-object-id ref-id})
      (th/db-update! :file {:deleted-at (ct/in-past "1h")} {:id file-id})
      (with-redefs [purge-storage/touch-released
                    (fn [cfg ids]
                      (when (compare-and-set! raced false true)
                        (purge-snapshot file-id id))
                      (touch cfg ids))]
        (t/is (= {:deleted true} (:result (th/run-file-purge file-id)))))
      (t/is @raced)
      (t/is (nil? (get-data file-id id)))
      (let [touched-at (get-touched-at ref-id)]
        (t/is (some? touched-at))
        (binding [ct/*clock* (ct/fixed-clock (ct/in-future "1h"))]
          (purge-snapshot file-id id))
        (t/is (= touched-at (get-touched-at ref-id))))
      (t/is (empty? (get-events))))))

(defn- check-purge-rechecks-dependency
  [add-dependency]
  (let [file-id   (:id (create-file))
        referenced (insert-snapshot file-id {})
        other     (insert-snapshot file-id {:revn 2})]
    (t/is (= {:scheduled 2} (th/run-task! :file-snapshots-gc)))
    (add-dependency file-id referenced)
    (let [job (fn [id] (th/db-get :job {:name "purge-file-snapshot" :label (str file-id "/" id)}))]
      (t/is (= "completed" (:status (th/execute-job th/*system* (job referenced)))))
      (t/is (= "completed" (:status (th/execute-job th/*system* (job other))))))
    (t/is (some? (get-change file-id referenced)))
    (t/is (some? (get-data file-id referenced)))
    (t/is (nil? (get-change file-id other)))
    (t/is (nil? (get-data file-id other)))))

(t/deftest a-branch-origin-added-after-admission-keeps-its-snapshot
  (check-purge-rechecks-dependency
   (fn [file-id snapshot-id]
     (th/db-insert! :file-branch {:file-id file-id :id (uuid/next)
                                  :name "Draft" :revn 1 :vern 0
                                  :branch-point-id snapshot-id :deleted-at (ct/in-past "1h")}))))

(t/deftest a-base-revision-added-after-admission-keeps-its-snapshot
  (check-purge-rechecks-dependency
   (fn [file-id snapshot-id]
     (th/insert-history {:file-id file-id :kind fchanges/revision-kind :revn 2
                         :base-source-change-id snapshot-id :deleted-at (ct/in-past "1h")}
                        {:type "revision" :metadata (db/json {:vern 1})}))))
