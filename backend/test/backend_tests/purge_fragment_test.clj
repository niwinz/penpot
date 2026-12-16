;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns backend-tests.purge-fragment-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.loggers.audit :as audit]
   [app.storage :as sto]
   [app.storage.impl :as stimpl]
   [app.tasks.purge-storage :as purge-storage]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(def ^:private submit-audit audit/submit)

(defn- enable-pointer-map-and-audit
  [next]
  (th/with-audit-config (conj cf/flags :feature-fdata-pointer-map)
    [audit/submit submit-audit]
    (next)))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset th/clean-storage enable-pointer-map-and-audit)

(defn- create-file
  ([]
   (create-file (th/create-profile* 1 {:is-active true}) 1))
  ([profile n]
   (th/create-file* n {:profile-id (:id profile)
                       :project-id (:default-project-id profile)})))

(defn- insert-fragment
  [file-id attrs]
  (:id (th/db-insert! :file-data (merge {:id (uuid/next)
                                         :file-id file-id
                                         :type "fragment"
                                         :deleted-at (ct/minus (th/get-db-time) "1h")}
                                        attrs))))

(defn- get-data
  [file-id id]
  (th/db-get :file-data {:file-id file-id :id id} {::db/remove-deleted false}))

(defn- get-object-row
  [id]
  (th/db-get :storage-object {:id id} {::db/remove-deleted false}))

(defn- get-events
  []
  (mapv (fn [row]
          (-> row
              (select-keys [:type :source :profile-id :props :context])
              (update :props db/decode-transit-pgobject)
              (update :context db/decode-transit-pgobject)))
        (th/db-query :audit-log {:name "purge-fragment" :source "worker"})))

(defn- purge-fragment
  [file-id id]
  (th/run-task! :purge-fragment {:file-id file-id :fragment-id id}))

(defn- schedule-purge
  [file-id id]
  (th/run-task! :file-fragment-purge-scheduler)
  (th/db-get :job {:name "purge-fragment" :label (str file-id "/" id) :status "new"}))

(t/deftest a-marked-fragment-can-be-purged-after-project-trash-without-a-file-lock
  (let [{file-id :id project-id :project-id} (create-file)
        ref-id (:id (th/db-insert! :storage-object {:backend "fs"}))
        id     (insert-fragment file-id {:backend "storage" :storage-object-id ref-id})
        job    (schedule-purge file-id id)]
    (th/db-update! :project {:deleted-at (ct/in-future "1h")} {:id project-id})
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" file-id])
                  (t/is (= "completed"
                           (:status (th/execute-job th/*system* job))))))
    (t/is (nil? (get-data file-id id)))
    (let [touched-at (:touched-at (get-object-row ref-id))]
      (t/is (some? touched-at))
      (binding [ct/*clock* (ct/fixed-clock (ct/in-future "1h"))]
        (purge-fragment file-id id))
      (t/is (= touched-at (:touched-at (get-object-row ref-id)))))
    (t/is (= [{:type "action" :source "worker" :profile-id uuid/zero
               :props {:file-id file-id :fragment-id id}
               :context {:triggered-by "file-fragment-purge-scheduler"}}]
             (get-events)))))

(t/deftest a-future-mark-does-not-authorize-purge
  (let [file-id (:id (create-file))
        id      (insert-fragment file-id {:deleted-at (ct/plus (th/get-db-time) "1h")})]
    (purge-fragment file-id id)
    (t/is (some? (get-data file-id id)))
    (t/is (empty? (get-events)))))

(t/deftest a-mark-removed-after-admission-does-not-authorize-purge
  (let [file-id (:id (create-file))
        id      (insert-fragment file-id {})
        job     (schedule-purge file-id id)]
    (th/db-update! :file-data {:deleted-at nil} {:file-id file-id :id id})
    (t/is (= "completed" (:status (th/execute-job th/*system* job))))
    (t/is (some? (get-data file-id id)))
    (t/is (empty? (get-events)))))

(t/deftest purge-only-deletes-a-fragment-with-the-complete-key
  (let [profile (th/create-profile* 1)
        file-a  (:id (create-file profile 1))
        file-b  (:id (create-file profile 2))
        id      (insert-fragment file-a {})
        other   (insert-fragment file-a {:type "snapshot"})]
    (insert-fragment file-b {:id id})
    (purge-fragment file-a id)
    (purge-fragment file-a other)
    (t/is (nil? (get-data file-a id)))
    (t/is (some? (get-data file-b id)))
    (t/is (= "snapshot" (:type (get-data file-a other))))
    (t/is (= [{:type "action" :source "worker" :profile-id uuid/zero
               :props {:file-id file-a :fragment-id id}
               :context {}}]
             (get-events)))))

(t/deftest an-in-process-context-is-not-evidence-of-a-scheduled-purge
  (let [file-id (:id (create-file))
        id      (insert-fragment file-id {})
        job     (schedule-purge file-id id)
        context (jobs/make-context job)]
    (jobs/invoke (assoc th/*system*
                        ::jobs/name :purge-fragment
                        ::jobs/params {:file-id file-id :fragment-id id}
                        ::jobs/context context))
    (t/is (nil? (get-data file-id id)))
    (t/is (= {:status "new" :attempt-no 0}
             (select-keys (jobs/get-job th/*system* (:id job)) [:status :attempt-no])))
    (t/is (= [{}] (mapv :context (get-events))))))

(t/deftest an-already-queued-job-cannot-purge-with-pointer-maps-disabled
  (let [file-id (:id (create-file))
        ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
        id      (insert-fragment file-id {:backend "storage" :storage-object-id ref-id})
        job     (schedule-purge file-id id)]
    (with-redefs [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (t/is (= "completed" (:status (th/execute-job th/*system* job)))))
    (t/is (some? (get-data file-id id)))
    (t/is (nil? (:touched-at (get-object-row ref-id))))
    (t/is (empty? (get-events)))))

(t/deftest a-storage-touch-failure-rolls-back-the-fragment-purge
  (let [file-id (:id (create-file))
        ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
        id      (insert-fragment file-id {:backend "storage" :storage-object-id ref-id})
        before  (:deleted-at (get-data file-id id))
        touch   purge-storage/touch-released]
    (with-redefs [purge-storage/touch-released (fn [cfg ids]
                                                 (touch cfg ids)
                                                 (throw (ex-info "Storage touch failed" {})))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"Storage touch failed"
                              (purge-fragment file-id id))))
    (t/is (= before (:deleted-at (get-data file-id id))))
    (t/is (nil? (:touched-at (get-object-row ref-id))))
    (t/is (empty? (get-events)))))

(t/deftest an-audit-failure-rolls-back-the-fragment-purge-and-touch
  (let [file-id (:id (create-file))
        ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
        id      (insert-fragment file-id {:backend "storage" :storage-object-id ref-id})
        before  (:deleted-at (get-data file-id id))]
    (with-redefs [audit/submit (fn [cfg event]
                                 (submit-audit cfg event)
                                 (throw (ex-info "Audit unavailable" {})))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"Audit unavailable"
                              (purge-fragment file-id id))))
    (t/is (= before (:deleted-at (get-data file-id id))))
    (t/is (nil? (:touched-at (get-object-row ref-id))))
    (t/is (empty? (get-events)))
    (purge-fragment file-id id)
    (t/is (nil? (get-data file-id id)))
    (t/is (= 1 (count (get-events))))))

(t/deftest storage-remains-readable-until-the-last-reference-and-deleted-gc
  (let [file-id   (:id (create-file))
        storage   (::sto/storage th/*system*)
        content   "shared file data"
        first-id  (uuid/next)
        object    (sto/put-object! storage {::sto/content (sto/content content)
                                            :content-type "application/octet-stream"
                                            :bucket "file-data"
                                            :file-id file-id
                                            :id first-id})
        ref-id    (:id object)
        attrs     {:backend "storage" :storage-object-id ref-id}
        _         (insert-fragment file-id (assoc attrs :id first-id))
        second-id (insert-fragment file-id attrs)]
    (purge-fragment file-id first-id)
    (binding [ct/*clock* (ct/fixed-clock (ct/in-future "1s"))]
      (th/run-task! :storage-gc-touched {:skip-delay true}))
    (let [row (get-object-row ref-id)]
      (t/is (some? row))
      (t/is (nil? (:touched-at row)))
      (t/is (nil? (:deleted-at row))))
    (let [readable (sto/get-object storage ref-id)]
      (t/is (some? readable))
      (when readable
        (t/is (= content (String. ^bytes (sto/get-object-bytes storage readable))))))
    (purge-fragment file-id second-id)
    (t/is (some? (:touched-at (get-object-row ref-id))))
    (binding [ct/*clock* (ct/fixed-clock (ct/in-future "1s"))]
      (th/run-task! :storage-gc-touched {:skip-delay true}))
    (t/is (some? (:deleted-at (get-object-row ref-id))))
    (t/is (= content (String. ^bytes (sto/get-object-bytes storage object))))
    (binding [ct/*clock* (ct/fixed-clock (ct/in-future "1h"))]
      (th/run-task! :storage-gc-deleted))
    (t/is (nil? (get-object-row ref-id)))
    (let [error (try
                  (sto/get-object-bytes storage object)
                  nil
                  (catch clojure.lang.ExceptionInfo cause
                    (ex-data cause)))]
      (t/is (= ::stimpl/object-bytes-not-found (:code error))))))

(defn- wait-for-competing-purge
  [cfg]
  (let [holder-pid (:pid (db/exec-one! cfg ["SELECT pg_backend_pid() AS pid"]))]
    (th/wait-for #(:blocked (th/db-exec-one!
                             ["SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                                               WHERE ? = ANY(pg_blocking_pids(pid))) AS blocked"
                              holder-pid]))
                 2000)))

(defn- run-competing-purges
  [winner contender]
  (let [touch   purge-storage/touch-released
        racing  (atom nil)
        touched (atom [])]
    (with-redefs [purge-storage/touch-released
                  (fn [cfg ids]
                    (when (seq ids)
                      (swap! touched into ids)
                      (when-not @racing
                        (reset! racing (future (contender)))
                        (t/is (wait-for-competing-purge cfg)
                              "the other purge must wait for the uncommitted deletion")))
                    (touch cfg ids))]
      (try
        (winner)
        (finally
          (if-let [task @racing]
            (when (= ::timeout (deref task 10000 ::timeout))
              (future-cancel task)
              (t/is false "the other purge must finish"))
            (t/is false "the winner must reach the storage touch")))))
    @touched))

(t/deftest fragment-purge-wins-while-file-purge-waits-for-the-fragment-row
  (let [file-id (:id (create-file))
        ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
        id      (insert-fragment file-id {:backend "storage" :storage-object-id ref-id})]
    (th/db-update! :file {:deleted-at (ct/minus (th/get-db-time) "1h")} {:id file-id})
    (t/is (= [ref-id] (run-competing-purges
                       #(purge-fragment file-id id)
                       #(t/is (= {:deleted true} (:result (th/run-file-purge file-id)))))))
    (t/is (nil? (get-data file-id id)))
    (t/is (nil? (th/db-get :file {:id file-id} {::db/remove-deleted false})))
    (t/is (some? (:touched-at (get-object-row ref-id))))
    (t/is (= 1 (count (get-events))))))

(t/deftest file-purge-wins-while-fragment-purge-waits-for-the-fragment-row
  (let [file-id (:id (create-file))
        ref-id  (:id (th/db-insert! :storage-object {:backend "fs"}))
        id      (insert-fragment file-id {:backend "storage" :storage-object-id ref-id})]
    (th/db-update! :file {:deleted-at (ct/minus (th/get-db-time) "1h")} {:id file-id})
    (t/is (= [ref-id] (run-competing-purges
                       #(t/is (= {:deleted true} (:result (th/run-file-purge file-id))))
                       #(purge-fragment file-id id))))
    (t/is (nil? (get-data file-id id)))
    (t/is (nil? (th/db-get :file {:id file-id} {::db/remove-deleted false})))
    (t/is (some? (:touched-at (get-object-row ref-id))))
    (t/is (empty? (get-events)))))
