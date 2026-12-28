;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-data-component-usage-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-data-component-usage :as usage]
   [app.features.file-data-refs :as refs]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n]
  (let [profile (th/create-profile* n)
        file-id (:id (th/create-file* n {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))]
    (th/delete-initial-file-base file-id)
    file-id))

(defn- get-usage
  [file-id id type]
  (first (usage/get-sources th/*system* [{:file-id file-id :id id :type type}])))

(defn- get-legacy
  [file-id id]
  (th/db-get :file-data-refs {:file-id file-id :file-data-id id}))

(defn- index
  [file-id id]
  (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id id}))

(defn- put-main
  [file-id data & {:as options}]
  (fdata/upsert! th/*system*
                 (merge {:file-id file-id :id file-id :type "main" :backend "db"
                         :storage-object-id nil :data (blob/encode data)}
                        options)
                 ::fdata/fragment-ids []))

(defn- insert-fragment
  [file-id id data & {:as options}]
  (th/db-insert! :file-data
                 (merge {:file-id file-id :id id :type "fragment" :backend "db"
                         :data (blob/encode data)}
                        options)))

(defn- create-snapshot
  [file-id data & {:as history}]
  (:id (th/insert-history (merge {:file-id file-id :kind 1 :revn 1} history)
                          {:type "snapshot" :data (blob/encode data)})))

(t/deftest the-scheduler-admits-usage-for-legacy-covered-main-and-a-retained-snapshot
  (let [file-id   (create-file 1)
        snapshot  (create-snapshot file-id {:pages-index {}} :deleted-at (ct/in-past "1h"))
        fragment  (uuid/next)
        media     (uuid/next)
        candidates [file-id snapshot]]
    (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids, media_complete)
                   VALUES (?, ?, ARRAY[?]::uuid[], ARRAY[?]::uuid[], true)" file-id snapshot fragment media])
    (binding [cf/flags (conj cf/flags :file-data-refs-scheduler)]
      (t/is (= {:scheduled 2} (th/run-task! :file-data-refs-scheduler {}))))
    (t/is (= (into #{} (map #(str file-id "/" %)) candidates)
             (into #{} (map :label) (th/db-query :job {:name "index-file-data-refs"}))))
    (doseq [id candidates]
      (t/is (= {:index-refs false :index-usage true}
               (select-keys (refs/get-source th/*system* file-id id) [:index-refs :index-usage])))
      (t/is (true? (:indexed (index file-id id)))))
    (let [sources [{:file-id file-id :id file-id :type "main"}
                   {:file-id file-id :id snapshot :type "snapshot"}]]
      (t/is (= (set sources) (into #{} (map :source) (usage/get-sources th/*system* sources))))
      (t/is (every? #(= :complete (:status %)) (usage/get-sources th/*system* sources))))
    (let [legacy (get-legacy file-id snapshot)]
      (t/is (true? (:media-complete legacy)))
      (t/is (= [fragment] (db/pgarray->vector (:fragment-ids legacy))))
      (t/is (= [media] (db/pgarray->vector (:media-ids legacy)))))
    (t/is (nil? (refs/get-source th/*system* file-id snapshot)))))

(t/deftest published-implicit-foreign-pointer-evidence-is-invalidated-by-deletion-and-reinsertion
  (let [file-id   (create-file 1)
        owner     (create-file 2)
        fragment  (uuid/next)
        page      (uuid/next)
        path      [:pages-index page :objects]
        shape     (uuid/next)
        component (uuid/next)
        key       {:file-id owner :id fragment}
        objects   {shape {:id shape :component-file owner :component-id component :shape-ref (uuid/next)}}]
    ;; Mimic a fragment left at its initial NULL version by 0184.
    (insert-fragment owner fragment objects :component-usage-version nil)
    (put-main file-id {:pages-index {page {:objects (th/fragment-pointer owner fragment)}}})
    (t/is (true? (:indexed (index file-id file-id))))
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :complete (:status indexed)))
      (t/is (= [owner fragment] (get-in indexed [:fragments path])))
      (t/is (= [owner fragment] (get-in indexed [:parts path :fragment])))
      (t/is (= {:component [owner component] :role :use}
               (get-in indexed [:parts path :shapes [:page page] shape :head]))))
    (th/db-force-delete :file-data key)
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :read-error (:status indexed)))
      (t/is (= [{:path path :fragment [owner fragment] :code :fragment-not-found}]
               (:read-errors indexed)))
      (t/is (empty? (:parts indexed))))
    (t/is (:index-usage (refs/get-source th/*system* file-id file-id)))
    (let [failure (ex/try! (index file-id file-id))
          indexed (get-usage file-id file-id "main")]
      (t/is (th/ex-of-code? failure :fragment-not-found))
      (t/is (= :read-error (:status indexed)))
      (t/is (= [{:path path
                 :fragment [owner fragment]
                 :code :fragment-not-found}]
               (:read-errors indexed))))
    (insert-fragment owner fragment {})
    (t/is (uuid? (:component-usage-version (th/db-get :file-data key))))
    (t/is (= :pending (:status (get-usage file-id file-id "main"))))
    (t/is (:index-usage (refs/get-source th/*system* file-id file-id)))
    (t/is (true? (:indexed (index file-id file-id))))
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :complete (:status indexed)))
      (t/is (empty? (:parts indexed)))
      (t/is (empty? (:read-errors indexed))))))

(t/deftest a-changed-sibling-preserves-an-existing-fragment-error-and-independent-use
  (let [file-id     (create-file 1)
        owner       (create-file 2)
        absent      (uuid/next)
        changed     (uuid/next)
        valid       (uuid/next)
        absent-page (uuid/next)
        change-page (uuid/next)
        valid-page  (uuid/next)
        change-path [:pages-index change-page]
        valid-path  [:pages-index valid-page]
        shape       (uuid/next)
        component   (uuid/next)
        objects     {shape {:id shape :component-file owner :component-id component :shape-ref (uuid/next)}}
        error       {:path [:pages-index absent-page] :fragment [file-id absent] :code :fragment-not-found}]
    (insert-fragment file-id changed {:objects objects})
    (insert-fragment file-id valid {:objects objects})
    (put-main file-id {:pages-index {absent-page (th/fragment-pointer file-id absent absent-page)
                                     change-page (th/fragment-pointer file-id changed change-page)
                                     valid-page (th/fragment-pointer file-id valid valid-page)}})
    (t/is (th/ex-of-code? (ex/try! (index file-id file-id)) :fragment-not-found))
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= [error] (:read-errors indexed)))
      (t/is (contains? (:parts indexed) change-path)))
    (th/db-update! :file-data {:data (blob/encode {:objects {}})} {:file-id file-id :id changed})
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :read-error (:status indexed)))
      (t/is (= [error] (:read-errors indexed)))
      (t/is (not (contains? (:parts indexed) change-path)))
      (t/is (= {:component [owner component] :role :use}
               (get-in indexed [:parts valid-path :shapes [:page valid-page] shape :head]))))
    (insert-fragment file-id absent {:objects {}})
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :pending (:status indexed)))
      (t/is (empty? (:read-errors indexed)))
      (t/is (= {:component [owner component] :role :use}
               (get-in indexed [:parts valid-path :shapes [:page valid-page] shape :head]))))))

(t/deftest replacing-a-parent-fragment-invalidates-its-nested-evidence-and-errors
  (let [file-id  (create-file 1)
        owner    (create-file 2)
        parent   (uuid/next)
        valid    (uuid/next)
        missing  (uuid/next)
        page     (uuid/next)
        other    (uuid/next)
        shape    (uuid/next)
        objects  {shape {:id shape :component-file owner :component-id (uuid/next) :shape-ref (uuid/next)}}]
    (insert-fragment file-id valid objects)
    (insert-fragment file-id parent {page {:objects (th/fragment-pointer file-id valid)}
                                     other {:objects (th/fragment-pointer file-id missing)}})
    (put-main file-id {:pages-index (th/fragment-pointer file-id parent)})
    (t/is (th/ex-of-code? (ex/try! (index file-id file-id)) :fragment-not-found))
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :read-error (:status indexed)))
      (t/is (contains? (:parts indexed) [:pages-index page :objects])))
    (th/db-update! :file-data {:data (blob/encode {})} {:file-id file-id :id parent})
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :pending (:status indexed)))
      (t/is (empty? (:read-errors indexed)))
      (t/is (empty? (:parts indexed))))
    ;; Even a newly observable loss does not prove a reference through
    ;; the replaced parent is still present.
    (th/db-force-delete :file-data {:file-id file-id :id valid})
    (t/is (= :pending (:status (get-usage file-id file-id "main"))))))

(t/deftest rewriting-one-parent-preserves-the-other-occurrence-of-a-shared-fragment
  (let [file-id    (create-file 1)
        owner      (create-file 2)
        fragment   (uuid/next)
        left-page  (uuid/next)
        right-page (uuid/next)
        left       (uuid/next)
        right      (uuid/next)
        shape      (uuid/next)
        component  (uuid/next)
        left-path  [:pages-index left-page :objects]
        right-path [:pages-index right-page :objects]
        head       {:component [owner component] :role :use}
        objects    {shape {:id shape :component-file owner :component-id component :shape-ref (uuid/next)}}]
    (insert-fragment file-id fragment objects)
    (insert-fragment file-id left {:objects (th/fragment-pointer file-id fragment)})
    (insert-fragment file-id right {:objects (th/fragment-pointer file-id fragment)})
    (put-main file-id {:pages-index {left-page (th/fragment-pointer file-id left left-page)
                                     right-page (th/fragment-pointer file-id right right-page)}})
    (t/is (:indexed (index file-id file-id)))
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :complete (:status indexed)))
      (t/is (= #{left-path right-path} (set (keys (:parts indexed)))))
      (t/is (= head (get-in indexed [:parts left-path :shapes [:page left-page] shape :head])))
      (t/is (= head (get-in indexed [:parts right-path :shapes [:page right-page] shape :head]))))
    (th/db-update! :file-data {:data (blob/encode {:objects {}})} {:file-id file-id :id left})
    (let [indexed (get-usage file-id file-id "main")
          part    (get-in indexed [:parts right-path])]
      (t/is (= :pending (:status indexed)))
      (t/is (empty? (:read-errors indexed)))
      (t/is (= #{right-path} (set (keys (:parts indexed)))))
      (t/is (= [file-id fragment] (:fragment part)))
      (t/is (= head (get-in part [:shapes [:page right-page] shape :head]))))))

(t/deftest replacing-a-local-definition-makes-an-unchanged-page-head-ambiguous
  (let [file-id   (create-file 1)
        fragment  (uuid/next)
        component (uuid/next)
        page      (uuid/next)
        shape     (uuid/next)
        key       {:file-id file-id :id fragment}
        objects   {shape {:id shape :component-file file-id :component-id component :shape-ref (uuid/next)}}
        path      [:parts [] :shapes [:page page] shape]]
    (insert-fragment file-id fragment {component {:main-instance-page page :main-instance-id (uuid/next)}})
    (put-main file-id {:pages-index {page {:objects objects}}
                       :components (th/fragment-pointer file-id fragment)})
    (t/is (:indexed (index file-id file-id)))
    (t/is (= :use (get-in (get-usage file-id file-id "main") (into path [:head :role]))))
    (th/db-update! :file-data {:data (blob/encode {component {:main-instance-page page :main-instance-id shape}})}
                   key)
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :pending (:status indexed)))
      (t/is (= {:component [file-id component] :role :ambiguous} (:head (get-in indexed path))))
      (t/is (nil? (:refs (get-in indexed path)))))))

(t/deftest wrong-fragment-types-report-a-read-error-before-reindexing
  (let [file-id  (create-file 1)
        fragment (uuid/next)
        key      {:file-id file-id :id fragment}]
    (insert-fragment file-id fragment {})
    (put-main file-id {:pages-index {} :components (th/fragment-pointer file-id fragment)})
    (t/is (:indexed (index file-id file-id)))
    (t/is (= :complete (:status (get-usage file-id file-id "main"))))
    (th/db-update! :file-data {:type "revision"} key)
    (let [indexed (get-usage file-id file-id "main")]
      (t/is (= :read-error (:status indexed)))
      (t/is (= [{:path [:components] :fragment [file-id fragment] :code :unexpected-fragment-type :actual-type "revision"}]
               (:read-errors indexed))))
    (th/db-update! :file-data {:type "fragment"} key)
    (t/is (= :pending (:status (get-usage file-id file-id "main"))))
    (t/is (:indexed (index file-id file-id)))
    (t/is (= :complete (:status (get-usage file-id file-id "main"))))))

(t/deftest a-direct-fragment-replacement-invalidates-a-published-observation
  (let [file-id  (create-file 1)
        fragment (uuid/next)
        key      {:file-id file-id :id fragment}]
    (insert-fragment file-id fragment {})
    (put-main file-id {:pages-index {} :components (th/fragment-pointer file-id fragment)})
    (t/is (:indexed (index file-id file-id)))
    (th/db-update! :file-data {:data (blob/encode (byte-array [1]))} key)
    (t/is (= :pending (:status (get-usage file-id file-id "main"))))
    (t/is (th/ex-of-code? (ex/try! (index file-id file-id)) :invalid-fragment-payload))
    (t/is (= :read-error (:status (get-usage file-id file-id "main"))))))

(t/deftest offload-and-pin-preserve-usage-but-replacement-at-the-same-time-does-not
  (let [file-id  (create-file 1)
        fragment (uuid/next)
        data     {:pages-index {} :components (th/fragment-pointer file-id fragment)}
        snapshot (create-snapshot file-id data)
        key      {:file-id file-id :id snapshot}
        original (th/db-get :file-data key)]
    (insert-fragment file-id fragment {})
    (t/is (:indexed (index file-id snapshot)))
    (th/run-task! :offload-file-data {:file-id file-id})
    (let [offloaded    (th/db-get :file-data key)
          mark-time    (ct/in-past "1h")
          pinned-at    (ct/now)]
      (t/is (= "storage" (:backend offloaded)))
      (t/is (= "storage" (:backend (th/db-get :file-data {:file-id file-id :id fragment}))))
      (t/is (= (:component-usage-version original) (:component-usage-version offloaded)))
      (th/db-update! :file-data {:deleted-at mark-time} key)
      (th/db-update! :file-data {:deleted-at nil :modified-at pinned-at} key)
      (t/is (= :complete (:status (get-usage file-id snapshot "snapshot"))))
      (fdata/upsert! th/*system* (assoc key :type "snapshot" :backend "db"
                                        :data (blob/encode data)
                                        :modified-at (:modified-at (th/db-get :file-data key))
                                        :storage-object-id (:storage-object-id offloaded)))
      (t/is (= :pending (:status (get-usage file-id snapshot "snapshot"))))
      (t/is (:indexed (index file-id snapshot)))
      ;; Match the location change made by offload while actually replacing
      ;; the bytes. The writer explicitly SETs the existing timestamp.
      (fdata/upsert! th/*system* (assoc key :type "snapshot" :backend "storage"
                                        :data (blob/encode {:pages-index {}})
                                        :modified-at (:modified-at (th/db-get :file-data key))
                                        :storage-object-id nil))
      (t/is (= :pending (:status (get-usage file-id snapshot "snapshot")))))))

(t/deftest a-fragment-removed-during-storage-io-does-not-publish
  (let [file-id   (create-file 1)
        fragment  (uuid/next)
        key       {:file-id file-id :id fragment}
        object-id (fdata/upload-file-data th/*system* (assoc key :data (blob/encode {})))
        get-bytes sto/get-object-bytes]
    (insert-fragment file-id fragment nil :backend "storage" :data nil :storage-object-id object-id)
    (put-main file-id {:pages-index {} :components (th/fragment-pointer file-id fragment)})
    (with-redefs [sto/get-object-bytes (fn [storage object]
                                         (let [bytes (get-bytes storage object)]
                                           (th/db-force-delete :file-data key)
                                           bytes))]
      (t/is (false? (:indexed (index file-id file-id)))))
    (t/is (nil? (th/db-get :file-data-component-usage {:file-id file-id :file-data-id file-id})))
    (t/is (th/ex-of-code? (ex/try! (index file-id file-id)) :fragment-not-found))))

(t/deftest a-snapshot-that-loses-its-history-during-a-read-does-not-publish-usage
  (let [file-id   (create-file 1)
        fragment  (uuid/next)
        key       {:file-id file-id :id fragment}
        object-id (fdata/upload-file-data th/*system* (assoc key :data (blob/encode {})))
        snapshot  (create-snapshot file-id {:pages-index {} :components (th/fragment-pointer file-id fragment)})
        get-bytes sto/get-object-bytes]
    (insert-fragment file-id fragment nil :backend "storage" :data nil :storage-object-id object-id)
    (th/db-exec-one! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids, media_complete)
                       VALUES (?, ?, '{}'::uuid[], '{}'::uuid[], true)" file-id snapshot])
    (with-redefs [sto/get-object-bytes (fn [storage object]
                                         (let [bytes (get-bytes storage object)]
                                           (th/db-force-delete :file-change {:file-id file-id :id snapshot})
                                           bytes))]
      (t/is (false? (:indexed (index file-id snapshot)))))
    (t/is (nil? (th/db-get :file-data-component-usage {:file-id file-id :file-data-id snapshot})))
    (t/is (nil? (refs/get-source th/*system* file-id snapshot)))))

(t/deftest a-superseded-attempt-does-not-publish-a-usage-read-error
  (let [file-id   (create-file 1)
        fragment  (uuid/next)
        key       {:file-id file-id :id fragment}
        object-id (fdata/upload-file-data th/*system* (assoc key :data (blob/encode {})))
        job-id    (jobs/submit th/*system* {::jobs/name :index-file-data-refs
                                            ::jobs/params {:file-id file-id :file-data-id file-id}
                                            ::jobs/replay-safe true})]
    (insert-fragment file-id fragment nil :backend "storage" :data nil :storage-object-id object-id)
    (put-main file-id {:pages-index {} :components (th/fragment-pointer file-id fragment)})
    (with-redefs [sto/get-object-bytes (fn [_ _]
                                         (th/expire-job-attempt job-id)
                                         (throw (ex-info "file data read failed" {})))]
      (t/is (= "interrupted" (:status (th/execute-job th/*system* {:id job-id})))))
    (t/is (= :pending (:status (get-usage file-id file-id "main"))))
    (t/is (nil? (th/db-get :file-data-component-usage {:file-id file-id :file-data-id file-id})))
    (t/is (some? (get-legacy file-id file-id)))))

(t/deftest a-snapshot-with-the-wrong-payload-type-reports-a-structural-error
  (let [file-id  (create-file 1)
        snapshot (create-snapshot file-id {:pages-index {}})]
    (th/db-update! :file-data {:type "revision"} {:file-id file-id :id snapshot})
    (t/is (= {:source {:file-id file-id :id snapshot :type "snapshot"}
              :status :read-error
              :read-errors [{:path [] :code :unexpected-source-type :actual-type "revision"}]}
             (get-usage file-id snapshot "snapshot")))
    (th/db-update! :file-data {:type "snapshot"} {:file-id file-id :id snapshot})
    (t/is (= :pending (:status (get-usage file-id snapshot "snapshot"))))
    (t/is (:indexed (index file-id snapshot)))
    (t/is (= :complete (:status (get-usage file-id snapshot "snapshot"))))))

(th/deftest-before-payload-fk a-legacy-snapshot-with-no-pair-reports-a-structural-error
  (let [file-id  (create-file 1)
        snapshot (uuid/next)]
    (th/db-insert! :file-change {:file-id file-id :id snapshot :kind 1 :revn 1
                                 :data (blob/encode {:pages-index {}})})
    (t/is (= {:source {:file-id file-id :id snapshot :type "snapshot"}
              :status :read-error
              :read-errors [{:path [] :code :source-not-found}]}
             (get-usage file-id snapshot "snapshot")))))
