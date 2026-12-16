;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-maintenance-test
  (:require
   [app.binfile.common :as bfc]
   [app.common.features :as cfeat]
   [app.common.files.media-refs :as media]
   [app.common.files.migrations :as fmg]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-snapshots :as fsnap]
   [app.rpc :as-alias rpc]
   [app.storage :as sto]
   [app.tasks.index-file-data-refs :as index]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]
   [maintenance.file-media.compat-221 :as compat]
   [maintenance.file-media.inventory :as inv]
   [maintenance.file-media.relink :as relink]
   [maintenance.file-media.repair :as repair]
   [maintenance.file-media.runtime :as rt]
   [maintenance.file-media.source :as src]
   [maintenance.file-media.work :as work]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- put-png
  []
  (sto/put-object! (sto/resolve th/*system*)
                   {::sto/content (sto/content (media/get-substitute-bytes))
                    :content-type "image/png"
                    :bucket "file-media-object"}))

(defn- make-file
  [i]
  (let [profile (th/create-profile* i {:is-active true})]
    (th/create-file* i {:profile-id (:id profile) :project-id (:default-project-id profile)})))

(defn- make-fixture
  []
  (let [source   (make-file 1)
        target   (make-file 2)
        blank    (put-png)
        foreign  (th/create-file-media-object* {:file-id (:id source) :media-id (:id (put-png))
                                                :width 1 :height 1 :mtype "image/png"})
        opts     {:run-id (str "fixture-" (uuid/next)) :init true :page-size 1 :blank-storage-id (:id blank)}
        cfg      (assoc th/*system* :adapter compat/adapter :target "test"
                        :max-payload-bytes (* 8 1024 1024))]
    (th/create-file-media-object* {:file-id (:id source) :media-id (:id blank)
                                   :width 1 :height 1 :mtype "image/png"})
    {:cfg cfg :opts opts :foreign foreign :target (:id target) :source (:id source)}))

(defn- set-images
  [cfg id foreign missing]
  (let [color-id (uuid/next)]
    (db/tx-run! cfg
                (fn [tx]
                  (let [file (bfc/get-file tx id :migrate? false :lock-for-update? true)]
                    (bfc/update-file! tx
                                      (-> file
                                          (update :revn inc)
                                          (assoc-in [:data :colors color-id]
                                                    {:id color-id :name "Image color"
                                                     :image {:id (:id foreign) :width 1 :height 1
                                                             :mtype "image/png"}})
                                          (assoc-in [:data :media missing]
                                                    {:id missing :name "missing" :width 12 :height 13
                                                     :mtype "image/png"}))))))))

(defn- get-file
  [cfg id]
  (bfc/get-file cfg id :migrate? false :read-only? true :realize? true))

(defn- get-job
  [cfg {:keys [run-id]} type id]
  (db/run! cfg
           (fn [tx]
             (db/exec-one! tx ["SELECT * FROM penpot_ops.file_media_repair_work
                                 WHERE run_id = ? AND type = ? AND id = ?" run-id type id]))))

(t/deftest scans-and-repairs-main-without-copying-bytes
  (let [{:keys [cfg opts foreign target]} (make-fixture)
        missing (uuid/next)]
    (set-images cfg target foreign missing)
    (let [starting   (get-file cfg target)
          inventory  (inv/inventory cfg opts)
          checkpoint (get-job cfg opts "file" target)]
      (t/is (= [(:id foreign)] (db/decode-pgarray (:foreign-media-ids checkpoint) [])))
      (t/is (= [missing] (db/decode-pgarray (:missing-media-ids checkpoint) [])))
      (t/is (= 1 (:pending inventory)))
      (t/is (= 1 (:pending (inv/inventory cfg opts))))
      (t/is (= 1 (:pending (repair/repair cfg opts))))
      (t/is (= starting (get-file cfg target)))
      (t/is (= 1 (:done (repair/repair cfg (assoc opts :apply true)))))
      (let [file       (get-file cfg target)
            refs       (src/get-image-ids (:data file))
            rows       (th/db-query :file-media-object {:file-id target})]
        (t/is (= 2 (count refs)))
        (t/is (= refs (set (map :id rows))))
        (t/is (= #{(:media-id foreign) (:blank-storage-id opts)} (set (map :media-id rows))))
        (t/is (= (inc (:revn starting)) (:revn file)))
        (t/is (not= (:vern starting) (:vern file)))
        (let [response (th/command! {::th/type :update-file-v2
                                     ::rpc/profile-id (th/mk-uuid "profile" 2)
                                     :id target :session-id (uuid/next)
                                     :revn (:revn starting) :vern (:vern starting)
                                     :features cfeat/supported-features
                                     :commits [(th/editor-commit
                                                [(th/add-rect-change (first (get-in file [:data :pages]))
                                                                     (uuid/next))]
                                                (:revn starting))]})]
          (t/is (= :vern-conflict (:code (ex-data (:error response))))))
        (binding [cf/flags (conj cf/flags :file-catch-up)]
          (let [request {::th/type :get-file-changes
                         ::rpc/profile-id (th/mk-uuid "profile" 2)
                         :file-id target :since (:revn starting) :vern (:vern file)}
                base    {:head (:revn file) :vern (:vern file)}]
            (t/is (= (assoc base :reload true) (:result (th/command! request))))
            (t/is (= (assoc base :reload true)
                     (:result (th/command! (assoc request :since (:revn file))))))))
        (t/is (= (:modified-at starting) (:modified-at file)))
        (t/is (= 1 (:done (repair/repair cfg (assoc opts :apply true)))))
        (t/is (= file (get-file cfg target)))
        (t/is (= 1 (:attempts (get-job cfg opts "file" target))))
        (t/is (= 0 (:pending (inv/inventory cfg (assoc opts :run-id (str "verify-" (uuid/next)))))))))))

(t/deftest repairs-snapshot-without-changing-main-or-other-snapshots
  (let [{:keys [cfg opts foreign target]} (make-fixture)
        missing (uuid/next)]
    (set-images cfg target foreign missing)
    (let [file   (get-file cfg target)
          first  (fsnap/create cfg file :label "First")
          second (fsnap/create cfg (update file :revn inc) :label "Second")
          _      (index/index-payload cfg target (:id first))
          _      (inv/inventory cfg opts)
          result (repair/repair cfg (assoc opts :apply true :type "snapshot"
                                           :file-id target :id (:id first)))
          first* (fsnap/get-snapshot cfg target (:id first))]
      (t/is (= 1 (:done result)))
      (t/is (= (:label first) (:label first*)))
      (t/is (= (:revn first) (:revn first*)))
      (t/is (= (set (map :id (th/db-query :file-media-object {:file-id target})))
               (src/get-image-ids (:data first*))))
      (t/is (= file (get-file cfg target)))
      (t/is (= #{missing (:id foreign)}
               (src/get-image-ids (:data (fsnap/get-snapshot cfg target (:id second))))))
      (t/is (= "pending" (:status (get-job cfg opts "file" target))))
      (t/is (= "pending" (:status (get-job cfg opts "snapshot" (:id second)))))
      (t/is (empty? (th/db-query :file-data-refs {:file-id target :file-data-id (:id first)})))
      (t/is (index/index-payload cfg target (:id first)))
      (let [coverage (clojure.core/first (th/db-query :file-data-refs {:file-id target :file-data-id (:id first)}))]
        (t/is (= (src/get-image-ids (:data first*))
                 (set (db/decode-pgarray (:media-ids coverage) []))))))))

(t/deftest unreadable-canonical-root-does-not-use-the-legacy-copy
  (let [{:keys [cfg opts foreign target]} (make-fixture)]
    (set-images cfg target foreign (uuid/next))
    (th/db-update! :file {:data (blob/encode (:data (get-file cfg target)))} {:id target})
    (th/db-update! :file-data {:data (byte-array 1)} {:id target :file-id target})
    (let [result (inv/inventory cfg opts)
          job    (get-job cfg opts "file" target)]
      (t/is (= 1 (:failed result)))
      (t/is (= "missing-or-short-payload" (:last-error-code job)))
      (t/is (nil? (:missing-media-ids job)))
      (t/is (nil? (:foreign-media-ids job))))))

(defn- write-pointer-root
  [file-id location pointer-page stored-page]
  (let [fragment-id (uuid/next)
        pointer     (th/fragment-pointer file-id fragment-id pointer-page)]
    (th/db-insert! :file-data {:file-id file-id :id fragment-id :type "fragment"
                               :backend "db" :data (blob/encode {:objects {}})
                               :metadata (db/json {:kind "page" :page-id stored-page})})
    (th/db-update! :file-data
                   {:data (blob/encode {:pages-index {location pointer}})}
                   {:file-id file-id :id file-id})))

(t/deftest inventory-reports-a-pointer-in-the-wrong-position
  (let [{:keys [cfg opts target]} (make-fixture)
        other-page (uuid/next)]
    (write-pointer-root target (uuid/next) other-page other-page)
    (t/is (= 1 (:failed (inv/inventory cfg opts))))
    (t/is (= "fragment-identity-mismatch" (:last-error-code (get-job cfg opts "file" target))))))

(t/deftest inventory-reports-a-fragment-row-with-mismatched-identity
  (let [{:keys [cfg opts target]} (make-fixture)
        page (uuid/next)]
    (write-pointer-root target page page (uuid/next))
    (t/is (= 1 (:failed (inv/inventory cfg opts))))
    (t/is (= "fragment-identity-mismatch" (:last-error-code (get-job cfg opts "file" target))))))

(t/deftest purged-snapshot-is-not-recreated
  (let [{:keys [cfg opts foreign target]} (make-fixture)
        _        (set-images cfg target foreign (uuid/next))
        snapshot (fsnap/create cfg (get-file cfg target) :label "Temporary")
        where    {:id (:id snapshot) :file-id target}]
    (inv/inventory cfg opts)
    (th/db-force-delete :file-change where)
    (th/db-force-delete :file-data where)
    (let [result (repair/repair cfg (assoc opts :type "snapshot" :id (:id snapshot)
                                           :file-id target :apply true))]
      (t/is (= 1 (:skipped result)))
      (t/is (empty? (th/db-query :file-change where)))
      (t/is (empty? (th/db-query :file-data where))))))

(t/deftest repairs-the-canonical-snapshot-without-changing-the-inline-copy
  (let [{:keys [cfg opts foreign target]} (make-fixture)
        _        (set-images cfg target foreign (uuid/next))
        file     (get-file cfg target)
        snapshot (fsnap/create cfg file :label "Inline")
        where    {:id (:id snapshot) :file-id target}
        legacy   (blob/encode (:data file) {:version 5})]
    (th/db-update! :file-change {:data legacy} where)
    (inv/inventory cfg opts)
    (let [result   (repair/repair cfg (assoc opts :type "snapshot" :id (:id snapshot)
                                             :file-id target :apply true))
          actual   (fsnap/get-snapshot cfg target (:id snapshot))
          history  (first (th/db-query :file-change where))]
      (t/is (= 1 (:done result)))
      (t/is (= (:label snapshot) (:label actual)))
      (t/is (= (seq legacy) (seq (:data history))))
      (t/is (= (set (map :id (th/db-query :file-media-object {:file-id target})))
               (src/get-image-ids (:data actual)))))))

(t/deftest does-not-rewrite-a-snapshot-used-as-a-history-base
  (let [{:keys [cfg opts foreign target]} (make-fixture)
        missing (uuid/next)]
    (set-images cfg target foreign missing)
    (db/tx-run! cfg #(fsnap/record-current-base % target nil))
    (let [file   (get-file cfg target)
          base   (th/db-get :file-change {:file-id target :kind 2 :revn (:revn file)})
          id     (:base-snapshot-id base)
          where  {:file-id target :id id :type "snapshot"}
          before (vec (:data (th/db-get :file-data where)))]
      (t/is (seq before))
      (inv/inventory cfg opts)
      (t/is (= 1 (:failed (repair/repair cfg (assoc opts :type "snapshot" :id id
                                                    :file-id target :apply true)))))
      (t/is (= "snapshot-is-history-base" (:last-error-code (get-job cfg opts "snapshot" id))))
      (t/is (= before (vec (:data (th/db-get :file-data where)))))
      (t/is (empty? (th/db-query :file-media-object {:file-id target}))))))

(t/deftest failed-write-rolls-back-new-rows-and-can-be-retried
  (let [{:keys [cfg opts foreign target]} (make-fixture)]
    (set-images cfg target foreign (uuid/next))
    (inv/inventory cfg opts)
    (let [file (get-file cfg target)
          failing-cfg (assoc-in cfg [:adapter :write-main] (fn [& _] (src/fail :fixture-failure)))]
      (t/is (= 1 (:failed (repair/repair failing-cfg (assoc opts :apply true)))))
      (t/is (empty? (th/db-query :file-media-object {:file-id target})))
      (t/is (= file (get-file cfg target)))
      (t/is (= "fixture-failure" (:last-error-code (get-job cfg opts "file" target))))
      (t/is (= 1 (:done (repair/repair cfg (assoc opts :apply true :retry-failed true))))))))

(t/deftest preserves-the-numeric-migration-baseline-on-repair
  (let [{:keys [cfg opts foreign target]} (make-fixture)]
    (set-images cfg target foreign (uuid/next))
    (th/db-delete! :file-migration {:file-id target})
    (th/db-update! :file {:version 67} {:id target})
    (inv/inventory cfg opts)
    (t/is (= 1 (:done (repair/repair cfg (assoc opts :apply true)))))
    (let [file (get-file cfg target)]
      (t/is (= 67 (:version file)))
      (t/is (= (fmg/generate-migrations-from-version 67) (:migrations file))))))

(t/deftest inventory-checkpoint-and-jobs-commit-together
  (let [{:keys [cfg opts foreign target source]} (make-fixture)
        opts  (assoc opts :page-size 8)
        stage work/stage
        seen  (atom 0)]
    (set-images cfg target foreign (uuid/next))
    (set-images cfg source foreign (uuid/next))
    (with-redefs [work/stage (fn [& args]
                               (when (= 2 (swap! seen inc))
                                 (src/fail :abort-page))
                               (apply stage args))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"abort-page"
                              (inv/inventory cfg opts))))
    (let [run (db/run! cfg #(work/get-run % (:run-id opts) false))]
      (t/is (zero? (:scanned run)))
      (t/is (nil? (:cursor-file-id run))))
    (t/is (nil? (get-job cfg opts "file" target)))
    (t/is (= 2 (:pending (inv/inventory cfg opts))))))

(t/deftest existing-foreign-row-with-unavailable-original-does-not-use-blank
  (let [{:keys [cfg opts foreign target]} (make-fixture)]
    (set-images cfg target foreign (uuid/next))
    (th/db-update! :storage-object {:deleted-at (ct/now)} {:id (:media-id foreign)})
    (inv/inventory cfg opts)
    (let [file (get-file cfg target)]
      (t/is (= 1 (:failed (repair/repair cfg (assoc opts :apply true)))))
      (t/is (= "foreign-image-unavailable" (:last-error-code (get-job cfg opts "file" target))))
      (t/is (= file (get-file cfg target)))
      (t/is (empty? (th/db-query :file-media-object {:file-id target}))))))

(t/deftest a-job-rechecks-the-blank-pin-after-preflight
  (let [{:keys [cfg opts foreign target]} (make-fixture)
        blank (db/tx-run! cfg relink/get-blank (:blank-storage-id opts))]
    (set-images cfg target foreign (uuid/next))
    (inv/inventory cfg opts)
    (th/db-update! :file-media-object {:deleted-at (ct/now)} {:media-id (:blank-storage-id opts)})
    (t/is (repair/attempt cfg opts blank))
    (t/is (= "blank-image-not-pinned" (:last-error-code (get-job cfg opts "file" target))))
    (t/is (empty? (th/db-query :file-media-object {:file-id target})))))

(t/deftest competing-workers-skip-a-held-work-item
  (let [{:keys [cfg opts foreign target source]} (make-fixture)
        _    (set-images cfg target foreign (uuid/next))
        _    (set-images cfg source foreign (uuid/next))
        _    (inv/inventory cfg opts)
        held (promise)
        end  (promise)
        lock (future
               (db/tx-run! cfg
                           (fn [tx]
                             (let [row (work/claim tx {:run-id (:run-id opts)})]
                               (deliver held (:file-id row))
                               (deref end 15000 nil)))))]
    (try
      (t/is (uuid? (deref held 15000 nil)))
      (let [result (repair/repair cfg (assoc opts :apply true :concurrency 2))]
        (t/is (= 1 (:done result)))
        (t/is (= 1 (:pending result)))
        (t/is (:incomplete result)))
      (finally (deliver end true) @lock))
    (t/is (= 2 (:done (repair/repair cfg (assoc opts :apply true :concurrency 2)))))))

(t/deftest refuses-unknown-run
  (let [{:keys [cfg opts]} (make-fixture)]
    (db/tx-run! cfg work/init)
    (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"unknown-or-lost-run"
                            (repair/repair cfg opts)))))

(t/deftest detects-modern-schema
  (t/is (= "2.21" (db/run! th/*system* rt/get-layout))))

(t/deftest standalone-bootstrap-checks-the-runtime-and-starts-no-migrations
  (let [{:keys [target]}
        (db/run! th/*system*
                 #(db/exec-one! % ["SELECT current_database() || '@' || host(inet_server_addr())
                                            || ':' || current_setting('port') AS target"]))
        options {:run-id "inspect"}]
    (with-in-str ""
      (let [result (rt/run options :repair
                           (fn [cfg _]
                             (t/is (= "2.21" (get-in cfg [:adapter :layout])))
                             (t/is (not (contains? cfg :app.migrations/migrations)))
                             {:inspected true}))]
        (t/is (= {:target target :inspected true} result))))))

(t/deftest inventory-waits-for-confirmation-before-writing-the-queue
  (let [opts {:run-id (str "cancel " (uuid/next)) :init true}
        out  (java.io.StringWriter.)]
    (binding [*err* out]
      (with-in-str ""
        (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"write-not-confirmed"
                                (rt/run opts :inventory inv/inventory)))))
    (t/is (re-find #"Database: .+\nRun: \"cancel " (str out)))
    (t/is (re-find #"write only to the operational table" (str out)))
    (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"unknown-or-lost-run"
                            (db/run! th/*system*
                                     #(do (work/init %)
                                          (work/get-run % (:run-id opts) false)))))))

(t/deftest confirmed-inventory-stores-a-text-run-name
  (let [run (str "pilot group " (uuid/next))]
    (binding [*err* (java.io.StringWriter.)]
      (with-in-str "yes\n"
        (t/is (= run (:run (rt/run {:run-id run :init true} :inventory inv/inventory))))))
    (t/is (= run (:run-id (db/run! th/*system* #(work/get-run % run false)))))))

(t/deftest repair-apply-refuses-a-negative-answer-before-writing
  (let [called (atom false)
        out    (java.io.StringWriter.)]
    (binding [*err* out]
      (with-in-str "no\n"
        (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"write-not-confirmed"
                                (rt/run {:run-id "pilot" :apply true :type "file"} :repair
                                        (fn [& _] (reset! called true)))))))
    (t/is (false? @called))
    (t/is (re-find #"Repair selected designs and snapshots" (str out)))))

(t/deftest targets-a-file-without-a-redundant-file-id
  (let [id (uuid/next)]
    (t/is (= {:run-id "pilot" :type "file" :id id :file-id id}
             (#'repair/get-options ["--run" "pilot" "--type" "file" "--id" (str id)])))))

(t/deftest requires-the-file-id-to-target-a-snapshot
  (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"invalid-target-selection"
                          (#'repair/get-options ["--run" "pilot" "--type" "snapshot"
                                                 "--id" (str (uuid/next))]))))
