;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.offload-file-data-history-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-changes :as fchanges]
   [app.features.file-data-refs :as refs]
   [app.jobs :as jobs]
   [app.jobs.metrics :as metrics]
   [app.rpc :as-alias rpc]
   [app.tasks.offload-file-data-history :as history]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t])
  (:import java.sql.SQLException))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  []
  (let [profile (th/create-profile* 1)]
    (th/create-file* 1 {:profile-id (:id profile)
                        :project-id (:default-project-id profile)})))

(defn- payload
  [file-id id]
  (th/db-get :file-data {:file-id file-id :id id} {::db/remove-deleted false}))

(defn- insert-history
  [file-id type revn & {:keys [created-at deleted-at kind data]
                        :or {created-at (ct/in-past "2h")}}]
  (let [id   (uuid/next)
        kind (or kind (if (= "snapshot" type) fchanges/snapshot-kind fchanges/revision-kind))
        data (or data (blob/encode (if (= "snapshot" type) {:pages-index {}} {:commits []})))]
    (th/db-insert! :file-change {:file-id file-id :id id :kind kind :revn revn
                                 :deleted-at deleted-at :created-at created-at
                                 :changes (blob/encode [])})
    (th/db-insert! :file-data {:file-id file-id :id id :type type :backend "db"
                               :created-at created-at :modified-at (ct/now)
                               :metadata (db/json {:test true}) :data data})
    (payload file-id id)))

(defn- run-history
  [file-id]
  (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
    (th/run-task! :offload-file-data-history {:file-id file-id})))

(t/deftest moves-old-canonical-history-and-keeps-read-and-retention-contracts
  (let [file-id    (:id (create-file))
        deadline   (ct/truncate (ct/in-future "2h") :millisecond)
        snapshot   (insert-history file-id "snapshot" 1 :deleted-at deadline)
        revision   (insert-history file-id "revision" 2)
        recent     (insert-history file-id "snapshot" 3 :created-at (ct/in-past "59m"))
        expired    (insert-history file-id "snapshot" 4 :deleted-at (ct/in-past "1m"))
        wrong-kind (insert-history file-id "snapshot" 5 :kind fchanges/revision-kind)
        change     (th/db-get :file-change {:file-id file-id :id (:id revision)})
        main       (payload file-id file-id)
        result     (run-history file-id)
        main-after (payload file-id file-id)]
    (t/is (= 2 (:offloaded result)))
    (t/is (= (dissoc main :data) (dissoc main-after :data)))
    (t/is (= (vec (:data main)) (vec (:data main-after))))
    (doseq [row [recent expired wrong-kind]]
      (t/is (= "db" (:backend (payload file-id (:id row))))))
    (doseq [{:keys [id data] :as before} [snapshot revision]]
      (let [after (payload file-id id)]
        (t/is (= "storage" (:backend after)))
        (t/is (nil? (:data after)))
        (t/is (uuid? (:storage-object-id after)))
        (t/is (= (dissoc before :data :backend :storage-object-id)
                 (dissoc after :data :backend :storage-object-id)))
        (t/is (= (vec data)
                 (db/run! th/*system* (fn [cfg] (vec (:data (fdata/resolve-file-data cfg after)))))))))
    (t/is (= deadline (:deleted-at (th/db-get :file-change {:file-id file-id :id (:id snapshot)}
                                              {::db/remove-deleted false}))))
    (t/is (= (vec (:changes change))
             (vec (:changes (th/db-get :file-change {:file-id file-id :id (:id revision)})))))
    (t/is (zero? (:offloaded (run-history file-id))))))

(t/deftest leaves-history-in-postgres-when-offload-is-disabled
  (let [file-id (:id (create-file))
        row     (insert-history file-id "snapshot" 1)]
    (binding [cf/flags (disj cf/flags :tiered-file-data-storage)]
      (t/is (zero? (:offloaded (th/run-task! :offload-file-data-history {:file-id file-id})))))
    (t/is (= "db" (:backend (payload file-id (:id row)))))))

(t/deftest runs-a-bounded-batch-and-allows-an-oversized-first-row
  (let [file-id (:id (create-file))
        big     (insert-history file-id "snapshot" 1 :created-at (ct/in-past "4h"))
        small   (insert-history file-id "revision" 2 :created-at (ct/in-past "3h"))
        last    (insert-history file-id "revision" 3)]
    (with-redefs-fn {#'history/batch-bytes 1}
      (fn []
        (t/is (= 1 (:offloaded (run-history file-id))))
        (t/is (= "storage" (:backend (payload file-id (:id big)))))
        (t/is (= "db" (:backend (payload file-id (:id small)))))))
    (with-redefs-fn {#'history/batch-rows 1}
      (fn []
        (t/is (= 1 (:offloaded (run-history file-id))))
        (t/is (= "storage" (:backend (payload file-id (:id small)))))
        (t/is (= "db" (:backend (payload file-id (:id last)))))))))

(t/deftest does-not-publish-after-snapshot-expiry-or-purge
  (let [file-id (:id (create-file))
        a       (insert-history file-id "snapshot" 1)
        b       (insert-history file-id "snapshot" 2)
        upload  fdata/upload-file-data
        ids     (atom [])]
    (with-redefs [fdata/upload-file-data
                  (fn [cfg {:keys [id] :as row}]
                    (let [object-id (upload cfg row)
                          key       {:file-id file-id :id id}]
                      (swap! ids conj object-id)
                      (th/db-update! :file-change {:deleted-at (ct/in-past "1m")} key)
                      (when (= id (:id b))
                        (th/run-task! :purge-file-snapshot {:file-id file-id :snapshot-id id}))
                      object-id))]
      (t/is (zero? (:offloaded (run-history file-id)))))
    (t/is (= "db" (:backend (payload file-id (:id a)))))
    (t/is (nil? (payload file-id (:id b))))
    (t/is (= 2 (count @ids)))
    (doseq [object-id @ids]
      (t/is (some? (:touched-at (th/db-get :storage-object {:id object-id})))))))

(t/deftest does-not-recreate-history-after-whole-file-purge
  (let [file-id (:id (create-file))
        row     (insert-history file-id "revision" 1)
        upload  fdata/upload-file-data]
    (with-redefs [fdata/upload-file-data
                  (fn [cfg source]
                    (let [object-id (upload cfg source)]
                      (th/db-update! :file {:deleted-at (ct/in-past "1m")} {:id file-id})
                      (t/is (= {:deleted true} (:result (th/run-file-purge file-id))))
                      object-id))]
      (t/is (zero? (:offloaded (run-history file-id)))))
    (t/is (nil? (payload file-id (:id row))))))

(t/deftest does-not-publish-when-file-is-trashed-during-attachment
  (let [file-id (:id (create-file))
        row     (insert-history file-id "revision" 1)
        attach  fdata/attach-offload]
    (with-redefs [fdata/attach-offload
                  (fn [cfg row & {:keys [before-attach where-exists]}]
                    (attach cfg row
                            :where-exists where-exists
                            :before-attach (fn [cfg]
                                             (before-attach cfg)
                                             (th/db-update! :file {:deleted-at (ct/in-future "1h")} {:id file-id}))))]
      (t/is (zero? (:offloaded (run-history file-id)))))
    (t/is (= "db" (:backend (payload file-id (:id row)))))))

(t/deftest preserves-a-pin-that-changes-the-uploaded-snapshot-version
  (let [file-id (:id (create-file))
        before  (insert-history file-id "snapshot" 1 :deleted-at (ct/in-future "2h"))
        upload  fdata/upload-file-data]
    (with-redefs [fdata/upload-file-data
                  (fn [cfg row]
                    (let [id     (upload cfg row)
                          result (th/command! {::th/type :update-file-snapshot
                                               ::rpc/profile-id (th/mk-uuid "profile" 1)
                                               :file-id file-id :id (:id before) :label "Pinned"})]
                      (t/is (th/success? result))
                      id))]
      (t/is (zero? (:offloaded (run-history file-id)))))
    (let [owner (th/db-get :file-change {:file-id file-id :id (:id before)}
                           {::db/remove-deleted false})
          after (payload file-id (:id before))]
      (t/is (= "Pinned" (:label owner)))
      (t/is (nil? (:deleted-at owner)))
      (t/is (= "db" (:backend after)))
      (t/is (= (vec (:data before)) (vec (:data after)))))))

(t/deftest skips-history-under-a-project-in-trash
  (let [{file-id :id project-id :project-id} (create-file)
        row (insert-history file-id "snapshot" 1)]
    (th/db-update! :project {:deleted-at (ct/in-future "1h")} {:id project-id})
    (with-redefs [fdata/upload-file-data (fn [& _] (throw (AssertionError. "Unexpected upload")))]
      (t/is (zero? (:offloaded (run-history file-id)))))
    (t/is (= "db" (:backend (payload file-id (:id row)))))))

(t/deftest does-not-attach-to-a-rewritten-row-or-a-marked-upload
  (let [file-id     (:id (create-file))
        rewritten   (insert-history file-id "snapshot" 1)
        marked      (insert-history file-id "snapshot" 2)
        replacement (blob/encode {:pages-index {} :replacement true})
        upload      fdata/upload-file-data]
    (with-redefs [fdata/upload-file-data
                  (fn [cfg {:keys [id] :as source}]
                    (let [object-id (upload cfg source)]
                      (if (= id (:id rewritten))
                        (th/db-update! :file-data {:data replacement} {:file-id file-id :id id})
                        (th/db-update! :storage-object {:deleted-at (ct/in-future "1h")} {:id object-id}))
                      object-id))]
      (t/is (zero? (:offloaded (run-history file-id)))))
    (let [row (payload file-id (:id rewritten))]
      (t/is (= "db" (:backend row)))
      (t/is (= (vec replacement) (vec (:data row)))))
    (let [row (payload file-id (:id marked))]
      (t/is (= "db" (:backend row)))
      (t/is (= (vec (:data marked)) (vec (:data row)))))))

(t/deftest preserves-indexed-references-and-allows-reindexing-after-the-move
  (let [file-id (:id (create-file))
        indexed (insert-history file-id "snapshot" 1)
        pending (insert-history file-id "snapshot" 2)
        index   (fn [id]
                  (:indexed (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id id})))
        lookup  (fn [id]
                  (some-> (th/db-get :file-data-refs {:file-id file-id :file-data-id id})
                          (update-vals #(if (db/pgarray? %) (db/decode-pgarray % #{}) %))))
        publish refs/publish]
    (t/is (true? (index (:id indexed))))
    (let [before (lookup (:id indexed))]
      (with-redefs [refs/publish (fn [cfg source internals]
                                   ;; Publish the already-read index result after
                                   ;; a separate offload transaction changed the tuple.
                                   (t/is (= 2 (:offloaded (run-history file-id))))
                                   (publish cfg source internals))]
        (t/is (false? (index (:id pending)))))
      (t/is (= before (lookup (:id indexed))))
      (t/is (nil? (lookup (:id pending))))
      (t/is (= {:scheduled 1} (th/run-task! :file-data-refs-scheduler {})))
      (t/is (true? (index (:id pending))))
      (t/is (= "storage" (:backend (payload file-id (:id pending))))))))

(t/deftest an-upload-error-does-not-prevent-a-later-row-from-moving
  (let [file-id (:id (create-file))
        failed  (insert-history file-id "revision" 1 :created-at (ct/in-past "3h"))
        next    (insert-history file-id "snapshot" 2)
        upload  fdata/upload-file-data
        counts  (atom [])]
    (with-redefs [fdata/upload-file-data (fn [cfg {:keys [id] :as row}]
                                           (if (= id (:id failed))
                                             (throw (ex-info "test upload failed" {}))
                                             (upload cfg row)))
                  metrics/record-offload-rows (fn [_ type n] (swap! counts conj [type n]))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"test upload failed"
                              (run-history file-id))))
    (t/is (= [["snapshot" 1]] @counts))
    (t/is (= "db" (:backend (payload file-id (:id failed)))))
    (t/is (= "storage" (:backend (payload file-id (:id next)))))))

(t/deftest an-attachment-error-rolls-back-only-that-row
  (let [file-id (:id (create-file))
        failed  (insert-history file-id "revision" 1 :created-at (ct/in-past "3h"))
        next    (insert-history file-id "snapshot" 2)
        attach  fdata/attach-offload
        counts  (atom [])]
    (with-redefs [fdata/attach-offload (fn [cfg {:keys [id] :as row} & opts]
                                         (let [attached? (apply attach cfg row opts)]
                                           (when (= id (:id failed))
                                             (t/is attached?)
                                             (throw (ex-info "test publication failed" {})))
                                           attached?))
                  metrics/record-offload-rows (fn [_ type n] (swap! counts conj [type n]))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"test publication failed"
                              (run-history file-id))))
    (t/is (= [["snapshot" 1]] @counts))
    (let [row (payload file-id (:id failed))]
      (t/is (= "db" (:backend row)))
      (t/is (= (vec (:data failed)) (vec (:data row)))))
    (t/is (= "storage" (:backend (payload file-id (:id next)))))))

(t/deftest a-wrapped-interruption-stops-staging-and-does-not-publish
  (let [file-id (:id (create-file))
        first   (insert-history file-id "snapshot" 1 :created-at (ct/in-past "4h"))
        second  (insert-history file-id "revision" 2 :created-at (ct/in-past "3h"))
        third   (insert-history file-id "revision" 3)
        upload  fdata/upload-file-data
        seen    (atom [])]
    (with-redefs [fdata/upload-file-data (fn [cfg {:keys [id] :as row}]
                                           (swap! seen conj id)
                                           (if (= id (:id second))
                                             (throw (SQLException. "test connection interrupted"
                                                                   (InterruptedException.)))
                                             (upload cfg row)))]
      (t/is (thrown? InterruptedException (run-history file-id))))
    (t/is (= [(:id first) (:id second)] @seen))
    (doseq [row [first second third]]
      (t/is (= "db" (:backend (payload file-id (:id row))))))))

(t/deftest a-job-that-loses-its-lease-cannot-publish-an-upload
  (let [file-id (:id (create-file))
        row     (insert-history file-id "revision" 1)
        upload  fdata/upload-file-data
        job-id  (jobs/submit th/*system* {::jobs/name :offload-file-data-history
                                          ::jobs/params {:file-id file-id}})
        counts  (atom [])]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (with-redefs [fdata/upload-file-data
                    (fn [cfg source]
                      (let [object-id (upload cfg source)]
                        (th/expire-job-attempt job-id)
                        object-id))
                    metrics/record-offload-rows (fn [_ type n] (swap! counts conj [type n]))]
        (t/is (= "interrupted" (:status (th/execute-job th/*system* {:id job-id}))))))
    (t/is (empty? @counts))
    (t/is (= "db" (:backend (payload file-id (:id row)))))))
