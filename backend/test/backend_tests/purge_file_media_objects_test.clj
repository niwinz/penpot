;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.purge-file-media-objects-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-media-gc :as media-gc]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.tasks.purge-file-media-objects :as purge]
   [app.tasks.purge-storage :as purge-storage]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset th/clean-storage)

(defn- create-file
  [profile n]
  (:id (th/create-file* n {:profile-id (:id profile)
                           :project-id (:default-project-id profile)})))

(defn- create-object
  [bucket]
  (:id (sto/put-object! (::sto/storage th/*system*)
                        {::sto/content (sto/content (str (uuid/next)))
                         :content-type "application/octet-stream"
                         :bucket bucket})))

(defn- create-media
  [file-id media-id thumbnail-id deadline]
  (let [{:keys [id]} (th/create-file-media-object* {:file-id file-id :media-id media-id})]
    (th/db-update! :file-media-object
                   {:thumbnail-id thumbnail-id :deleted-at deadline}
                   {:id id})
    id))

(defn- get-media
  [id]
  (th/db-get :file-media-object {:id id} {::db/remove-deleted false}))

(defn- get-touched-at
  [id]
  (:touched-at (th/db-get :storage-object {:id id} {::db/remove-deleted false})))

(defn- submit-purge
  [params]
  (jobs/submit th/*system* {::jobs/name :purge-file-media-objects
                            ::jobs/queue :cron
                            ::jobs/params params}))

(defn- publish-main-media
  [file-id media-id]
  (let [key  {:file-id file-id :id file-id}
        data (blob/decode (:data (th/db-get :file-data key)))]
    (th/db-update! :file-data {:data (blob/encode (assoc data :media {media-id {}}))} key)))

(defn- sweep-result
  [processed examined & {:as outcomes}]
  (merge {:processed processed :examined examined :path-skipped 0 :row-skipped 0 :batch-deferred 0}
         outcomes))

(t/deftest a-claimed-sweep-consumes-old-and-new-deadlines-with-marking-off
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        blob-id (create-object "file-media-object")
        due     (ct/in-past "1h")
        old     (ct/in-past "72h")
        legacy  (vec (repeatedly 3 #(create-media file-id blob-id nil due)))
        unused  (create-media file-id blob-id nil nil)]
    (th/db-update! :file {:modified-at old} {:id file-id})
    (th/db-update! :file-media-object {:created-at old} {:id unused})
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "media" :next-attempt-at old})
    ;; The initial base revision and its snapshot both need media coverage.
    (doseq [{:keys [id]} (th/db-query :file-change {:file-id file-id})]
      (t/is (true? (:indexed (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id id})))))
    (t/is (= 1 (:marked (th/run-task! :file-media-gc {:file-id file-id}))))
    (t/is (some? (:deleted-at (get-media unused))))
    (create-file profile 2)
    (let [future-id (create-media file-id blob-id nil (ct/in-future "1h"))
          job-id    (submit-purge {:chunk-size 1})]
      (binding [cf/flags (disj cf/flags :file-media-gc :file-media-gc-mark)]
        (with-redefs [media-gc/read-main (fn [& _] (throw (AssertionError. "purge opened main")))
                      media-gc/get-historical-uses (fn [& _] (throw (AssertionError. "purge read history")))]
          (let [{:keys [status result]} (th/execute-job th/*system* {:id job-id})]
            (t/is (= "completed" status))
            (t/is (= (sweep-result 4 4) result)))))
      (t/is (every? (comp nil? get-media) (conj legacy unused)))
      (t/is (some? (get-media future-id)))
      (t/is (= [job-id] (mapv :id (th/db-exec! ["SELECT id FROM job"])))))))

(t/deftest file-assets-gc-purges-both-thumbnail-types-but-no-media
  (let [file-id   (create-file (th/create-profile* 1) 1)
        due       (ct/in-past "1h")
        media-id  (create-object "file-media-object")
        thumb-id  (create-object "file-thumbnail")
        object-id (create-object "file-object-thumbnail")
        marked    (create-media file-id media-id nil due)
        file-key  {:file-id file-id :revn 1}
        shape-key {:file-id file-id :object-id "frame-1"}]
    (th/db-insert! :file-thumbnail (assoc file-key :media-id thumb-id :deleted-at due))
    (th/db-insert! :file-tagged-object-thumbnail (assoc shape-key :media-id object-id :deleted-at due))
    (t/is (= {:processed 2} (th/run-task! :file-assets-gc)))
    (t/is (nil? (th/db-get :file-thumbnail file-key {::db/remove-deleted false})))
    (t/is (nil? (th/db-get :file-tagged-object-thumbnail shape-key {::db/remove-deleted false})))
    (t/is (some? (get-touched-at thumb-id)))
    (t/is (some? (get-touched-at object-id)))
    (t/is (some? (get-media marked)))
    (t/is (nil? (get-touched-at media-id)))))

(t/deftest a-failed-batch-rolls-back-and-later-batches-still-commit
  (let [file-id (create-file (th/create-profile* 1) 1)
        base-id (create-object "file-media-object")
        failed  (create-object "file-media-object")
        first   (create-media file-id base-id nil (ct/in-past "3h"))
        middle  (create-media file-id failed nil (ct/in-past "2h"))
        last    (create-media file-id base-id nil (ct/in-past "1h"))
        job-id  (submit-purge {:chunk-size 1})
        touch   purge-storage/touch-released]
    (with-redefs [purge-storage/touch-released
                  (fn [cfg ids]
                    (touch cfg ids)
                    (when (contains? ids failed)
                      (throw (ex-info "storage touch failed" {}))))]
      (let [{:keys [status result]} (th/execute-job th/*system* {:id job-id})]
        (t/is (= "completed" status))
        (t/is (= (sweep-result 2 3 :batch-deferred 1) result))))
    (t/is (nil? (get-media first)))
    (t/is (some? (get-media middle)))
    (t/is (nil? (get-media last)))
    (t/is (nil? (get-touched-at failed)))
    (t/is (= (sweep-result 1 1) (th/run-task! :purge-file-media-objects)))
    (t/is (nil? (get-media middle)))
    (t/is (some? (get-touched-at failed)))))

(t/deftest losing-the-attempt-between-batches-leaves-the-next-batch-unchanged
  (let [file-id (create-file (th/create-profile* 1) 1)
        first   (create-media file-id (create-object "file-media-object") nil (ct/in-past "2h"))
        blob-id (create-object "file-media-object")
        second  (create-media file-id blob-id nil (ct/in-past "1h"))
        params  {:chunk-size 1}
        job-id  (submit-purge params)
        touch   purge-storage/touch-released]
    (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
    ;; Disable the advisory heartbeat so only the write fence can stop the batch.
    (with-redefs [jobs/heartbeat (constantly nil)
                  purge-storage/touch-released
                  (fn [cfg ids]
                    (touch cfg ids)
                    (db/after-commit #(th/expire-job-attempt job-id)))]
      (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
        (t/is (= :job-interrupted (:code (ex-data failure))))))
    (t/is (nil? (get-media first)))
    (t/is (some? (get-media second)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest an-interrupted-batch-does-not-continue-the-sweep
  (let [file-id (create-file (th/create-profile* 1) 1)
        blob-id (create-object "file-media-object")
        first   (create-media file-id blob-id nil (ct/in-past "2h"))
        second  (create-media file-id blob-id nil (ct/in-past "1h"))
        stops   (InterruptedException. "stop purge")]
    (with-redefs [purge-storage/touch-released (fn [_ _] (throw stops))]
      (t/is (identical? stops (ex/try! (th/run-task! :purge-file-media-objects {:chunk-size 1})))))
    (t/is (some? (get-media first)))
    (t/is (some? (get-media second)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest different-media-ids-sharing-both-blobs-do-not-block-purge
  (let [file-id  (create-file (th/create-profile* 1) 1)
        blob-id  (create-object "file-media-object")
        thumb-id (create-object "file-media-object")
        marked   (create-media file-id blob-id thumb-id (ct/in-past "1h"))
        sibling  (create-media file-id blob-id thumb-id nil)]
    (publish-main-media file-id sibling)
    (t/is (= (sweep-result 1 1) (th/run-task! :purge-file-media-objects)))
    (t/is (not= marked sibling))
    (t/is (nil? (get-media marked)))
    (t/is (some? (get-media sibling)))
    (t/is (some? (get-touched-at blob-id)))
    (t/is (some? (get-touched-at thumb-id)))
    (th/run-task! :storage-gc-touched {:skip-delay true})
    (let [storage (::sto/storage th/*system*)
          media   (sto/get-object storage blob-id)
          thumb   (sto/get-object storage thumb-id)]
      (t/is (some? media))
      (t/is (some? thumb))
      (when (and media thumb)
        (t/is (bytes? (sto/get-object-bytes storage media)))
        (t/is (bytes? (sto/get-object-bytes storage thumb)))))))

(t/deftest empty-sweep-reports-zero-examined
  (let [job-id (submit-purge {})]
    (t/is (= (sweep-result 0 0) (:result (th/execute-job th/*system* {:id job-id}))))))

(t/deftest a-path-trashed-after-discovery-protects-due-media
  (let [file-id     (create-file (th/create-profile* 1) 1)
        blob-id     (create-object "file-media-object")
        marked      (create-media file-id blob-id nil (ct/in-past "1h"))
        purge-batch @#'purge/purge-batch
        job-id      (submit-purge {})]
    (with-redefs-fn {#'purge/purge-batch
                     (fn [cfg cutoff rows]
                       (th/db-update! :file {:deleted-at (ct/in-future "1h")} {:id file-id})
                       (purge-batch cfg cutoff rows))}
      #(t/is (= (sweep-result 0 1 :path-skipped 1)
                (:result (th/execute-job th/*system* {:id job-id})))))
    (t/is (some? (get-media marked)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest a-deadline-moved-after-discovery-no-longer-qualifies
  (let [file-id     (create-file (th/create-profile* 1) 1)
        blob-id     (create-object "file-media-object")
        marked      (create-media file-id blob-id nil (ct/in-past "1h"))
        purge-batch @#'purge/purge-batch]
    (with-redefs-fn {#'purge/purge-batch
                     (fn [cfg cutoff rows]
                       (th/db-update! :file-media-object {:deleted-at (ct/in-future "1h")} {:id marked})
                       (purge-batch cfg cutoff rows))}
      #(t/is (= (sweep-result 0 1 :row-skipped 1) (th/run-task! :purge-file-media-objects))))
    (t/is (some? (get-media marked)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest a-media-row-locked-after-discovery-is-skipped
  (let [file-id     (create-file (th/create-profile* 1) 1)
        blob-id     (create-object "file-media-object")
        marked      (create-media file-id blob-id nil (ct/in-past "1h"))
        purge-batch @#'purge/purge-batch]
    (with-redefs-fn {#'purge/purge-batch
                     (fn [cfg cutoff rows]
                       (db/transact! th/*pool*
                                     (fn [conn]
                                       (db/exec-one! conn ["SELECT id FROM file_media_object WHERE id = ? FOR UPDATE" marked])
                                       (purge-batch cfg cutoff rows))))}
      #(t/is (= (sweep-result 0 1 :row-skipped 1) (th/run-task! :purge-file-media-objects))))
    (t/is (some? (get-media marked)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest whole-file-purge-can-win-without-a-second-touch
  (let [file-id     (create-file (th/create-profile* 1) 1)
        blob-id     (create-object "file-media-object")
        due         (ct/in-past "1h")
        marked      (create-media file-id blob-id nil due)
        purge-batch @#'purge/purge-batch
        touch       purge-storage/touch-released
        calls       (atom [])]
    (with-redefs-fn {#'purge/purge-batch
                     (fn [cfg cutoff rows]
                       (th/db-update! :file {:deleted-at due} {:id file-id})
                       (t/is (= {:deleted true} (:result (th/run-file-purge file-id))))
                       (purge-batch cfg cutoff rows))
                     #'purge-storage/touch-released
                     (fn [cfg ids]
                       (swap! calls conj ids)
                       (touch cfg ids))}
      #(t/is (= (sweep-result 0 1 :path-skipped 1) (th/run-task! :purge-file-media-objects))))
    (t/is (nil? (get-media marked)))
    (t/is (= [#{blob-id}] (mapv set @calls)))))
