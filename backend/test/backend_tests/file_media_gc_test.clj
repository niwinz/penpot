;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-gc-test
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.types.shape :as cts]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-change-media-refs :as media-refs]
   [app.features.file-gc-pending :as pending]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [app.tasks.file-media-gc :as marker]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t])
  (:import java.sql.SQLException))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n profile]
  (let [file-id (:id (th/create-file* n {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        old     (ct/in-past "72h")]
    (th/db-update! :file {:modified-at old} {:id file-id})
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "media" :next-attempt-at old})
    file-id))

(defn- insert-media
  [file-id]
  (let [object-id (uuid/next)
        old       (ct/in-past "72h")]
    (th/db-insert! :storage-object {:id object-id :size 1 :backend "test"})
    (let [row (th/create-file-media-object* {:file-id file-id :media-id object-id :mtype "image/png"})]
      (th/db-update! :file-media-object {:created-at old} {:id (:id row)})
      (:id row))))

(defn- get-media
  [id]
  (th/db-get :file-media-object {:id id} {::db/remove-deleted false}))

(defn- get-pending
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "media"}))

(defn- mark
  [file-id]
  (binding [cf/flags (-> cf/flags (disj :feature-fdata-pointer-map) (conj :file-media-gc :file-media-gc-mark))]
    (th/run-task! :file-media-gc {:file-id file-id})))

(defn- insert-revision
  [file-id media-id]
  (let [revision (uuid/next)
        commit   {:id (uuid/next) :tags [] :redo-changes [{:type :add-media :object {:id media-id}}]}]
    (th/db-insert! :file-data {:file-id file-id :id revision :type "revision" :backend "db"
                               :data (blob/encode {:commits [commit]})})
    revision))

(t/deftest marks-old-media-but-keeps-a-recent-clone-in-an-idle-file
  (let [file-id (create-file 1 (th/create-profile* 1))
        old     (insert-media file-id)
        fresh   (insert-media file-id)]
    (th/db-update! :file-media-object {:created-at (ct/now)} {:id fresh})
    (t/is (= {:status "checked" :candidates 1 :marked 1} (mark file-id)))
    (t/is (some? (:deleted-at (get-media old))))
    (t/is (nil? (:deleted-at (get-media fresh))))
    (t/is (ct/is-after? (:next-attempt-at (get-pending file-id)) (ct/now)))))

(t/deftest diagnosis-leaves-an-unused-object-and-its-pending-check-untouched
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        pending (get-pending file-id)]
    (binding [cf/flags (-> cf/flags (disj :file-media-gc-mark) (conj :file-media-gc))]
      (t/is (= {:status "diagnostic" :candidates 1 :marked 0}
               (th/run-task! :file-media-gc {:file-id file-id}))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= pending (get-pending file-id)))))

(t/deftest a-second-file-in-trash-prevents-proving-local-media-scope
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)
        other   (create-file 2 profile)
        id      (insert-media file-id)]
    (th/db-update! :file {:deleted-at (ct/now)} {:id other})
    (t/is (= "unverified-scope" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))))

(t/deftest a-main-rewrite-at-the-same-revision-does-not-authorize-marks
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        read    media/read-main]
    (with-redefs [media/read-main (fn [cfg id]
                                    (let [source (read cfg id)]
                                      (th/db-exec-one! ["UPDATE file_data SET data = data WHERE file_id = ? AND id = ?" id id])
                                      source))]
      (t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))
    (t/is (= 1 (:marked (mark file-id))))))

(t/deftest history-protects-the-exact-media-id
  (let [file-id  (create-file 1 (th/create-profile* 1))
        used     (insert-media file-id)
        unused   (insert-media file-id)
        revision (insert-revision file-id used)]
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media unused))))
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id revision})
    (t/is (= 1 (:marked (mark file-id))))
    (t/is (nil? (:deleted-at (get-media used))))
    (t/is (some? (:deleted-at (get-media unused))))
    (t/is (nil? (get-pending file-id)))))

(t/deftest a-foreign-historical-use-keeps-the-original-id
  (let [profile  (th/create-profile* 1)
        owner    (create-file 1 profile)
        other    (create-file 2 profile)
        id       (insert-media owner)
        revision (insert-revision other id)]
    (th/run-task! :index-file-data-refs {:file-id other :file-data-id revision})
    (t/is (= {:complete true :used #{id}}
             (db/run! th/*system* media/get-historical-uses [id])))))

(t/deftest an-undated-revision-without-its-payload-keeps-the-check-pending
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        revision (:id (th/db-insert! :file-change {:file-id file-id :kind 2 :revn 1}))]
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))
    (th/db-update! :file-change {:deleted-at (ct/in-future "1h")} {:file-id file-id :id revision})
    (t/is (= 1 (:marked (mark file-id))))))

(t/deftest marking-does-not-commit-after-its-attempt-aborts
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        params  {:file-id file-id}
        job-id  (jobs/submit th/*system* {::jobs/name :file-media-gc ::jobs/params params})
        read    media/read-main]
    (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
    (binding [cf/flags (conj cf/flags :file-media-gc :file-media-gc-mark)]
      (with-redefs [media/read-main (fn [cfg id]
                                      (let [source (read cfg id)]
                                        (th/db-update! :job {:status "aborted"} {:id job-id})
                                        source))]
        (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
          (t/is (= :interrupt (:type (ex-data failure)))))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))))

(defn- insert-ordered-media
  [file-id n]
  (sort-by str (repeatedly n #(insert-media file-id))))

(defn- write-main
  [file-id data]
  (th/db-update! :file-data {:data (blob/encode data) :backend "db" :storage-object-id nil}
                 {:file-id file-id :id file-id}))

(defn- get-progress
  [file-id]
  (select-keys (get-pending file-id)
               [:media-after-id :media-main-xid :media-main-tid
                :media-age-cutoff :media-clean-delay :media-young-deadline]))

(defn- probe-insert-lock
  []
  (try
    (db/tx-run! th/*system* (fn [cfg] (db/exec-one! cfg ["LOCK TABLE file IN ROW EXCLUSIVE MODE NOWAIT"])))
    nil
    (catch SQLException cause
      (.getSQLState cause))))

(t/deftest rechecks-the-scope-after-the-second-file-commits
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)
        id      (insert-media file-id)
        check   (get-pending file-id)
        probe   media/sole-file?
        probes  (atom 0)]
    (with-redefs [media/sole-file? (fn [cfg id]
                                     (let [sole (probe cfg id)]
                                       ;; The second probe has read, but the write transaction has not started.
                                       (when (and (not (db/connection? cfg))
                                                  (= 2 (swap! probes inc)))
                                         (create-file 2 profile))
                                       sole))]
      (t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (= 2 @probes))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(t/deftest the-locked-proof-excludes-another-file-insert-until-commit
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        proof   media/get-historical-uses]
    (with-redefs [media/get-historical-uses (fn [cfg ids]
                                              (t/is (= "55P03" (probe-insert-lock)))
                                              (proof cfg ids))]
      (t/is (= 1 (:marked (mark file-id)))))
    (t/is (some? (:deleted-at (get-media id))))
    (t/is (nil? (probe-insert-lock)))))

(t/deftest a-new-media-signal-with-the-same-due-date-supersedes-an-observed-check
  (let [file-id     (create-file 1 (th/create-profile* 1))
        [young old] (insert-ordered-media file-id 2)
        due         (ct/in-past "1h")
        read        media/read-main]
    (th/db-update! :file-media-object {:created-at (ct/now)} {:id young})
    (th/db-update! :file-gc-pending {:next-attempt-at due} {:file-id file-id :gc "media"})
    (with-redefs-fn
      {#'marker/mark-limit 1}
      (fn []
        (t/is (= "more" (:status (mark file-id))))
        (t/is (every? some? (vals (get-progress file-id))))
        (let [previous-due (:next-attempt-at (get-pending file-id))]
          (with-redefs [media/read-main (fn [cfg id]
                                          (let [source (read cfg id)]
                                            (db/tx-run! th/*system* pending/register-media id)
                                            source))]
            (t/is (= "superseded" (:status (mark file-id)))))
          (t/is (= previous-due (:next-attempt-at (get-pending file-id))))
          (t/is (every? nil? (vals (get-progress file-id)))))))
    (t/is (nil? (:deleted-at (get-media old))))))

(t/deftest a-full-page-of-used-and-dated-rows-advances-by-the-last-raw-id
  (let [file-id (create-file 1 (th/create-profile* 1))
        [live historical dated & unused] (insert-ordered-media file-id 6)
        revision (insert-revision file-id historical)]
    (write-main file-id {:pages-index {} :media {live {:id live}}})
    (th/db-update! :file-media-object {:deleted-at (ct/in-past "1h")} {:id dated})
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id revision})
    (let [date (:deleted-at (get-media dated))]
      (with-redefs-fn
        {#'marker/mark-limit 3}
        (fn []
          (t/is (= {:status "more" :candidates 0 :marked 0} (mark file-id)))
          (t/is (= dated (:media-after-id (get-pending file-id))))
          (t/is (every? #(nil? (:deleted-at (get-media %))) unused))
          (t/is (= {:status "more" :candidates 3 :marked 3} (mark file-id)))
          (t/is (= (last unused) (:media-after-id (get-pending file-id))))
          (t/is (= {:status "checked" :candidates 0 :marked 0} (mark file-id)))))
      (t/is (nil? (:deleted-at (get-media live))))
      (t/is (nil? (:deleted-at (get-media historical))))
      (t/is (= date (:deleted-at (get-media dated))))
      (t/is (every? #(some? (:deleted-at (get-media %))) unused))
      (t/is (nil? (get-pending file-id))))))

(t/deftest the-last-page-keeps-the-earliest-young-deadline-from-an-earlier-page
  (let [file-id (create-file 1 (th/create-profile* 1))
        [young old later] (insert-ordered-media file-id 3)
        now     (th/get-db-time)
        created (ct/minus now (ct/duration "47h"))
        delay   (ct/duration "48h")]
    (th/db-update! :file-media-object {:created-at created} {:id young})
    (th/db-update! :file-media-object {:created-at now} {:id later})
    (with-redefs-fn
      {#'marker/mark-limit 2 #'cf/get-file-clean-delay (constantly delay)}
      (fn []
        (binding [ct/*clock* (ct/fixed-clock now)]
          (t/is (= {:status "more" :candidates 1 :marked 1} (mark file-id))))
        (t/is (= old (:media-after-id (get-pending file-id))))
        (binding [ct/*clock* (ct/fixed-clock (ct/plus now (ct/duration "72h")))]
          (t/is (= {:status "checked" :candidates 0 :marked 0} (mark file-id))))))
    (t/is (some? (:deleted-at (get-media old))))
    (t/is (nil? (:deleted-at (get-media young))))
    (t/is (nil? (:deleted-at (get-media later))))
    (t/is (= (ct/plus created delay) (:next-attempt-at (get-pending file-id))))
    (t/is (every? nil? (vals (get-progress file-id))))))

(t/deftest rewriting-main-at-the-same-revision-restarts-before-the-old-cursor
  (let [file-id (create-file 1 (th/create-profile* 1))
        [first-id second-id] (insert-ordered-media file-id 2)
        revn    (:revn (th/db-get :file {:id file-id}))]
    (write-main file-id {:pages-index {} :media {first-id {:id first-id}}})
    (with-redefs-fn
      {#'marker/mark-limit 1}
      (fn []
        (t/is (= {:status "more" :candidates 0 :marked 0} (mark file-id)))
        (t/is (= first-id (:media-after-id (get-pending file-id))))
        (write-main file-id {:pages-index {}})
        (t/is (= revn (:revn (th/db-get :file {:id file-id}))))
        (t/is (= {:status "more" :candidates 1 :marked 1} (mark file-id)))
        (t/is (some? (:deleted-at (get-media first-id))))
        (t/is (nil? (:deleted-at (get-media second-id))))))))

(t/deftest a-different-clean-delay-restarts-with-a-fresh-cutoff
  (let [file-id (create-file 1 (th/create-profile* 1))
        [first-id second-id] (insert-ordered-media file-id 2)]
    (th/db-update! :file-media-object {:created-at (ct/in-past "36h")} {:id first-id})
    (with-redefs-fn
      {#'marker/mark-limit 1}
      (fn []
        (with-redefs [cf/get-file-clean-delay (constantly (ct/duration "48h"))]
          (t/is (= {:status "more" :candidates 0 :marked 0} (mark file-id))))
        (t/is (some? (:media-young-deadline (get-pending file-id))))
        (with-redefs [cf/get-file-clean-delay (constantly (ct/duration "24h"))]
          (t/is (= {:status "more" :candidates 1 :marked 1} (mark file-id))))
        (t/is (nil? (:media-young-deadline (get-pending file-id))))
        (t/is (some? (:deleted-at (get-media first-id))))
        (t/is (nil? (:deleted-at (get-media second-id))))))))

(t/deftest a-later-page-needs-current-history-coverage
  (let [file-id (create-file 1 (th/create-profile* 1))
        [first-id second-id] (insert-ordered-media file-id 2)]
    (with-redefs-fn
      {#'marker/mark-limit 1}
      (fn []
        (t/is (= 1 (:marked (mark file-id))))
        (t/is (= first-id (:media-after-id (get-pending file-id))))
        (let [check    (get-pending file-id)
              revision (insert-revision file-id second-id)]
          (t/is (= "incomplete-history" (:status (mark file-id))))
          (t/is (= check (get-pending file-id)))
          (t/is (nil? (:deleted-at (get-media second-id))))
          (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id revision})
          (t/is (= {:status "more" :candidates 0 :marked 0} (mark file-id)))
          (t/is (= second-id (:media-after-id (get-pending file-id))))
          (t/is (= "checked" (:status (mark file-id))))
          (t/is (nil? (get-pending file-id)))
          (t/is (nil? (:deleted-at (get-media second-id)))))))))

(t/deftest diagnostics-do-not-consume-a-page-needed-by-marking
  (let [file-id (create-file 1 (th/create-profile* 1))
        [first-id second-id] (insert-ordered-media file-id 2)]
    (with-redefs-fn
      {#'marker/mark-limit 1}
      (fn []
        (t/is (= 1 (:marked (mark file-id))))
        (t/is (= first-id (:media-after-id (get-pending file-id))))
        (let [check (get-pending file-id)]
          (binding [cf/flags (-> cf/flags (disj :file-media-gc-mark) (conj :file-media-gc))]
            (t/is (= {:status "diagnostic" :candidates 1 :marked 0}
                     (th/run-task! :file-media-gc {:file-id file-id}))))
          (t/is (= check (get-pending file-id)))
          (t/is (nil? (:deleted-at (get-media second-id))))
          (t/is (= 1 (:marked (mark file-id))))
          (t/is (some? (:deleted-at (get-media second-id)))))))))

(t/deftest a-rolled-back-page-keeps-the-previous-cursor-and-young-deadline
  (let [file-id (create-file 1 (th/create-profile* 1))
        [young old] (insert-ordered-media file-id 2)
        update  db/update!]
    (th/db-update! :file-media-object {:created-at (ct/now)} {:id young})
    (with-redefs-fn
      {#'marker/mark-limit 1}
      (fn []
        (t/is (= "more" (:status (mark file-id))))
        (let [check (get-pending file-id)]
          (t/is (= young (:media-after-id check)))
          (t/is (some? (:media-young-deadline check)))
          (with-redefs [db/update! (fn [cfg table params where & opts]
                                     (let [result (apply update cfg table params where opts)]
                                       (when (= :file-gc-pending table)
                                         (throw (ex-info "page rollback" {})))
                                       result))]
            (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"page rollback" (mark file-id))))
          (t/is (= check (get-pending file-id)))
          (t/is (nil? (:deleted-at (get-media old))))
          (t/is (= 1 (:marked (mark file-id)))))))))

(t/deftest a-missing-main-fragment-cannot-authorize-a-mark
  (let [file-id (create-file 1 (th/create-profile* 1))
        unused  (insert-media file-id)
        page-id (uuid/next)
        check   (get-pending file-id)]
    (write-main file-id {:pages-index {page-id (th/fragment-pointer file-id (uuid/next) page-id)}})
    (let [failure (ex/try! (mark file-id))]
      (t/is (= :fragment-not-found (:code (ex-data failure)))))
    (t/is (nil? (:deleted-at (get-media unused))))
    (t/is (= check (get-pending file-id)))))

(def ^:private legacy-fill-migration "0013-clear-invalid-strokes-and-fills")

(defn- legacy-fills
  [id]
  [{:fills [{:fill-image {:id id :width 1 :height 1 :mtype "image/png"}}]}])

(defn- get-payload-version
  [file-id id]
  (th/db-exec-one! ["SELECT xmin::text AS row_xid, ctid::text AS row_tid
                      FROM file_data WHERE file_id = ? AND id = ?" file-id id]))

(t/deftest legacy-fills-in-main-keep-their-media-without-rewriting-the-source
  (let [file-id       (create-file 1 (th/create-profile* 1))
        shape-media   (insert-media file-id)
        glyph-media   (insert-media file-id)
        text-media    (insert-media file-id)
        unused        (insert-media file-id)
        {:keys [data]} (bfc/get-file th/*system* file-id :migrate? false :realize? true)
        page-id       (first (:pages data))
        shape-id      (uuid/next)
        path          [:pages-index page-id :objects shape-id]
        text-node     {:text "Image" :fills (legacy-fills text-media)}
        paragraph     {:type "paragraph" :children [text-node]}
        paragraph-set {:type "paragraph-set" :children [paragraph]}
        shape         (-> (cts/setup-shape {:type :text :id shape-id})
                          (assoc :fills (legacy-fills shape-media)
                                 :position-data [{:x 0 :y 0 :width 1 :height 1
                                                  :fills (legacy-fills glyph-media)}]
                                 :content {:type "root" :children [paragraph-set]}))
        data          (-> data
                          (assoc-in path shape)
                          (update-in [:pages-index page-id :objects uuid/zero :shapes] conj shape-id))
        migration     {:file-id file-id :name legacy-fill-migration}]
    (th/db-delete! :file-migration migration)
    (th/db-update! :file-data {:data (blob/encode data) :backend "db" :storage-object-id nil}
                   {:file-id file-id :id file-id})
    (let [version    (get-payload-version file-id file-id)
          migrated   (bfc/get-file th/*system* file-id :read-only? true :realize? true)
          read-shape (get-in (:data migrated) path)]
      (t/is (= shape-media (get-in read-shape [:fills 0 :fill-image :id])))
      (t/is (= glyph-media (get-in read-shape [:position-data 0 :fills 0 :fill-image :id])))
      (t/is (= text-media (get-in read-shape [:content :children 0 :children 0 :children 0 :fills 0 :fill-image :id])))
      (t/is (= version (get-payload-version file-id file-id)))
      (mark file-id)
      (t/is (nil? (:deleted-at (get-media shape-media))))
      (t/is (nil? (:deleted-at (get-media glyph-media))))
      (t/is (nil? (:deleted-at (get-media text-media))))
      (t/is (some? (:deleted-at (get-media unused))))
      (t/is (= version (get-payload-version file-id file-id)))
      (t/is (nil? (th/db-get :file-migration migration {::db/throw-if-not-exists false}))))))

(t/deftest an-indexed-legacy-fill-in-a-retained-snapshot-keeps-its-media
  (let [profile   (th/create-profile* 1)
        file-id   (create-file 1 profile)
        used      (insert-media file-id)
        unused    (insert-media file-id)
        snap-id   (uuid/next)
        component (uuid/next)
        shape-id  (uuid/next)
        path      [:components component :objects shape-id]
        {:keys [data version migrations]}
        (bfc/get-file th/*system* file-id :migrate? false :realize? true)
        page-id   (first (:pages data))
        shape     (assoc (cts/setup-shape {:type :rect :id shape-id})
                         :fills (legacy-fills used))
        payload   (assoc-in data [:components component]
                            {:id component :name "Component" :path ""
                             :main-instance-id shape-id :main-instance-page page-id
                             :objects {shape-id shape}})
        key       {:file-id file-id :id snap-id}]
    (db/run! th/*system*
             (fn [{:keys [::db/conn]}]
               (db/insert! conn :file-change
                           (assoc key :kind 1 :created-by "user" :version version
                                  :migrations (db/create-array conn "text" (disj migrations legacy-fill-migration))))))
    (th/db-insert! :file-data (assoc key :type "snapshot" :backend "db" :data (blob/encode payload)))
    (let [version (get-payload-version file-id snap-id)
          preview (th/command! {::th/type :get-file-snapshot
                                :app.rpc/profile-id (:id profile)
                                :file-id file-id :id snap-id})
          data    (get-in preview [:result :data])]
      (t/is (nil? (:error preview)))
      (t/is (= used (get-in data (conj path :fills 0 :fill-image :id))))
      (t/is (= version (get-payload-version file-id snap-id)))
      (t/is (true? (:indexed (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id snap-id}))))
      (let [coverage (th/db-get :file-data-refs {:file-id file-id :file-data-id snap-id})]
        (t/is (true? (:media-complete coverage)))
        (t/is (= [used] (db/pgarray->vector (:media-ids coverage)))))
      (mark file-id)
      (t/is (nil? (:deleted-at (get-media used))))
      (t/is (some? (:deleted-at (get-media unused))))
      (t/is (= version (get-payload-version file-id snap-id))))))

(t/deftest a-partial-snapshot-does-not-prove-media-is-unused
  (let [file-id (create-file 1 (th/create-profile* 1))
        unused  (insert-media file-id)
        snap-id (uuid/next)
        page-id (uuid/next)
        payload {:pages-index {page-id (th/fragment-pointer file-id (uuid/next) page-id)}}
        params  {:file-id file-id :file-data-id snap-id}]
    (th/db-insert! :file-change {:file-id file-id :id snap-id :kind 1 :created-by "user"})
    (th/db-insert! :file-data {:file-id file-id :id snap-id :type "snapshot" :backend "db"
                               :data (blob/encode payload)})
    (t/is (true? (:indexed (th/run-task! :index-file-data-refs params))))
    (t/is (false? (:media-complete (th/db-get :file-data-refs params))))
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media unused))))))

(t/deftest legacy-fill-extraction-does-not-follow-other-nested-layouts
  (let [fills   (legacy-fills (uuid/next))
        shapes  [{:fills (conj fills {:fill-color "#ffffff"})}
                 {:fills [{:fills fills}]}
                 {:type :rect :content {:type "root" :fills fills}}
                 {:type :text
                  :content {:type "root"
                            :plugin-data {:type "root" :fills fills}
                            :children [{:type "paragraph-set" :fills fills}]}}]
        objects (zipmap (repeatedly uuid/next) shapes)
        root    {:pages-index {(uuid/next) {:objects objects}}}]
    (t/is (= #{} (media-refs/get-snapshot-media-ids root identity)))))
