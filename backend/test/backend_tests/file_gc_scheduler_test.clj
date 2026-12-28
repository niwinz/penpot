;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-gc-scheduler-test
  (:require
   [app.common.time :as ct]
   [app.config :as cf]
   [app.jobs :as jobs]
   [app.tasks.file-gc :as fgc]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(t/deftest queued-file-gc-does-not-touch-the-file-or-schedule-offload-while-paused
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)})
        file-id (:id file)]
    (th/db-update! :file {:has-media-trimmed false} {:id file-id})
    (jobs/submit th/*system* {::jobs/name :file-gc
                              ::jobs/params {:file-id file-id :revn (:revn file)}})
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (th/run-pending-jobs))
    (t/is (false? (:has-media-trimmed (th/db-get :file {:id file-id}))))
    (t/is (empty? (th/db-query :job {:name "offload-file-data"})))))

(t/deftest explicit-file-gc-routes-offload-to-maintenance-when-requested
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)})]
    (binding [cf/flags (conj cf/flags :tiered-file-data-storage)]
      (t/is (true? (fgc/execute-file-gc th/*system* {:file-id (:id file) :revn (:revn file)}))))
    (let [[job] (th/db-query :job {:name "offload-file-data"})]
      (t/is (= "maintenance" (:queue job)))
      (t/is (= 10 (:priority job))))))

(defn- create-file
  [i profile]
  (:id (th/create-file* i {:profile-id (:id profile)
                           :project-id (:default-project-id profile)})))

(defn- get-media-checks
  []
  (th/db-exec! ["SELECT *, xmin::text AS row_xid, ctid::text AS row_tid
                   FROM file_gc_pending WHERE gc = 'media' ORDER BY file_id"]))

(t/deftest object-thumbnail-admission-is-independent-and-exclusive
  (let [profile (th/create-profile* 1)
        first-id (create-file 1 profile)
        second-id (create-file 2 profile)
        due (ct/in-past "1h")]
    (th/db-insert! :file-gc-pending {:file-id first-id :gc "object-thumbnail" :next-attempt-at due})
    (th/db-insert! :file-gc-pending {:file-id second-id :gc "object-thumbnail" :next-attempt-at due})
    (binding [cf/flags (disj cf/flags :file-media-gc :feature-fdata-pointer-map)]
      (th/run-task! :file-gc-scheduler)
      (th/run-task! :file-gc-scheduler))
    (let [jobs (th/db-query :job {:name "file-object-thumbnail-gc" :status "new"})]
      (t/is (= #{(str first-id) (str second-id)} (set (map :label jobs))))
      (t/is (every? :exclusive jobs))
      (t/is (= 2 (count (th/db-query :file-gc-pending {:gc "object-thumbnail"})))))))

(t/deftest thumbnail-admission-is-independent-and-retries-terminal-jobs
  (let [profile (th/create-profile* 1)
        due     (create-file 1 profile)
        future  (create-file 2 profile)
        trashed (create-file 3 profile)
        past    (ct/in-past "1h")]
    (th/db-update! :file {:deleted-at past} {:id trashed})
    (th/db-insert! :file-gc-pending {:file-id due :gc "file-thumbnail" :next-attempt-at past})
    (th/db-insert! :file-gc-pending {:file-id future :gc "file-thumbnail" :next-attempt-at (ct/in-future "1h")})
    (th/db-insert! :file-gc-pending {:file-id trashed :gc "file-thumbnail" :next-attempt-at past})
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map :file-media-gc)]
      (th/run-task! :file-gc-scheduler)
      (th/run-task! :file-gc-scheduler)
      (let [[job :as rows] (th/db-query :job {:name "file-thumbnail-gc"})]
        (t/is (= 1 (count rows)))
        (t/is (= (str due) (:label job)))
        (t/is (:exclusive job))
        (th/db-update! :job {:status "aborted"} {:id (:id job)}))
      (th/db-update! :file {:deleted-at nil} {:id trashed})
      (th/run-task! :file-gc-scheduler)
      (t/is (= #{(str due) (str trashed)}
               (into #{} (map :label) (th/db-query :job {:name "file-thumbnail-gc" :status "new"}))))
      (t/is (= 3 (count (th/db-query :file-gc-pending {:gc "file-thumbnail"})))))))

(t/deftest thumbnail-admission-defers-while-sole-owner-is-deleted
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)]
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "file-thumbnail"
                                     :next-attempt-at (ct/in-past "1h")})
    (th/db-update! :profile {:deleted-at (ct/in-future "1h")} {:id (:id profile)})
    (th/run-task! :file-gc-scheduler)
    (t/is (empty? (th/db-query :job {:name "file-thumbnail-gc"})))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"})))
    (th/db-update! :profile {:deleted-at nil} {:id (:id profile)})
    (th/run-task! :file-gc-scheduler)
    (t/is (= [(str file-id)] (mapv :label (th/db-query :job {:name "file-thumbnail-gc"}))))))

(t/deftest the-scheduler-admits-only-due-checks-and-retries-terminal-jobs
  (let [profile (th/create-profile* 1)
        due     (create-file 1 profile)
        future  (create-file 2 profile)
        trashed (create-file 3 profile)
        _       (create-file 4 profile)
        past    (ct/in-past "1h")]
    (th/db-update! :file {:deleted-at past} {:id trashed})
    (th/db-insert! :file-gc-pending {:file-id due :gc "fragments" :next-attempt-at past})
    (th/db-insert! :file-gc-pending {:file-id future :gc "fragments" :next-attempt-at (ct/in-future "1h")})
    (th/db-insert! :file-gc-pending {:file-id trashed :gc "fragments" :next-attempt-at past})
    (th/db-insert! :file-gc-pending {:file-id future :gc "other" :next-attempt-at past})
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (th/run-task! :file-gc-scheduler)
      (t/is (empty? (th/db-exec! ["SELECT id FROM job"]))))
    (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
      (th/run-task! :file-gc-scheduler {})
      (th/run-task! :file-gc-scheduler {})
      (let [[row :as queued] (th/db-exec! ["SELECT * FROM job"])]
        (t/is (= 1 (count queued)))
        (t/is (= "file-fragments-gc" (:name row)))
        (t/is (= {:file-id (str due)} (:params (jobs/get-job th/*system* (:id row)))))
        (t/is (:exclusive row))
        (th/db-update! :job {:status "aborted"} {:id (:id row)}))
      (th/run-task! :file-gc-scheduler {})
      (t/is (= #{"new" "aborted"} (into #{} (map :status) (th/db-exec! ["SELECT status FROM job"]))))
      (th/db-update! :file {:deleted-at nil} {:id trashed})
      (th/run-task! :file-gc-scheduler {})
      (t/is (= #{(str due) (str trashed)}
               (into #{} (map :label) (th/db-query :job {:status "new"}))))
      (t/is (= 4 (count (th/db-exec! ["SELECT file_id FROM file_gc_pending"])))))))

(t/deftest media-admission-does-not-require-pointer-maps
  (let [file-id (create-file 1 (th/create-profile* 1))
        due     (ct/in-past "1h")]
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "media" :next-attempt-at due})
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "fragments" :next-attempt-at due})
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map :file-media-gc)]
      (th/run-task! :file-gc-scheduler)
      (t/is (empty? (th/db-exec! ["SELECT id FROM job"])))
      (binding [cf/flags (conj cf/flags :file-media-gc)]
        (th/run-task! :file-gc-scheduler)
        (th/run-task! :file-gc-scheduler)))
    (let [[job :as jobs] (th/db-query :job {:status "new"})]
      (t/is (= 1 (count jobs)))
      (t/is (= "file-media-gc" (:name job)))
      (t/is (= {:file-id (str file-id)} (:params (jobs/get-job th/*system* (:id job)))))
      (t/is (:exclusive job))
      (t/is (= 2 (count (th/db-query :file-gc-pending {:file-id file-id})))))))

(t/deftest multiple-physical-files-block-media-but-not-fragment-admission
  (let [profile   (th/create-profile* 1)
        first-id  (create-file 1 profile)
        second-id (create-file 2 profile)
        due       (ct/in-past "1h")]
    (th/db-insert! :file-gc-pending {:file-id first-id :gc "media" :next-attempt-at due})
    (th/db-insert! :file-gc-pending {:file-id second-id :gc "media" :next-attempt-at due})
    (th/db-insert! :file-gc-pending {:file-id first-id :gc "fragments" :next-attempt-at due})
    (let [checks (get-media-checks)]
      (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map :file-media-gc)]
        (th/run-task! :file-gc-scheduler)
        (th/run-task! :file-gc-scheduler))
      (t/is (= [{:name "file-fragments-gc" :label (str first-id)}]
               (th/db-exec! ["SELECT name, label FROM job"])))
      (t/is (= checks (get-media-checks))))))

(t/deftest trashed-second-file-blocks-media-admission-until-purged
  (let [profile    (th/create-profile* 1)
        file-id    (create-file 1 profile)
        trashed-id (create-file 2 profile)
        due        (ct/in-past "1h")]
    (th/db-update! :file {:deleted-at due} {:id trashed-id})
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "media" :next-attempt-at due})
    (th/db-insert! :file-gc-pending {:file-id trashed-id :gc "media" :next-attempt-at due})
    (binding [cf/flags (conj cf/flags :file-media-gc)]
      (let [checks (get-media-checks)]
        (th/run-task! :file-gc-scheduler)
        (th/run-task! :file-gc-scheduler)
        (t/is (empty? (th/db-query :job {:name "file-media-gc"})))
        (t/is (= checks (get-media-checks)))

        (t/is (= {:deleted true} (:result (th/run-file-purge trashed-id))))

        (th/run-task! :file-gc-scheduler)
        (th/run-task! :file-gc-scheduler)
        (t/is (= [{:label (str file-id) :status "new"}]
                 (th/db-exec! ["SELECT label, status FROM job WHERE name = 'file-media-gc'"])))
        (t/is (= (filterv #(= file-id (:file-id %)) checks) (get-media-checks)))))))

(t/deftest media-admission-requires-a-due-check-on-a-live-path
  (let [profile    (th/create-profile* 1)
        project-id (:default-project-id profile)
        file-id    (create-file 1 profile)
        check      {:file-id file-id :gc "media"}
        due        (ct/in-past "1h")]
    (th/db-insert! :file-gc-pending (assoc check :next-attempt-at (ct/in-future "1h")))
    (binding [cf/flags (conj cf/flags :file-media-gc)]
      (th/run-task! :file-gc-scheduler)
      (t/is (empty? (th/db-query :job {:name "file-media-gc"})))
      (th/db-update! :file-gc-pending {:next-attempt-at due} check)
      (th/db-update! :project {:deleted-at due} {:id project-id})
      (th/run-task! :file-gc-scheduler)
      (t/is (empty? (th/db-query :job {:name "file-media-gc"})))
      (th/db-update! :project {:deleted-at nil} {:id project-id})
      (th/run-task! :file-gc-scheduler)
      (t/is (= [{:label (str file-id)}]
               (th/db-exec! ["SELECT label FROM job WHERE name = 'file-media-gc'"]))))))
