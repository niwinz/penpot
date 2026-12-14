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
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [i profile]
  (:id (th/create-file* i {:profile-id (:id profile)
                           :project-id (:default-project-id profile)})))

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
    (binding [cf/flags (-> cf/flags (disj :feature-fdata-pointer-map) (conj :file-media-gc))]
      (th/run-task! :file-gc-scheduler {})
      (th/run-task! :file-gc-scheduler {}))
    (let [[job :as jobs] (th/db-query :job {:status "new"})]
      (t/is (= 1 (count jobs)))
      (t/is (= "file-media-gc" (:name job)))
      (t/is (= {:file-id (str file-id)} (:params (jobs/get-job th/*system* (:id job)))))
      (t/is (:exclusive job))
      (t/is (= 2 (count (th/db-query :file-gc-pending {:file-id file-id})))))))
