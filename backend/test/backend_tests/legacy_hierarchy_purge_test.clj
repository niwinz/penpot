;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at https://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.legacy-hierarchy-purge-test
  (:require
   [app.common.time :as ct]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.worker.runner :as runner]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- execute-next [name]
  (when-let [job (first (th/db-query :job {:name name :status "new"}))]
    (:result (#'runner/execute-job th/*system* job))))

(defn- mark-due [table id]
  (th/db-update! table {:deleted-at (ct/in-past "1h")} {:id id}))

(defn- present? [table id]
  (some? (th/db-get table {:id id} {::db/remove-deleted false})))

(defn- submit-root [object id]
  (jobs/submit th/*system* {::jobs/name (keyword (str "purge-" (name object)))
                            ::jobs/queue :purge
                            ::jobs/params {(keyword (str (name object) "-id")) id
                                           :reason {:version 1 :root {:type object :id id}}}}))

(t/deftest due-project-purges-an-unmarked-file
  (let [profile    (th/create-profile* 1)
        team-id    (:id (th/create-team* 1 {:profile-id (:id profile)}))
        project-id (:id (th/create-project* 1 {:profile-id (:id profile) :team-id team-id}))
        file-id    (:id (th/create-file* 1 {:profile-id (:id profile) :project-id project-id}))]
    (mark-due :project project-id)
    (t/is (= {:admitted 1} (th/run-task! :project-purge-scheduler {})))
    (t/is (= {:deleted false :waiting true} (execute-next "purge-project")))
    (t/is (some? (th/db-get :purge-continuation {:object-id project-id})))
    (t/is (present? :file file-id))
    (t/is (present? :project project-id))
    (t/is (= {:deleted true} (execute-next "purge-file")))
    (t/is (not (present? :file file-id)))
    (submit-root :project project-id)
    (t/is (= {:deleted true} (execute-next "purge-project")))
    (t/is (not (present? :project project-id)))))

(t/deftest due-team-schedules-live-projects
  (let [profile    (th/create-profile* 1)
        team-id    (:id (th/create-team* 1 {:profile-id (:id profile)}))
        project-id (:id (th/create-project* 1 {:profile-id (:id profile) :team-id team-id}))]
    (mark-due :team team-id)
    (t/is (= {:admitted 1} (th/run-task! :team-purge-scheduler {})))
    (t/is (= {:deleted false :waiting true} (execute-next "purge-team")))
    (t/is (some? (th/db-get :purge-continuation {:object-id team-id})))
    (t/is (seq (th/db-query :job {:name "purge-project" :status "new"})))
    (t/is (present? :project project-id))
    (let [n (count (th/db-query :project {:team-id team-id} {::db/remove-deleted false}))]
      (dotimes [_ n]
        (t/is (= {:deleted true} (execute-next "purge-project")))))
    (t/is (not (present? :project project-id)))
    (submit-root :team team-id)
    (t/is (= {:deleted true} (execute-next "purge-team")))
    (t/is (not (present? :team team-id)))))

(t/deftest due-profile-keeps-its-team-until-child-work-completes
  (let [{:keys [id default-team-id default-project-id]} (th/create-profile* 1)]
    (mark-due :profile id)
    (t/is (= {:admitted 1} (th/run-task! :profile-purge-scheduler {})))
    (t/is (= {:deleted false :waiting true} (execute-next "purge-profile")))
    (t/is (present? :profile id))
    (t/is (present? :team default-team-id))
    (t/is (present? :project default-project-id))
    (t/is (= 1 (count (th/db-query :job {:name "purge-team" :status "new"}))))))

(t/deftest due-profile-keeps-a-shared-team
  (let [{:keys [id default-team-id]} (th/create-profile* 1)
        other (:id (th/create-profile* 2))]
    (th/db-insert! :team-profile-rel {:team-id default-team-id :profile-id other :can-edit true})
    (mark-due :profile id)
    (t/is (= {:admitted 1} (th/run-task! :profile-purge-scheduler {})))
    (let [result (execute-next "purge-profile")]
      (t/is (false? (:deleted result)))
      (t/is (string? (:blocked result))))
    (t/is (present? :profile id))
    (t/is (present? :team default-team-id))
    (t/is (empty? (th/db-query :job {:name "purge-team" :status "new"})))))
