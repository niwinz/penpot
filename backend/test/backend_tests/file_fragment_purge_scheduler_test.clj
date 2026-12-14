;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-fragment-purge-scheduler-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.jobs :as jobs]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(t/deftest marks-drive-purge-admission-and-recover-terminal-jobs-even-in-trash
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        due     (uuid/next)
        past    (ct/in-past "1h")]
    (th/db-insert! :file-data {:file-id file-id :id due :type "fragment" :deleted-at past})
    (th/db-insert! :file-data {:file-id file-id :id (uuid/next) :type "snapshot" :deleted-at past})
    (th/db-insert! :file-data {:file-id file-id :id (uuid/next) :type "fragment" :deleted-at (ct/in-future "1h")})
    (th/db-update! :file {:deleted-at past} {:id file-id})
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (th/run-task! :file-fragment-purge-scheduler)
      (t/is (empty? (th/db-exec! ["SELECT id FROM job"]))))
    (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
      (th/run-task! :file-fragment-purge-scheduler)
      (th/run-task! :file-fragment-purge-scheduler)
      (let [[row :as queued] (th/db-exec! ["SELECT * FROM job"])]
        (t/is (= 1 (count queued)))
        (t/is (= "purge-fragment" (:name row)))
        (t/is (= "postgres/maintenance" (:queue row)))
        (t/is (= {:file-id (str file-id) :fragment-id (str due)} (:params (jobs/get-job th/*system* (:id row)))))
        (t/is (:exclusive row))
        (th/db-update! :job {:status "failed"} {:id (:id row)}))
      (th/run-task! :file-fragment-purge-scheduler)
      (t/is (= #{"new" "failed"} (into #{} (map :status) (th/db-exec! ["SELECT status FROM job"])))))))
