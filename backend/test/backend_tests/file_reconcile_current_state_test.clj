;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at https://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns backend-tests.file-reconcile-current-state-test
  (:require
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.tasks.file-purge-scheduler :as scheduler]
   [app.tasks.purge-authorization :as authorization]
   [app.tasks.purge-queue :as queue]
   [clojure.test :as t]))

(t/deftest reconcile-converts-old-payload-to-current-reason
  (let [file-id    (uuid/next)
        project-id (uuid/next)
        job-id     (uuid/next)
        submitted  (atom nil)]
    (with-redefs [db/tx-run! (fn [cfg f] (f cfg))
                  queue/get-free-slots (constantly 1)
                  authorization/get-locked-authorization (fn [_ _ params]
                                                           (when (= {:version 1 :root {:type :project :id project-id}}
                                                                    (:reason params))
                                                             {}))
                  queue/submit-file (fn [_ params] (reset! submitted params) job-id)]
      (t/is (= {:status :admitted :job-id job-id}
               (scheduler/reconcile-file {} {:file-id file-id :project-id project-id
                                             :generation (uuid/next)})))
      (t/is (= {:file-id file-id :project-id project-id
                :reason {:version 1 :root {:type :project :id project-id}}}
               @submitted)))))

(t/deftest reconcile-does-not-submit-an-ineligible-current-path
  (with-redefs [db/tx-run! (fn [cfg f] (f cfg))
                queue/get-free-slots (constantly 1)
                authorization/get-locked-authorization (constantly nil)
                queue/submit-file (fn [& _] (throw (ex-info "Unexpected submission" {})))]
    (t/is (= {:status :ineligible}
             (scheduler/reconcile-file {} {:file-id (uuid/next) :generation (uuid/next)})))))
