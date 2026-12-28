;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns app.tasks.file-data-purge
  (:require
   [app.db :as db]
   [app.jobs :as jobs]
   [app.loggers.audit :as audit]
   [app.tasks.purge-storage :as storage]))

(defn- get-label
  [file-id payload-id]
  (str file-id "/" payload-id))

(defn submit
  "Admit a child purge once per live job with the complete payload key."
  [cfg job params payload-id]
  (jobs/submit cfg {::jobs/name job
                    ::jobs/params params
                    ::jobs/label (get-label (:file-id params) payload-id)
                    ::jobs/skip-if-active true}))

(defn- scheduled-purge?
  [cfg {:keys [id label]} job file-id payload-id]
  ;; Only the schedulers produce these exclusive jobs. An invocation with
  ;; no row (or with only a synthetic handler context) has no such origin.
  (and id
       (= id jobs/*job-id*)
       (= label (get-label file-id payload-id))
       (some? (db/exec-one! cfg ["SELECT id FROM job
                                   WHERE id = ? AND name = ? AND label = ?
                                     AND exclusive AND status = 'running'"
                                 id (name job) label]))))

(defn record-deletion
  "Touch the released object and record the action in the deletion transaction."
  [cfg context job scheduler props payload-id object-id]
  (when object-id
    (storage/touch-released cfg [object-id]))
  (audit/submit cfg (cond-> {:name (name job)
                             :type "action"
                             :source "worker"
                             :props props}
                      (scheduled-purge? cfg context job (:file-id props) payload-id)
                      (assoc :context {:triggered-by scheduler})))
  (when jobs/*job-id*
    (jobs/protect-attempt cfg jobs/*job-id*))
  nil)
