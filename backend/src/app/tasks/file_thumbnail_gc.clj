;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-thumbnail-gc
  "Mark obsolete file thumbnails without changing the current preview."
  (:require
   [app.common.schema :as sm]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.features.file-lifecycle :as lifecycle]
   [app.jobs :as jobs]
   [integrant.core :as ig]))

(def ^:private sql:lock-file
  "SELECT f.id FROM file f
     WHERE f.id = ? AND f.deleted_at IS NULL
       FOR UPDATE SKIP LOCKED")

(def ^:private sql:get-pending
  "SELECT file_id FROM file_gc_pending
    WHERE file_id = ? AND gc = 'file-thumbnail' AND next_attempt_at <= now()")

(def ^:private sql:mark-obsolete
  "UPDATE file_thumbnail AS ft
      SET deleted_at = now()
     FROM file AS f
    WHERE ft.file_id = f.id AND f.id = ? AND ft.deleted_at IS NULL
      AND ft.revn < f.revn
      AND ft.revn < (SELECT max(latest.revn) FROM file_thumbnail latest
                      WHERE latest.file_id = f.id AND latest.deleted_at IS NULL)")

(defn- check-file
  [{:keys [::db/conn] :as cfg} file-id]
  (db/exec-one! conn ["SET LOCAL statement_timeout = '1s'"])
  (db/exec-one! conn ["SET LOCAL lock_timeout = '1s'"])
  (when (and (db/exec-one! conn [sql:lock-file file-id])
             (db/exec-one! conn [sql:get-pending file-id]))
    (let [{:keys [team-id]} (lifecycle/lock-live-file-path conn file-id :maintenance)]
      (when (and (deletion-model/lock-team-visibility conn team-id)
                 (not (deletion-model/profile-root-hidden-team? conn team-id)))
        (when-let [job-id jobs/*job-id*]
          (jobs/protect-attempt cfg job-id))
        (db/exec-one! conn [sql:mark-obsolete file-id])
        (db/delete! conn :file-gc-pending {:file-id file-id :gc "file-thumbnail"}))))
  nil)

(def ^:private schema:params
  [:map {:closed true} [:file-id ::sm/uuid]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :file-thumbnail-gc
   ::jobs/schema    schema:params
   ::jobs/handler   (fn [_ {:keys [file-id]}]
                      (db/tx-run! (db/own-transaction cfg)
                                  (fn [cfg]
                                    (db/set-tx-isolation cfg :read-committed)
                                    (check-file cfg file-id))))
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)})
