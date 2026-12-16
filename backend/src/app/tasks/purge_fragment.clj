;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns app.tasks.purge-fragment
  (:require
   [app.common.schema :as sm]
   [app.config :as cf]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.tasks.file-data-purge :as purge]
   [integrant.core :as ig]))

(def ^:private sql:delete-marked-fragment
  "DELETE FROM file_data
    WHERE file_id = ? AND id = ? AND type = 'fragment' AND deleted_at <= now()
    RETURNING storage_object_id")

(defn- execute
  [{:keys [::db/conn] :as cfg} context {:keys [file-id fragment-id]}]
  (db/exec-one! conn ["SET LOCAL lock_timeout = '3s'"])
  (when-let [row (db/exec-one! conn [sql:delete-marked-fragment file-id fragment-id])]
    (purge/record-deletion cfg context :purge-fragment "file-fragment-purge-scheduler"
                           {:file-id file-id :fragment-id fragment-id}
                           fragment-id (:storage-object-id row))))

(def ^:private schema:params
  [:map {:closed true}
   [:file-id ::sm/uuid]
   [:fragment-id ::sm/uuid]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (sto/valid-storage? (::sto/storage cfg)) "expected valid storage to be provided"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :purge-fragment
   ::jobs/schema    schema:params
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)
   ::jobs/handler   (fn [context params]
                      (when (contains? cf/flags :feature-fdata-pointer-map)
                        (db/tx-run! cfg execute context params)))})
