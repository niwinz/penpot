;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-object-thumbnail-gc
  "Read object identities for thumbnail cleanup without migrating file data."
  (:require
   [app.common.exceptions :as ex]
   [app.common.thumbnails :as thumbnails]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.db.sql :as-alias sql]
   [app.features.fdata :as fdata]
   [app.jobs :as jobs]
   [app.util.blob :as blob]
   [app.util.pointer-map :as pmap]
   [clojure.string :as str]))

(def ^:private sql:read-main
  "SELECT id, file_id, type, backend, data, storage_object_id,
          xmin::text AS row_xid, ctid::text AS row_tid
     FROM file_data
    WHERE file_id = ? AND id = file_id AND type = 'main' AND deleted_at IS NULL")

(defn- get-fragment
  [cfg file-id fragment-id]
  (jobs/heartbeat cfg)
  (let [content (fdata/load-pointer cfg file-id fragment-id)]
    (when-not (map? content)
      (ex/raise :type :internal :code :invalid-fragment-payload
                :hint "fragment content must be a map"
                :file-id file-id :fragment-id fragment-id))
    content))

(defn- resolve-pointer
  [cfg file-id page-id value]
  (if (pmap/pointer-map? value)
    (let [id       (pmap/get-id value)
          metadata (meta value)]
      (pmap/validate-metadata id metadata)
      (when-not (and (= file-id (:file-id metadata))
                     (= :page (:kind metadata))
                     (= page-id (:page-id metadata)))
        (ex/raise :type :internal :code :invalid-pointer-metadata
                  :hint "thumbnail cleanup requires a pointer for the current page"
                  :file-id file-id :page-id page-id :fragment-id id))
      (jobs/heartbeat cfg)
      (let [row (db/get* cfg :file-data {:file-id file-id :id id :type "fragment"}
                         {::sql/columns [:file-id :id :data :backend :storage-object-id :metadata]
                          ::db/remove-deleted false})
            identity (select-keys (fdata/decode-fragment-metadata (:metadata row)) [:kind :page-id])]
        (when-not row
          (ex/raise :type :internal :code :fragment-not-found
                    :hint "fragment not found" :file-id file-id :fragment-id id))
        (when (and (seq identity) (not= identity {:kind :page :page-id page-id}))
          (ex/raise :type :internal :code :fragment-identity-mismatch
                    :hint "fragment identity does not match its page"
                    :file-id file-id :page-id page-id :fragment-id id))
        (let [content (-> (fdata/resolve-file-data cfg row) :data blob/decode)]
          (when-not (map? content)
            (ex/raise :type :internal :code :invalid-fragment-payload
                      :hint "fragment content must be a map"
                      :file-id file-id :fragment-id id))
          content)))
    value))

(defn- get-page-objects
  [cfg source]
  (let [data          (:data (fdata/decode-file-data cfg (fdata/resolve-file-data cfg source)))
        load-fragment (partial get-fragment cfg)
        file-id       (:file-id source)]
    (when-not (and (map? data) (contains? data :pages-index)
                   (vector? (:pages data)) (every? uuid? (:pages data)))
      (ex/raise :type :internal :code :invalid-main-payload
                :hint "expected a file root with a pages index" :file-id (:file-id source)))
    (binding [pmap/*load-fn* load-fragment]
      (let [pages (:pages-index data)]
        (when (pmap/pointer-map? pages)
          (ex/raise :type :internal :code :invalid-main-payload
                    :hint "thumbnail cleanup requires an inline pages index"
                    :file-id file-id))
        (when-not (map? pages)
          (ex/raise :type :internal :code :invalid-main-payload
                    :hint "expected a pages index map" :file-id (:file-id source)))
        (when-not (every? #(contains? pages %) (:pages data))
          (ex/raise :type :internal :code :invalid-main-payload
                    :hint "a listed page is missing from the pages index"
                    :file-id file-id))
        (reduce-kv
         (fn [result page-id value]
           (jobs/heartbeat cfg)
           (let [page    (resolve-pointer cfg file-id page-id value)
                 objects (when (map? page) (resolve-pointer cfg file-id page-id (:objects page)))]
             (when-not (and (uuid? page-id) (map? page) (map? objects)
                            (every? uuid? (keys objects))
                            (or (nil? (:id page)) (= page-id (:id page))))
               (ex/raise :type :internal :code :invalid-main-payload
                         :hint "expected a page with an objects map"
                         :file-id (:file-id source) :page-id page-id))
             (assoc result page-id (into #{} (keys objects)))))
         {} pages)))))

(defn get-main
  "Read the exact main tuple and its page object IDs without persisting migrations."
  [cfg file-id]
  (when-let [source (db/exec-one! cfg [sql:read-main file-id])]
    (assoc (select-keys source [:file-id :row-xid :row-tid])
           :page-objects (get-page-objects cfg source))))

(defn obsolete?
  "Prove an object thumbnail has a canonical identity absent from main."
  [file-id page-objects {:keys [object-id tag]}]
  (let [parts (str/split object-id #"/" -1)]
    (when (= 4 (count parts))
      (let [[owner page shape suffix] parts
            owner (uuid/parse* owner)
            page  (uuid/parse* page)
            shape (uuid/parse* shape)]
        (and (contains? #{"frame" "component"} tag)
             (= tag suffix)
             (= owner file-id)
             (some? page)
             (some? shape)
             (= object-id (thumbnails/fmt-object-id owner page shape tag))
             (not (contains? (get page-objects page #{}) shape)))))))
