;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.index-file-data-refs
  (:require
   [app.common.exceptions :as ex]
   [app.common.logging :as l]
   [app.common.schema :as sm]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-change-media-refs :as media]
   [app.features.file-data-refs :as refs]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.util.pointer-map :as pmap]
   [app.worker :as wrk]
   [integrant.core :as ig]))

(defn- get-fragment-content
  [cfg fragment-file-id fragment-id]
  (jobs/heartbeat cfg)
  ;; A PointerMap retains its initial empty map when its loader returns nil.
  ;; Check the stored content before handing it to the pointer.
  (let [content (fdata/load-pointer cfg fragment-file-id fragment-id)]
    (when-not (map? content)
      (ex/raise :type :internal
                :code :invalid-fragment-payload
                :hint "fragment content must be a map"
                :file-id fragment-file-id
                :fragment-id fragment-id))
    content))

(defn- get-snapshot-fragment-content
  [cfg {:keys [file-id id]} media-complete fragment-file-id fragment-id]
  (try
    (get-fragment-content cfg fragment-file-id fragment-id)
    (catch clojure.lang.ExceptionInfo cause
      (let [{:keys [type code]} (ex-data cause)]
        (if (and (= :internal type) (= :fragment-not-found code))
          (do
            (l/wrn :hint "snapshot fragment not found while indexing references"
                   :code code
                   :file-id file-id
                   :file-data-id id
                   :fragment-id fragment-id
                   :fragment-file-id fragment-file-id)
            (vreset! media-complete false)
            {})
          (throw cause))))))

(defn- resolve-fragment
  [load-fragment value]
  (if (pmap/pointer-map? value)
    (let [id       (pmap/get-id value)
          metadata (meta value)]
      (pmap/validate-metadata id metadata)
      (load-fragment (:file-id metadata) id))
    value))

(defn- validate-root
  [{:keys [file-id id type]} data]
  (when-not (fdata/root-map? data)
    (ex/raise :type :internal
              :code (if (= type "main") :invalid-main-payload :invalid-snapshot-payload)
              :hint "expected a file root map with a pages index map"
              :file-id file-id
              :id id)))

(defn- get-root-media-ids
  [data load-fragment]
  (binding [pmap/*load-fn* load-fragment]
    (media/get-snapshot-media-ids data (partial resolve-fragment load-fragment))))

(defn- get-payload
  [cfg source]
  (->> source
       (fdata/resolve-file-data cfg)
       (fdata/decode-file-data cfg)
       :data))

(defn get-main-media-ids
  "Read the media IDs of a canonical main source row without migrating or
  writing file data. Missing fragments and other read errors propagate."
  [cfg {:keys [file-id id type] :as source}]
  (when-not (= type "main")
    (ex/raise :type :internal
              :code :invalid-main-payload
              :hint "expected a canonical main payload"
              :file-id file-id
              :id id))
  (let [data (get-payload cfg source)]
    (validate-root source data)
    (get-root-media-ids data (partial get-fragment-content cfg))))

(defn- get-refs
  [cfg {:keys [type base-revision] :as source}]
  (case type
    "revision"
    ;; A base holds no blob. Its referenced snapshot has separate coverage.
    {:fragment-ids []
     :media-ids (if base-revision [] (media/get-revision-media-ids (get-payload cfg source)))
     :media-complete true}

    "snapshot"
    (let [data (get-payload cfg source)]
      (validate-root source data)
      (let [fragment-ids   (fdata/get-used-pointer-ids data)
            media-complete (volatile! true)
            load-fragment  (partial get-snapshot-fragment-content cfg source media-complete)
            media-ids      (get-root-media-ids data load-fragment)]
        {:fragment-ids fragment-ids :media-ids media-ids :media-complete @media-complete}))

    "main"
    (let [data (get-payload cfg source)]
      (validate-root source data)
      {:fragment-ids (fdata/get-used-pointer-ids data) :media-ids [] :media-complete nil})))

(defn index-payload
  "Index one payload; return true only if coverage was inserted or recertified.
  Read all content before locking the active attempt and source row."
  [cfg file-id file-data-id]
  (jobs/heartbeat cfg)
  (boolean
   (when-let [[source references]
              (db/run! cfg (fn [cfg]
                             (when-let [source (refs/get-source cfg file-id file-data-id)]
                               [source (get-refs cfg source)])))]
     (db/tx-run!
      cfg
      (fn [cfg]
        (when-let [job-id jobs/*job-id*]
          (jobs/protect-attempt cfg job-id))
        (refs/publish cfg source references))))))

(defn execute
  "Index a single payload and retry read or write failures."
  [cfg {:keys [file-id file-data-id]}]
  (try
    (let [indexed? (index-payload cfg file-id file-data-id)]
      {:file-id file-id
       :file-data-id file-data-id
       :indexed indexed?})
    (catch Exception cause
      (let [{:keys [type code hint]} (ex-data cause)]
        (if (or (instance? InterruptedException cause)
                (= :interrupt type))
          (throw cause)
          (ex/raise :type ::wrk/retry
                    :code (or code :file-data-index-failed)
                    :hint (or hint "unable to index file data references")
                    :file-id file-id
                    :file-data-id file-data-id
                    :cause cause))))))

(def ^:private schema:params
  [:map {:closed true}
   [:file-id ::sm/uuid]
   [:file-data-id ::sm/uuid]])

(def ^:private schema:result
  [:map {:closed true}
   [:file-id ::sm/uuid]
   [:file-data-id ::sm/uuid]
   [:indexed ::sm/boolean]])

(def ^:private valid-config?
  (sm/validator [:map ::db/pool ::sto/storage]))

(defmethod ig/init-key ::job-def
  [_ cfg]
  (assert (valid-config? cfg) "expected a database pool and storage")
  {::jobs/name          :index-file-data-refs
   ::jobs/schema        schema:params
   ::jobs/handler       (fn [_context params]
                          (execute cfg params))
   ::jobs/decoder       (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator     (sm/validator schema:params)
   ::jobs/result-schema schema:result})
