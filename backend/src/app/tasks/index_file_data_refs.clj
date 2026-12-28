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
   [app.features.component-usage :as extract]
   [app.features.fdata :as fdata]
   [app.features.file-change-media-refs :as media]
   [app.features.file-data-component-usage :as usage]
   [app.features.file-data-refs :as refs]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.util.pointer-map :as pmap]
   [app.worker :as wrk]
   [integrant.core :as ig])
  (:import
   java.util.concurrent.CancellationException))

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
  [cfg {:keys [type base-revision] :as source} data]
  (case type
    "revision"
    ;; A base holds no blob. Its referenced snapshot has separate coverage.
    {:fragment-ids []
     :media-ids (if base-revision [] (media/get-revision-media-ids data))
     :media-complete true}

    "snapshot"
    (do
      (validate-root source data)
      (let [fragment-ids   (fdata/get-used-pointer-ids data)
            media-complete (volatile! true)
            load-fragment  (partial get-snapshot-fragment-content cfg source media-complete)
            media-ids      (get-root-media-ids data load-fragment)]
        {:fragment-ids fragment-ids :media-ids media-ids :media-complete @media-complete}))

    "main"
    (do
      (validate-root source data)
      {:fragment-ids (fdata/get-used-pointer-ids data) :media-ids [] :media-complete nil})))

(defn- read-result
  [f]
  (try
    {:value (f)}
    (catch Exception cause
      (if-let [interrupted (ex/instance? InterruptedException cause)]
        (throw interrupted)
        (if (or (instance? CancellationException cause)
                (= :interrupt (:type (ex-data cause)))
                (.isInterrupted (Thread/currentThread)))
          (throw cause)
          {:cause cause})))))

(defn- get-observed-fragment
  [cfg observations owner id]
  (jobs/heartbeat cfg)
  (let [key         [owner id]
        row         (db/exec-one! cfg ["SELECT file_id, id, type, backend, data, storage_object_id, component_usage_version
                                        FROM file_data WHERE file_id = ? AND id = ?" owner id])
        observation (some-> row (select-keys [:component-usage-version]))]
    (vswap! observations
            (fn [seen]
              (if (= observation (get seen key observation))
                (assoc seen key observation)
                (assoc seen key ::changed))))
    (when row
      (when-not (= "fragment" (:type row))
        (ex/raise :type :internal :code :unexpected-fragment-type))
      ;; The metadata and bytes (or Storage pointer) came from the same
      ;; statement. Do not retain the connection while opening Storage.
      (let [{:keys [cause value]} (read-result #(get-payload cfg row))]
        (when cause
          (throw cause))
        (when-not (map? value)
          (ex/raise :type :internal :code :invalid-fragment-payload))
        value))))

(defn- get-component-usage
  [cfg source {:keys [cause value]}]
  (let [observations   (volatile! {})
        load-fragment  (partial get-observed-fragment cfg observations)
        extracted      (if cause {:cause cause} (read-result #(extract/extract-source source value load-fragment)))
        evidence       (or (:value extracted)
                           {:source (select-keys source [:file-id :id :type])
                            :status :read-error
                            :parts {}
                            :fragments {}
                            :read-errors [{:path [] :code (or (:code (ex-data (:cause extracted)))
                                                              :source-read-failed)}]})]
    ;; Repeated occurrences may observe distinct generations. Never mix
    ;; evidence from both, even if a later read matches one observation.
    (when-not (some #{::changed} (vals @observations))
      {:evidence evidence :observations @observations})))

(defn- publish-results
  [cfg source references component-usage]
  (db/tx-run!
   cfg
   (fn [cfg]
     (when (refs/lock-source cfg source)
       (let [refs-result  (when references (refs/publish-locked cfg source references))
             usage-result (when component-usage
                            (usage/publish cfg source (:observations component-usage) (:evidence component-usage)))]
         (when-let [job-id jobs/*job-id*]
           (jobs/protect-attempt cfg job-id))
         {:indexed (boolean (or refs-result usage-result))
          :usage-error (when usage-result (first (get-in component-usage [:evidence :read-errors])))})))))

(defn index-payload
  "Index one payload. Each coverage can commit independently of the other's
  read failures. Report those failures after committing the valid results."
  [cfg file-id file-data-id]
  (jobs/heartbeat cfg)
  (let [read-cfg (dissoc cfg ::db/conn)]
    (if-let [{:keys [index-refs index-usage base-revision] :as source}
             (refs/get-source read-cfg file-id file-data-id)]
      (let [payload         (when-not base-revision (read-result #(get-payload read-cfg source)))
            legacy          (when index-refs
                              (if (:cause payload)
                                payload
                                (read-result #(get-refs read-cfg source (:value payload)))))
            component-usage (when index-usage (get-component-usage read-cfg source payload))
            {:keys [indexed usage-error]}
            (publish-results cfg source (:value legacy) component-usage)]
        (when-let [cause (:cause legacy)]
          (throw cause))
        (when usage-error
          (ex/raise :type :internal
                    :code (:code usage-error)
                    :hint "unable to read component usage"
                    :file-id file-id
                    :file-data-id file-data-id
                    :fragment (:fragment usage-error)
                    :path (:path usage-error)))
        (boolean indexed))
      false)))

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
