;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-data-component-usage
  (:require
   [app.db :as db]))

(def ^:private sql:source-eligible
  "((fd.type = 'main' AND fd.id = fd.file_id)
     OR (fd.type = 'snapshot' AND EXISTS (
          SELECT 1 FROM file_change c
           WHERE c.file_id = fd.file_id AND c.id = fd.id AND c.kind = 1)))")

(def ^:private sql:dependencies
  "FROM jsonb_to_recordset(u.dependencies) AS observed(file_id uuid, id uuid, version uuid, present boolean)
    LEFT JOIN file_data fragment ON fragment.file_id = observed.file_id AND fragment.id = observed.id")

(def ^:private sql:changed-dependency
  ;; A NULL generation on an existing row predates 0184. It does not mean
  ;; that the key was absent. Compare both presence and generation.
  "(observed.present IS DISTINCT FROM (fragment.id IS NOT NULL)
    OR observed.version IS DISTINCT FROM fragment.component_usage_version)")

(def ^:private sql:current-dependencies
  (str "NOT EXISTS (SELECT 1 " sql:dependencies " WHERE " sql:changed-dependency ")"))

(def ^:private sql:same-source
  "u.file_id = fd.file_id AND u.file_data_id = fd.id
   AND u.source_version IS NOT DISTINCT FROM fd.component_usage_version")

(def ^:private sql:current-usage
  (str sql:same-source " AND " sql:current-dependencies))

(def sql:needs-index
  ;; A failed observation is readable but not complete. Reattempt it through
  ;; normal admission: Storage failures can recover without a file_data write.
  (str "(" sql:source-eligible " AND NOT EXISTS (
          SELECT 1 FROM file_data_component_usage u
           WHERE NOT u.read_error AND " sql:current-usage "
        ))"))

(def ^:private sql:get-sources
  (str "SELECT requested.file_id, requested.id, requested.type, fd.type AS actual_type,
               u.evidence, state.stale_dependencies
          FROM jsonb_to_recordset(?) AS requested(file_id uuid, id uuid, type text)
          LEFT JOIN file_data fd ON fd.file_id = requested.file_id AND fd.id = requested.id
          LEFT JOIN file_data_component_usage u ON fd.type = requested.type AND " sql:same-source "
          LEFT JOIN LATERAL (
            SELECT CASE WHEN bool_or(" sql:changed-dependency ") THEN
                     jsonb_agg(jsonb_build_object('file-id', observed.file_id, 'id', observed.id,
                                                  'type', fragment.type, 'present', observed.present,
                                                  'changed', " sql:changed-dependency "))
                   END AS stale_dependencies
              " sql:dependencies "
          ) state ON u.file_data_id IS NOT NULL"))

(defn- verified-path?
  [unverified path]
  (loop [path path]
    (cond
      (contains? unverified path) false
      (empty? path) true
      :else (recur (pop path)))))

(defn- get-fragment-error
  [path fragment {:keys [changed type present]}]
  (when changed
    (cond
      (and (nil? type) present)
      {:path path :fragment fragment :code :fragment-not-found}

      (and type (not= type "fragment"))
      {:path path :fragment fragment :code :unexpected-fragment-type :actual-type type})))

(defn- qualify-page-heads
  [file-id unverified {:keys [shapes] :as part}]
  (cond-> part
    shapes
    (update :shapes
            (fn [containers]
              (reduce-kv
               (fn [containers [kind :as container] shapes]
                 (if (= kind :page)
                   (assoc containers container
                          (update-vals
                           shapes
                           (fn [{:keys [head] :as shape}]
                             (let [[owner component] (:component head)]
                               (if (and (= owner file-id)
                                        (not (verified-path? unverified [:components component])))
                                 ;; The page owns the pair, but its local definition may
                                 ;; now claim this shape. Do not follow its copy refs.
                                 (-> shape (assoc :head (assoc head :role :ambiguous)) (dissoc :refs))
                                 shape)))))
                   containers))
               containers containers)))))

(defn- get-current-evidence
  [{:keys [source fragments read-errors] :as evidence} dependencies]
  (let [states     (into {} (map (fn [{:keys [file-id id] :as state}]
                                   [[(parse-uuid file-id) (parse-uuid id)] state]))
                         dependencies)
        unverified (into #{} (keep (fn [[path fragment]]
                                     (when (get-in states [fragment :changed] true)
                                       path)))
                         fragments)
        positions  (into {} (filter (fn [[path]] (verified-path? unverified (pop path)))) fragments)
        errors     (into (into []
                               (filter (fn [{:keys [path code]}]
                                         ;; These errors are in the pointer metadata, not
                                         ;; in the unavailable body. Its parents suffice.
                                         (if (contains? #{:pointer-without-file-id :invalid-pointer-metadata} code)
                                           (verified-path? unverified (pop path))
                                           (verified-path? unverified path))))
                               read-errors)
                         (keep (fn [[path fragment]]
                                 (get-fragment-error path fragment (get states fragment))))
                         positions)]
    (-> evidence
        (assoc :status (if (seq errors) :read-error :pending)
               :read-errors errors
               :fragments positions)
        (update :parts
                (fn [parts]
                  (into {} (keep (fn [[path part]]
                                   (when (verified-path? unverified path)
                                     [path (qualify-page-heads (:file-id source) unverified part)])))
                        parts))))))

(defn- decode-source
  [{:keys [actual-type evidence type stale-dependencies] :as row}]
  (let [source (select-keys row [:file-id :id :type])]
    (cond
      evidence
      (cond-> (db/decode-transit-pgobject evidence)
        stale-dependencies (get-current-evidence (db/decode-json-pgobject stale-dependencies)))

      (= actual-type type)
      {:source source :status :pending}

      :else
      {:source source
       :status :read-error
       :read-errors [(if actual-type
                       {:path [] :code :unexpected-source-type :actual-type actual-type}
                       {:path [] :code :source-not-found})]})))

(defn get-sources
  "Read derived evidence for main or snapshot keys in one statement, without
  opening payloads. Each input names :file-id, :id and the expected :type.
  A missing source or wrong source type is a structural read error. A
  stale dependency leaves coverage pending, or a read error if a verified
  position remains unreadable. Both can carry independently current parts.
  The caller defines and checks retention and scope in the same SQL snapshot."
  [cfg sources]
  (let [requested (into [] (map (fn [{:keys [file-id id type]}]
                                  {:file_id file-id :id id :type type}))
                        sources)]
    (mapv decode-source (db/exec! cfg [sql:get-sources (db/json requested)]))))

(def ^:private sql:publish
  (str "INSERT INTO file_data_component_usage (file_id, file_data_id, source_version, dependencies, evidence, read_error)
        SELECT fd.file_id, fd.id, fd.component_usage_version, u.dependencies, ?, ?
          FROM file_data fd
          CROSS JOIN (VALUES (?::jsonb)) AS u(dependencies)
         WHERE fd.file_id = ? AND fd.id = ?
           AND " sql:needs-index "
           AND " sql:current-dependencies "
        ON CONFLICT (file_id, file_data_id) DO UPDATE
          SET source_version = EXCLUDED.source_version, dependencies = EXCLUDED.dependencies,
              evidence = EXCLUDED.evidence, read_error = EXCLUDED.read_error
        RETURNING file_data_id"))

(defn publish
  "Publish evidence only while the locked source is eligible and its observed
  dependencies still match. A dependency can change after the statement;
  every reader checks them again rather than relying on this write alone."
  [cfg {:keys [file-id id]} observations evidence]
  (let [dependencies (into [] (map (fn [[[owner fragment-id] row]]
                                     {:file_id owner
                                      :id fragment-id
                                      :version (:component-usage-version row)
                                      :present (some? row)}))
                           observations)]
    (db/exec-one! cfg [sql:publish (db/tjson evidence) (= :read-error (:status evidence))
                       (db/json dependencies) file-id id])))
