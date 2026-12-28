;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.component-usage-query
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.db :as db]
   [app.features.file-data-component-usage :as index]))

(def ^:private sql:get-scope
  "WITH RECURSIVE consumers(file_id, team_id) AS (
     SELECT f.id, p.team_id
       FROM file f JOIN project p ON p.id = f.project_id
       JOIN team t ON t.id = p.team_id
      WHERE f.id = ? AND t.deleted_at IS NULL
     UNION
     SELECT rel.file_id, c.team_id
       FROM consumers c
       JOIN file_library_rel rel ON rel.library_file_id = c.file_id
       JOIN file f ON f.id = rel.file_id
       JOIN project p ON p.id = f.project_id AND p.team_id = c.team_id
   ), links AS (
     SELECT rel.file_id, array_agg(rel.library_file_id) AS libraries
       FROM consumers c
       JOIN file_library_rel rel ON rel.file_id = c.file_id
       JOIN consumers l ON l.file_id = rel.library_file_id
      GROUP BY rel.file_id
   ), sources AS (
     SELECT c.file_id, c.file_id AS id, 'main' AS type FROM consumers c
     UNION ALL
     SELECT c.file_id, h.id, 'snapshot' AS type
       FROM consumers c
       JOIN file_change h ON h.file_id = c.file_id AND h.kind = 1
      WHERE c.file_id <> ?
   )
   SELECT s.file_id, s.id, s.type, links.libraries
     FROM sources s LEFT JOIN links ON links.file_id = s.file_id
    ORDER BY s.file_id, s.id")

(defn- get-scope
  [cfg file-id]
  (db/exec! cfg [sql:get-scope file-id file-id]))

(defn- collect-sources
  [evidence]
  (into {}
        (keep (fn [{:keys [source parts]}]
                (when (seq parts)
                  (let [contents (reduce (fn [acc {:keys [shapes definitions]}]
                                           (-> acc
                                               (update :shapes #(merge-with merge % shapes))
                                               (update :definitions merge definitions)))
                                         {:shapes {} :definitions {}}
                                         (vals parts))]
                    [source contents]))))
        evidence))

(defn- get-libraries
  [scope]
  (into {}
        (keep (fn [{:keys [file-id type libraries]}]
                (when (= "main" type)
                  [file-id (some-> libraries db/pgarray->vector)])))
        scope))

(defn- linked?
  [libraries file-id target]
  (loop [pending (list file-id) seen #{}]
    (when-let [id (first pending)]
      (cond
        (= id target) true
        (contains? seen id) (recur (next pending) seen)
        :else (recur (into (next pending) (get libraries id)) (conj seen id))))))

(defn- get-shape
  [{:keys [sources]} [source container id]]
  (get-in sources [source :shapes container id]))

(defn- parent
  [context [source container id :as node]]
  (when-let [parent-id (:parent-id (get-shape context node))]
    (let [node [source container parent-id]]
      (when (some #{id} (:children (get-shape context node)))
        node))))

(defn- chain
  "Walk a metadata chain, stopping on cycles as well as missing nodes."
  [start advance]
  (loop [node start seen #{} result []]
    (if (or (nil? node) (contains? seen node))
      result
      (recur (advance node) (conj seen node) (conj result node)))))

(defn- get-component-root
  [{:keys [sources mains libraries]} source [owner component-id]]
  (let [external (not= owner (:file-id source))
        ;; A snapshot does not identify which version of an external
        ;; library supplied any shape. Only local edges stay in its state.
        source   (if external
                   (when (and (= "main" (:type source))
                              (linked? libraries (:file-id source) owner))
                     (get mains owner))
                   source)]
    (when-let [[container id] (get-in sources [source :definitions component-id :root])]
      [source container id])))

(defn- get-within-component
  [context source component shape-id]
  (when-let [[root-source container :as root] (get-component-root context source component)]
    (let [node (if shape-id [root-source container shape-id] root)]
      (when (and (get-shape context node)
                 (some #{root} (chain node (partial parent context))))
        node))))

(defn- named-uses
  [context node]
  (let [{:keys [role component]} (:head (get-shape context node))]
    (when (= role :use)
      component)))

(defn- get-position
  [context [source :as node] shape-id start]
  (let [heads (reverse (chain (if (= start :parent) (parent context node) node)
                              (partial parent context)))]
    (some (fn [candidate]
            (when-let [component (named-uses context candidate)]
              (get-within-component context source component shape-id)))
          heads)))

(defn- get-ref
  [context [source :as node] {:keys [kind component shape-id]} start]
  (case kind
    :shape-ref (get-position context node shape-id start)
    :component-root (get-within-component context source component nil)
    :component-shape (get-within-component context source component shape-id)
    nil))

(defn- get-content
  [context node]
  (let [{:keys [content content-and-position]} (:refs (get-shape context node))]
    (get-ref context node (or (when (named-uses context node) content) content-and-position) :self)))

(defn- get-legacy-position
  [context node shape-id]
  ;; A slot identifies the deepest shape of a position, but the
  ;; replacement takes the place of a child of its near-main parent.
  (when-let [[source container :as near-parent] (get-content context (parent context node))]
    (let [get-shape-position (fn [candidate]
                               (let [{:keys [position content-and-position]} (:refs (get-shape context candidate))]
                                 (if position
                                   (get-ref context candidate position :parent)
                                   (get-ref context candidate content-and-position :self))))
          same-slot?         (fn [candidate]
                               (or (= shape-id (peek candidate))
                                   (let [{:keys [kind] slot-id :shape-id}
                                         (:position (:refs (get-shape context candidate)))]
                                     (and (= kind :legacy-swap-slot) (= shape-id slot-id)))))]
      (some (fn [id]
              (let [child [source container id]]
                (when (and (= near-parent (parent context child))
                           (some same-slot? (chain child get-shape-position)))
                  child)))
            (:children (get-shape context near-parent))))))

(defn- get-position-ref
  [context node {:keys [kind shape-id] :as edge}]
  (if (= :legacy-swap-slot kind)
    (get-legacy-position context node shape-id)
    (get-ref context node edge :parent)))

(defn- targets-component?
  [context target [source :as node]]
  ;; A resolved edge can lead to the target's definition or to a
  ;; copy of it. A definition scanned by itself never counts as a use.
  (or (and (= (:file-id source) (first target))
           (when-let [definition (get-component-root context source target)]
             (some #{definition} (chain node (partial parent context)))))
      (some #(= target (named-uses context %)) (chain node (partial parent context)))))

(defn- get-indirect-use
  [context target node]
  (let [position (:position (:refs (get-shape context node)))]
    (or (when (some #(targets-component? context target %)
                    (chain (get-content context node) (partial get-content context)))
          :content)
        (when (some #(targets-component? context target %)
                    (chain (get-position-ref context node position) (partial get-content context)))
          :position))))

(defn- find-evidence
  [result context target source containers]
  (reduce-kv
   (fn [result container shapes]
     (reduce-kv (fn [result id {:keys [head refs]}]
                  (let [node     [source container id]
                        location {:source source :container container :shape-id id}
                        result   (if (and (= :ambiguous (:role head)) (= target (:component head)))
                                   (update result :ambiguous conj location)
                                   result)]
                    (cond
                      (= target (named-uses context node))
                      (update result :uses conj (assoc location :kind :direct))

                      (seq refs)
                      (if-let [edge (get-indirect-use context target node)]
                        (update result :uses conj (assoc location :kind :indirect :edge edge))
                        result)

                      :else result)))
                result
                shapes))
   result
   containers))

(defn- get-evidence
  [scope evidence target]
  (let [sources (collect-sources evidence)
        mains   (into {} (keep #(when (= "main" (:type %)) [(:file-id %) %])) (keys sources))
        context {:sources sources :mains mains :libraries (get-libraries scope)}]
    (reduce-kv (fn [result source {:keys [shapes]}]
                 (find-evidence result context target source shapes))
               {:uses [] :ambiguous []}
               sources)))

(defn get-component-usage
  "Internal diagnostic for a component. The caller authorizes the target.
  Query the target main, and mains and retained snapshots of its same-team
  consumers. A positive need not wait for pending coverage. A confirmed
  read error takes precedence over a normal result and carries known uses."
  [cfg file-id component-id]
  (bfc/run-linked-library-read
   cfg
   (fn [cfg]
     (let [scope (get-scope cfg file-id)]
       (when (empty? scope)
         (ex/raise :type :not-found :code :object-not-found :hint "component usage file not found"))
       (let [evidence (index/get-sources cfg scope)
             {:keys [uses ambiguous]} (get-evidence scope evidence [file-id component-id])
             errors   (into [] (filter #(= :read-error (:status %))) evidence)
             pending  (into [] (comp (filter #(= :pending (:status %))) (map :source)) evidence)]
         (when (seq errors)
           (ex/raise :type :internal
                     :code :component-usage-source-unreadable
                     :hint "cannot read a source required for component usage"
                     :sources (mapv #(select-keys % [:source :read-errors]) errors)
                     :uses uses))
         (cond-> {:status (cond
                            (seq uses) :used
                            (or (seq pending) (seq ambiguous)) :unknown
                            :else :not-used-in-verified-scope)
                  :uses uses
                  :unverified-sources pending}
           (seq ambiguous) (assoc :unverified-references ambiguous)))))))
