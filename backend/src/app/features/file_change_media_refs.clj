;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-change-media-refs
  (:require
   [app.common.exceptions :as ex]
   [app.common.files.helpers :as cfh]
   [app.common.types.text :as ctt]
   [app.common.uuid :as uuid]))

(defn- parse-media-id
  [id]
  (cond
    (uuid? id) id
    (string? id) (uuid/parse* id)))

(defn- media-id
  [id]
  (or (parse-media-id id)
      (ex/raise :type :internal
                :code :invalid-file-change-media-id
                :hint "expected a file media object UUID")))

(defn- add-shape-refs
  ([ids attrs]
   (add-shape-refs ids attrs (map media-id)))
  ([ids attrs xform]
   (-> ids
       (into xform (cfh/collect-shape-media-refs attrs))
       (into (comp (mapcat :fills) (keep (comp :id :fill-image)) xform)
             (:position-data attrs)))))

(defn- get-legacy-fills
  [{:keys [fills]}]
  ;; Match the single wrapper in 0013-clear-invalid-strokes-and-fills.
  (when (and (sequential? fills) (= 1 (bounded-count 2 fills)))
    (let [inner (:fills (first fills))]
      (when (sequential? inner)
        inner))))

(def ^:private xform:legacy-media-ids
  (comp (mapcat get-legacy-fills)
        (keep (comp :id :fill-image))
        (map media-id)))

(defn- add-snapshot-shape-refs
  [ids shape]
  (let [text-nodes (when (cfh/text-shape? shape)
                     (ctt/node-seq ctt/is-content-node? (:content shape)))]
    (into (add-shape-refs ids shape)
          xform:legacy-media-ids
          (cons shape (concat (:position-data shape) text-nodes)))))

(defn- get-operation-items
  [value]
  (when (sequential? value)
    value))

(defn- get-operation-text-content
  [node]
  (when (map? node)
    {:fills (get-operation-items (:fills node))
     :children (map get-operation-text-content (get-operation-items (:children node)))}))

(defn- add-operation-shape-refs
  [ids attrs]
  ;; The save validates only the shape left by all operations in a change.
  ;; Scan known media paths in each value without requiring a valid shape.
  (let [attrs (-> attrs
                  (update :fills get-operation-items)
                  (update :strokes get-operation-items)
                  (update :content get-operation-text-content)
                  (update :position-data
                          (fn [positions]
                            (map (fn [position]
                                   {:fills (get-operation-items (:fills position))})
                                 (get-operation-items positions)))))]
    (add-shape-refs ids attrs (keep parse-media-id))))

(defn- add-object-refs
  [add-refs ids objects]
  (reduce add-refs ids (vals objects)))

(defn- add-color-ref
  [ids color]
  (if-let [image (:image color)]
    (conj ids (media-id (:id image)))
    ids))

(defn get-snapshot-media-ids
  [{:keys [pages-index components media colors] :as root} resolve-value]
  ;; Validate legacy top-level fragments even in sections that supply no media.
  (doseq [[attr value] root
          :when (not (contains? #{:pages-index :components :media :colors} attr))]
    (resolve-value value))
  (let [add-container-refs (fn [ids container]
                             (add-object-refs add-snapshot-shape-refs ids (:objects container)))
        add-page-refs      (fn [ids page]
                             (add-container-refs ids (resolve-value page)))
        ids                (into #{} (map media-id) (keys (resolve-value media)))
        ids                (reduce add-page-refs ids (vals (resolve-value pages-index)))
        ids                (reduce add-container-refs ids (vals (resolve-value components)))]
    (reduce add-color-ref ids (vals (resolve-value colors)))))

(defn- invalid-revision-change
  [type]
  (ex/raise :type :internal
            :code :invalid-revision-media-change
            :hint "unable to read media references from revision change"
            :change-type type))

(defn- add-operation-refs
  [ids {:keys [type attr val value]}]
  (case type
    :set
    (if (keyword? attr)
      (add-operation-shape-refs ids {attr val})
      (invalid-revision-change type))

    :assign
    (if (map? value)
      (add-operation-shape-refs ids value)
      (invalid-revision-change type))

    (:set-touched :set-remote-synced)
    ids

    (invalid-revision-change type)))

(def ^:private non-media-change-types
  #{:set-comment-thread-position :set-guide :set-flow :set-default-grid
    :reorder-children :del-obj :fix-obj :reg-objects :mov-objects :mod-page
    :set-plugin-data :del-page :mov-page :del-color :del-media :add-component
    :del-component :restore-component :purge-component :add-typography
    :mod-typography :del-typography :set-tokens-lib :set-token :set-token-set
    :set-token-theme :set-tokens-status :set-own-tokens-status
    :rename-token-set-group :move-token-set :move-token-set-group
    :set-base-font-size :set-tokens-source :validate-shapes})

(defn- add-change-refs
  [ids {:keys [type obj object operations page objects color]}]
  (case type
    :add-obj
    (if (map? obj)
      (add-shape-refs ids obj)
      (invalid-revision-change type))

    :mod-obj
    (if (vector? operations)
      (reduce add-operation-refs ids operations)
      (invalid-revision-change type))

    :add-page
    (cond
      (nil? page) ids
      (map? page) (add-object-refs add-shape-refs ids (:objects page))
      :else (invalid-revision-change type))

    :mod-component
    (cond
      (nil? objects) ids
      (map? objects) (add-object-refs add-shape-refs ids objects)
      :else (invalid-revision-change type))

    (:add-media :mod-media)
    (conj ids (media-id (:id object)))

    (:add-color :mod-color)
    (if (map? color)
      (add-color-ref ids color)
      (invalid-revision-change type))

    (if (contains? non-media-change-types type)
      ids
      (invalid-revision-change type))))

(defn get-redo-media-ids
  "Read media IDs in redo changes without loading the file."
  [changes]
  (reduce add-change-refs #{} changes))

(defn- update-slot
  [data attr f]
  (if-some [old (get data attr)]
    (let [new (f old)]
      (if (identical? old new)
        data
        (assoc data attr new)))
    data))

(defn- remap-id
  [id-map id]
  (if-let [parsed (parse-media-id id)]
    (let [new (get id-map parsed id)]
      (if (= id new) id new))
    id))

(defn- remap-indexed
  [f items]
  (reduce-kv (fn [result k old]
               (let [new (f old)]
                 (if (identical? old new)
                   result
                   (assoc result k new))))
             items
             items))

(defn- remap-items
  [f items]
  (cond
    (vector? items) (remap-indexed f items)
    (or (sequential? items) (set? items))
    (let [result (mapv f items)]
      (if (every? true? (map identical? items result))
        items
        (with-meta (cond
                     (list? items) (into (empty items) (rseq result))
                     (set? items) (into (empty items) result)
                     :else (seq result))
          (meta items))))

    :else items))

(defn- remap-id-in
  [data attr replace-id]
  (update-slot data attr #(update-slot % :id replace-id)))

(defn- remap-shape-attrs
  [shape replace-id operation?]
  ;; Keep these paths in sync with add-shape-refs. Operation values also
  ;; follow the collection checks in add-operation-shape-refs.
  (letfn [(map-items [f items]
            (if (and operation? (not (get-operation-items items)))
              items
              (remap-items f items)))
          (remap-fills [attrs]
            (update-slot attrs :fills (partial map-items #(remap-id-in % :fill-image replace-id))))
          (remap-content [node]
            (if (map? node)
              (-> node
                  (remap-fills)
                  (update-slot :children #(map-items remap-content %)))
              node))]
    (-> shape
        (remap-id-in :metadata replace-id)
        (remap-id-in :fill-image replace-id)
        (remap-fills)
        (update-slot :strokes (partial map-items #(remap-id-in % :stroke-image replace-id)))
        (update-slot :content remap-content)
        (update-slot :position-data #(map-items remap-fills %)))))

(defn remap-shape-media-ids
  "Replace only redo-recognized media IDs in a shape using the old UUID to local
  UUID map. Leave the shape unchanged when no slot has a replacement."
  [shape id-map]
  (if (seq id-map)
    (remap-shape-attrs shape (partial remap-id id-map) false)
    shape))

(defn- remap-operation
  [replace-id {:keys [type attr] :as operation}]
  (case type
    :set (update-slot operation :val #(get (remap-shape-attrs {attr %} replace-id true) attr))
    :assign (update-slot operation :value #(remap-shape-attrs % replace-id true))
    operation))

(defn- remap-change
  [replace-id {:keys [type] :as change}]
  (letfn [(remap-shape [shape]
            (remap-shape-attrs shape replace-id false))
          (remap-objects [objects]
            (if (map? objects)
              (remap-indexed remap-shape objects)
              objects))
          (remap-operations [operations]
            (if (vector? operations)
              (remap-items (partial remap-operation replace-id) operations)
              operations))]
    (case type
      :add-obj (update-slot change :obj remap-shape)
      :mod-obj (update-slot change :operations remap-operations)
      :add-page (update-slot change :page #(update-slot % :objects remap-objects))
      :mod-component (update-slot change :objects remap-objects)
      (:add-media :mod-media) (remap-id-in change :object replace-id)
      :del-media (update-slot change :id replace-id)
      (:add-color :mod-color) (update-slot change :color #(remap-id-in % :image replace-id))
      change)))

(defn remap-redo-media-ids
  "Replace media IDs in the slots read by get-redo-media-ids, using a map from
  old UUIDs to local UUIDs. Also replace :del-media selectors using that map;
  they remove an entry rather than introduce a reference. Keep unaffected
  changes as-is."
  [changes id-map]
  (if (seq id-map)
    (let [remap (partial remap-change (partial remap-id id-map))]
      (if (vector? changes)
        (remap-indexed remap changes)
        (mapv remap changes)))
    changes))

(defn get-revision-media-ids
  [payload]
  (let [commits (:commits payload)]
    (when-not (and (map? payload) (vector? commits) (seq commits)
                   (every? (comp vector? :redo-changes) commits))
      (ex/raise :type :internal
                :code :invalid-revision-payload
                :hint "expected canonical revision commits with redo changes"))
    (get-redo-media-ids (eduction (mapcat :redo-changes) commits))))
