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
    :set-base-font-size :set-tokens-source})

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

(defn get-revision-media-ids
  [payload]
  (let [commits (:commits payload)]
    (when-not (and (map? payload) (vector? commits) (seq commits)
                   (every? (comp vector? :redo-changes) commits))
      (ex/raise :type :internal
                :code :invalid-revision-payload
                :hint "expected canonical revision commits with redo changes"))
    (transduce (mapcat :redo-changes) (completing add-change-refs) #{} commits)))
