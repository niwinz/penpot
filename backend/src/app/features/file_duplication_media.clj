;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-duplication-media
  (:require
   [app.common.exceptions :as ex]
   [app.common.uuid :as uuid]
   [app.features.file-media-availability :as availability]))

(defn- reject-unavailable-media
  []
  (ex/raise :type :validation
            :code :duplicate-media-unavailable
            :hint "a duplicate image is unavailable"))

(defn- media-id
  [id]
  (or (cond
        (uuid? id) id
        (string? id) (uuid/parse* id))
      (reject-unavailable-media)))

(defn- update-entry
  [value k f]
  (if-some [current (get value k)]
    (let [updated (f current)]
      (if (identical? current updated) value (assoc value k updated)))
    value))

(defn- update-values
  [entries f]
  (reduce (fn [result [id _]] (update-entry result id f)) entries entries))

(defn- update-items
  [items f]
  (cond
    (vector? items)
    (reduce-kv (fn [result index _] (update-entry result index f)) items items)

    (sequential? items)
    (let [result (mapv f items)]
      (if (every? true? (map identical? items result))
        items
        (with-meta (if (list? items) (into (empty items) (rseq result)) (seq result))
          (meta items))))

    :else items))

(defn- map-image-refs
  "Visit only persisted image slots, not references to other entities.
   `data` has already been realized, including pages and components."
  [data replace-id replace-catalog]
  (letfn [(image [value]
            (update-entry value :id replace-id))
          (fills [value]
            (update-entry value :fills #(update-items % fill)))
          (fill [value]
            ;; Historical text and shape data can have one nested fills wrapper.
            (-> value
                (update-entry :fill-image image)
                (update-entry :fills #(update-items % (fn [item] (update-entry item :fill-image image))))))
          (paints [value]
            (-> value
                (fills)
                (update-entry :strokes
                              #(update-items % (fn [item] (update-entry item :stroke-image image))))))
          (text-node [node]
            (-> node
                (paints)
                (update-entry :children #(update-items % text-node))))
          (shape [value]
            (let [type (:type value)]
              (cond-> (-> value
                          (paints)
                          (update-entry :fill-image image)
                          (update-entry :stroke-image image))
                (or (= :image type)
                    (and (= :rect type) (some? (:svg-viewbox value))))
                (update-entry :metadata image)

                (= :text type)
                (-> (update-entry :content text-node)
                    (update-entry :position-data #(update-items % paints))))))
          (container [value]
            (update-entry value :objects #(update-values % shape)))]
    (-> data
        (update-entry :pages-index #(update-values % container))
        (update-entry :components #(update-values % container))
        (update-entry :colors #(update-values % (fn [color] (update-entry color :image image))))
        (update-entry :media replace-catalog))))

(defn get-reference-ids
  [data]
  (let [ids (volatile! #{})]
    (map-image-refs
     data
     (fn [id]
       (vswap! ids conj (media-id id))
       id)
     (fn [entries]
       (doseq [[id entry] entries]
         (let [id (media-id id)]
           (when-not (= id (media-id (:id entry)))
             (reject-unavailable-media))
           (vswap! ids conj id)))
       entries))
    @ids))

(defn get-media-rows
  [cfg references lock]
  (availability/get-media-rows cfg (into #{} cat (vals references)) lock reject-unavailable-media))

(defn get-foreign-owners
  [references rows]
  (let [owners (into {} (map (juxt :id :file-id)) rows)]
    (into #{}
          (mapcat (fn [[file-id ids]]
                    (remove #{file-id} (map owners ids))))
          references)))

(defn check-owners
  [owners can-read-source?]
  (doseq [owner (sort owners)]
    (when-not (can-read-source? owner)
      (reject-unavailable-media))))

(defn get-object-plan
  [cfg rows lock]
  (availability/get-object-plan cfg rows rows lock reject-unavailable-media))

(defn probe-objects
  [cfg plan]
  (availability/probe-objects cfg plan reject-unavailable-media))

(defn revalidate-plan
  [preflight plan]
  (availability/revalidate-plan preflight plan reject-unavailable-media))

(defn prepare-copy
  "Give this destination its own media IDs and reuse the verified storage bytes.
   Return the remapped file and the rows to insert after it."
  [{:keys [id data] :as file} timestamp plan ids]
  (let [copies  (into {}
                      (map (fn [source-id]
                             (let [{:keys [thumbnail-id] :as row} (get-in plan [:media source-id])]
                               [source-id (assoc row :id (uuid/next) :file-id id
                                                 :created-at timestamp
                                                 :thumbnail-id (when (get (:objects plan) thumbnail-id)
                                                                 thumbnail-id))])))
                      (sort ids))
        data    (map-image-refs
                 data
                 (fn [id] (:id (get copies (media-id id))))
                 (fn [entries]
                   (reduce-kv
                    (fn [result id entry]
                      (let [row (get copies (media-id id))]
                        (assoc result (:id row)
                               (cond-> (merge entry (select-keys row [:id :file-id :media-id :thumbnail-id]))
                                 (nil? (:thumbnail-id row)) (dissoc :thumbnail-id)))))
                    (empty entries)
                    entries)))]
    [(assoc file :data data) (vals copies)]))
