;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.common.files.media-refs
  (:require
   [app.common.exceptions :as ex]
   [app.common.uuid :as uuid]))

(def substitute-media
  {:name "Image" :width 1 :height 1 :mtype "image/png"})

(def ^:private substitute-png
  ;; 1 × 1 transparent RGBA PNG.
  [137 80 78 71 13 10 26 10 0 0 0 13 73 72 68 82
   0 0 0 1 0 0 0 1 8 6 0 0 0 31 21 196
   137 0 0 0 11 73 68 65 84 120 156 99 96 0 2 0
   0 5 0 1 122 94 171 63 0 0 0 0 73 69 78 68
   174 66 96 130])

(defn get-substitute-bytes
  []
  #?(:clj (byte-array (map unchecked-byte substitute-png))
     :cljs (js/Uint8Array. (clj->js substitute-png))))

(defn parse-id
  [id]
  (cond
    (uuid? id) id
    (string? id) (uuid/parse* id)))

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

(defn map-references
  "Transform image descriptors and optionally the media catalog of realized file
   data. Visit only persisted image slots; catalog updates control their keys
   separately from the descriptors."
  ([data replace-image]
   (map-references data replace-image identity))
  ([data replace-image replace-catalog]
   (letfn [(fills [value]
             (update-entry value :fills #(update-items % fill)))
           (fill [value]
             ;; Historical text and shape data can have one nested fills wrapper.
             (-> value
                 (update-entry :fill-image replace-image)
                 (update-entry :fills #(update-items % (fn [item] (update-entry item :fill-image replace-image))))))
           (paints [value]
             (-> value
                 (fills)
                 (update-entry :strokes
                               #(update-items % (fn [item] (update-entry item :stroke-image replace-image))))))
           (text-node [node]
             (-> node
                 (paints)
                 (update-entry :children #(update-items % text-node))))
           (shape [value]
             (let [type (:type value)]
               (cond-> (-> value
                           (paints)
                           (update-entry :fill-image replace-image)
                           (update-entry :stroke-image replace-image))
                 (or (= :image type)
                     (and (= :rect type) (some? (:svg-viewbox value))))
                 (update-entry :metadata replace-image)

                 (= :text type)
                 (-> (update-entry :content text-node)
                     (update-entry :position-data #(update-items % paints))))))
           (container [value]
             (update-entry value :objects #(update-values % shape)))]
     (-> data
         (update-entry :pages-index #(update-values % container))
         (update-entry :components #(update-values % container))
         (update-entry :colors #(update-values % (fn [color] (update-entry color :image replace-image))))
         (update-entry :media replace-catalog)))))

(defn- catalog-id
  [key entry]
  (when-let [id (parse-id key)]
    (when (= id (parse-id (:id entry)))
      id)))

(defn get-reference-ids
  "Read normalized image and catalog IDs. Invalid descriptor IDs are nil.
   Catalog entries with inconsistent keys do not identify a media row."
  [data]
  (let [ids (volatile! #{})]
    (map-references data (fn [image]
                           (vswap! ids conj (parse-id (:id image)))
                           image))
    {:images @ids
     :catalog (into #{} (keep (fn [[k entry]] (catalog-id k entry))) (:media data))}))

(defn relink-references
  "Use the resolved media rows for this file. Missing catalog-only entries
   are omitted. Image slots must have a real or substitute row."
  [data rows substitutes]
  (map-references
   data
   (fn [image]
     (let [id  (parse-id (:id image))
           row (get rows id)]
       (when-not (uuid? (:id row))
         (ex/raise :type :internal
                   :code :unresolved-file-media
                   :hint "file image has no resolved media row"))
       (if (contains? substitutes id)
         (merge (select-keys image [:keep-aspect-ratio :transform])
                (select-keys substitute-media [:width :height :mtype])
                {:id (:id row)})
         (assoc image :id (:id row)))))
   (fn [catalog]
     (reduce-kv
      (fn [result key entry]
        (if-let [id (catalog-id key entry)]
          (if-let [row (get rows id)]
            (let [item (if (contains? substitutes id)
                         row
                         (merge entry (select-keys row [:id :file-id :media-id :thumbnail-id])))]
              (assoc result (:id row)
                     (cond-> item
                       (nil? (:thumbnail-id row)) (dissoc :thumbnail-id))))
            result)
          result))
      (empty catalog)
      catalog))))
