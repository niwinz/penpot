;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns common-tests.files.media-refs-test
  (:require
   [app.common.files.media-refs :as media]
   [app.common.uuid :as uuid]
   [clojure.test :as t]))

(def ^:private image-id (uuid/custom 1 1))
(def ^:private local-id (uuid/custom 1 2))
(def ^:private page-id (uuid/custom 1 3))
(def ^:private shape-id (uuid/custom 1 4))
(def ^:private component-id (uuid/custom 1 5))

(def ^:private image
  {:id image-id :width 60 :height 40 :mtype "image/svg+xml"})

(def ^:private replacement
  {:id local-id :width 1 :height 1 :mtype "image/png"})

(defn- map-page-shape
  [shape replace-image]
  (-> {:pages-index {page-id {:objects {shape-id shape}}}}
      (media/map-references replace-image)
      (get-in [:pages-index page-id :objects shape-id])))

(t/deftest remap-direct-images-fills-and-strokes
  (let [shape  {:type :image
                :metadata image
                :fills [{:fill-image image :fill-opacity 0.5}]
                :strokes [{:stroke-image image :stroke-width 2}]}
        result (map-page-shape shape #(assoc % :id local-id))]
    (t/is (= (assoc image :id local-id) (:metadata result)))
    (t/is (= [{:fill-image (assoc image :id local-id) :fill-opacity 0.5}]
             (:fills result)))
    (t/is (= [{:stroke-image (assoc image :id local-id) :stroke-width 2}]
             (:strokes result)))
    (t/is (uuid? (-> result :metadata :id)))))

(t/deftest replace-both-svg-image-descriptors-without-changing-geometry
  (let [shape  {:type :rect
                :width 60
                :height 40
                :svg-viewbox {:x 0 :y 0 :width 60 :height 40}
                :metadata image
                :fills [{:fill-image image :fill-opacity 0.5}]}
        result (map-page-shape shape (constantly replacement))]
    (t/is (= replacement (:metadata result)))
    (t/is (= [{:fill-image replacement :fill-opacity 0.5}] (:fills result)))
    (t/is (= (select-keys shape [:width :height :svg-viewbox])
             (select-keys result [:width :height :svg-viewbox])))))

(t/deftest remap-legacy-image-slots
  (let [shape  {:type :rect
                :fill-image image
                :stroke-image image
                :fills (list {:fills (list {:fill-image (assoc image :id (str image-id))})})}
        result (map-page-shape shape #(assoc % :id local-id))]
    (t/is (= local-id (-> result :fill-image :id)))
    (t/is (= local-id (-> result :stroke-image :id)))
    (t/is (= (list {:fills (list {:fill-image (assoc image :id local-id)})})
             (:fills result)))
    (t/is (list? (:fills result)))
    (t/is (list? (-> result :fills first :fills)))))

(t/deftest replace-images-in-text-content-and-position-data
  (let [shape  {:type :text
                :content {:children [{:children [{:children [{:text "Text"
                                                              :fills [{:fill-image image}]}]}]}]}
                :position-data [{:fills [{:fill-image image}]
                                 :strokes [{:stroke-image image}]}]}
        result (map-page-shape shape (constantly replacement))]
    (t/is (= {:text "Text" :fills [{:fill-image replacement}]}
             (get-in result [:content :children 0 :children 0 :children 0])))
    (t/is (= [{:fills [{:fill-image replacement}]
               :strokes [{:stroke-image replacement}]}]
             (:position-data result)))))

(t/deftest replace-images-in-deleted-components
  (let [data   {:components {component-id {:deleted true
                                           :objects {shape-id {:type :image :metadata image}}}}}
        result (media/map-references data (constantly replacement))]
    (t/is (= replacement
             (get-in result [:components component-id :objects shape-id :metadata])))))

(t/deftest remap-color-images-and-catalog-separately
  (let [data   {:colors {shape-id {:id shape-id :image image}}
                :media {image-id (assoc image :name "Catalog entry")}}
        result (media/map-references data
                                     (constantly replacement)
                                     (fn [catalog]
                                       {local-id (assoc (get catalog image-id) :id local-id)}))]
    (t/is (= replacement (get-in result [:colors shape-id :image])))
    (t/is (= {local-id (assoc image :id local-id :name "Catalog entry")}
             (:media result)))))

(t/deftest leaves-non-image-data-untouched
  (let [shape {:id image-id
               :type :rect
               :metadata image
               :component-file image-id
               :fills [{:fill-color-ref-file image-id}]
               :plugin-data {:example {:fill-image image}}}]
    (t/is (identical? shape (map-page-shape shape (constantly replacement))))))

(t/deftest collect-valid-catalog-ids-separately-from-image-ids
  (let [catalog-id (uuid/custom 1 6)
        invalid-id (uuid/custom 1 7)
        data       {:colors {shape-id {:image (assoc image :id (str image-id))}}
                    :media {catalog-id {:id catalog-id}
                            invalid-id {:id image-id}}}]
    (t/is (= {:images #{image-id} :catalog #{catalog-id}}
             (media/get-reference-ids data)))))

(t/deftest relink-a-substitute-without-retaining-source-metadata
  (let [catalog-id (uuid/custom 1 6)
        storage-id (uuid/custom 1 7)
        original   (assoc image :name "Old image" :url "https://example.test/old.svg"
                          :keep-aspect-ratio true :transform {:x 2 :width 12})
        data       {:colors {shape-id {:image original}}
                    :media {image-id (assoc image :name "Old asset")
                            catalog-id {:id catalog-id}}}
        row        {:id local-id :file-id page-id :media-id storage-id
                    :name "Image" :width 1 :height 1 :mtype "image/png"}
        result     (media/relink-references data {image-id row} #{image-id})]
    (t/is (= (assoc replacement :keep-aspect-ratio true :transform {:x 2 :width 12})
             (get-in result [:colors shape-id :image])))
    (t/is (= {local-id row} (:media result)))))

(t/deftest relink-an-available-catalog-image-with-the-final-storage-pointers
  (let [storage-id (uuid/custom 1 6)
        thumbnail  (uuid/custom 1 7)
        data       {:media {image-id (assoc image :thumbnail-id thumbnail)}}
        row        {:id local-id :file-id page-id :media-id storage-id}
        result     (media/relink-references data {image-id row} #{})]
    (t/is (= {local-id (merge image row)} (:media result)))))
