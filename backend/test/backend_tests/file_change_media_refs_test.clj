;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-change-media-refs-test
  (:require
   [app.features.file-change-media-refs :as refs]
   [clojure.test :as t]))

(def ^:private previous-id #uuid "7e6eb6c1-d4dd-48d9-8a5f-ce3f2b733e40")
(def ^:private local-id #uuid "0557c52a-d63a-4fd9-b714-52b1791211a2")
(def ^:private other-id #uuid "233fe29a-e881-4c73-b4a0-22b47f343496")
(def ^:private id-map {previous-id local-id})

(t/deftest shape-validation-markers-do-not-reference-media
  (let [marker  {:type :validate-shapes :page-id local-id :shape-ids [previous-id] :context "test"}
        changes [marker]]
    (t/is (= #{} (refs/get-redo-media-ids changes)))
    (t/is (identical? marker (first (refs/remap-redo-media-ids changes id-map))))))

(t/deftest remap-shape-media-slots
  (let [image       {:id previous-id :name "Picture"}
        shape       {:type :rect
                     :id previous-id
                     :svg-viewbox {:x 0 :y 0 :width 50 :height 50}
                     :shapes [previous-id]
                     :component-file previous-id
                     :metadata image
                     :fill-image image
                     :fills [{:fill-image image
                              :fill-color-ref-file previous-id}
                             {:fill-image {:id other-id}}]
                     :strokes [{:stroke-image image
                                :stroke-color-ref-file previous-id}]
                     :plugin-data {:fills [{:fill-image image}]
                                   :file-id previous-id}}
        expected    (-> shape
                        (assoc-in [:metadata :id] local-id)
                        (assoc-in [:fill-image :id] local-id)
                        (assoc-in [:fills 0 :fill-image :id] local-id)
                        (assoc-in [:strokes 0 :stroke-image :id] local-id))
        change      {:type :add-obj :page-id previous-id :id previous-id :obj shape}
        [rewritten] (refs/remap-redo-media-ids [change] id-map)]
    (t/is (= expected (refs/remap-shape-media-ids shape id-map)))
    (t/is (= (assoc change :obj expected) rewritten))
    (t/is (= #{local-id other-id} (refs/get-redo-media-ids [rewritten])))))

(t/deftest remap-text-content-and-position-data
  (let [image    {:id (str previous-id)}
        fill     {:fill-image image}
        text     {:text "Hello"
                  :fills [fill]
                  :plugin-data {:children [{:fills [fill]}]}}
        content  {:type "root"
                  :children [{:type "paragraph-set"
                              :children [{:type "paragraph"
                                          :children [text]}]}]}
        shape    {:type :text :content content :position-data [{:fills [fill]}]}
        change   {:type :add-obj :obj shape}
        expected (-> shape
                     (assoc-in [:content :children 0 :children 0 :children 0 :fills 0 :fill-image :id]
                               local-id)
                     (assoc-in [:position-data 0 :fills 0 :fill-image :id] local-id))]
    (t/is (= expected (refs/remap-shape-media-ids shape id-map)))
    (t/is (= [(assoc change :obj expected)] (refs/remap-redo-media-ids [change] id-map)))
    (t/is (= #{local-id} (refs/get-redo-media-ids [(assoc change :obj expected)])))))

(t/deftest remap-page-and-component-objects
  (let [shape   {:id previous-id :fill-image {:id previous-id}}
        objects (with-meta {previous-id shape other-id {:id other-id}} {:index :kept})
        changes [{:type :add-page :page {:id previous-id :objects objects}}
                 {:type :mod-component :id previous-id :objects objects}]
        result  (refs/remap-redo-media-ids changes id-map)]
    (t/is (= (-> changes
                 (assoc-in [0 :page :objects previous-id :fill-image :id] local-id)
                 (assoc-in [1 :objects previous-id :fill-image :id] local-id))
             result))
    (t/is (= {:index :kept} (meta (get-in result [0 :page :objects]))))
    (t/is (identical? (get objects other-id) (get-in result [1 :objects other-id])))
    (t/is (= #{local-id} (refs/get-redo-media-ids result)))))

(t/deftest remap-operation-media-slots
  (let [set-fill   {:type :set :attr :fill-image :val {:id previous-id}}
        set-positions {:type :set :attr :position-data
                       :val [{:fills [{:fill-image {:id previous-id}}]}]}
        assign     {:type :assign
                    :value {:metadata {:id (str previous-id)}
                            :component-file previous-id
                            :content {:children [{:fills [{:fill-image {:id previous-id}}]}]}
                            :strokes [{:stroke-image {:id previous-id}}]}}
        set-link   {:type :set :attr :component-file :val previous-id}
        clear-fill {:type :set :attr :fill-image :val nil}
        change     {:type :mod-obj
                    :id previous-id
                    :operations [set-fill set-positions assign set-link clear-fill]}
        result     (refs/remap-redo-media-ids [change] id-map)]
    ;; The first value is still part of the redo, even though a later op clears it.
    (t/is (= [(-> change
                  (assoc-in [:operations 0 :val :id] local-id)
                  (assoc-in [:operations 1 :val 0 :fills 0 :fill-image :id] local-id)
                  (assoc-in [:operations 2 :value :metadata :id] local-id)
                  (assoc-in [:operations 2 :value :content :children 0 :fills 0 :fill-image :id]
                            local-id)
                  (assoc-in [:operations 2 :value :strokes 0 :stroke-image :id] local-id))]
             result))
    (t/is (identical? set-link (get-in result [0 :operations 3])))
    (t/is (identical? clear-fill (get-in result [0 :operations 4])))
    (t/is (= #{local-id} (refs/get-redo-media-ids result)))))

(t/deftest remap-color-images
  (let [color   {:id previous-id :file-id previous-id :image {:id previous-id}}
        changes [{:type :add-color :color color} {:type :mod-color :color color}]
        result  (refs/remap-redo-media-ids changes id-map)]
    (t/is (= (-> changes
                 (assoc-in [0 :color :image :id] local-id)
                 (assoc-in [1 :color :image :id] local-id))
             result))
    (t/is (= #{local-id} (refs/get-redo-media-ids result)))))

(t/deftest remap-media-objects
  (let [media   {:id previous-id :file-id previous-id :name "Picture"}
        changes [{:type :add-media :object media} {:type :mod-media :object media}]
        result  (refs/remap-redo-media-ids changes id-map)]
    (t/is (= (-> changes (assoc-in [0 :object :id] local-id) (assoc-in [1 :object :id] local-id))
             result))
    (t/is (= #{local-id} (refs/get-redo-media-ids result)))))

(t/deftest remap-media-deletion-selector
  (let [add     {:type :add-media :object {:id previous-id}}
        delete  {:type :del-media :id previous-id}
        changes [add delete]
        result  (refs/remap-redo-media-ids changes id-map)]
    (t/is (= [(assoc-in add [:object :id] local-id) (assoc delete :id local-id)] result))
    (t/is (empty? (refs/get-redo-media-ids [delete])))
    (t/is (empty? (refs/get-redo-media-ids [(second result)])))))

(t/deftest preserve-unremapped-changes
  (let [shape      {:id previous-id
                    :strokes [{:stroke-image {:id other-id}}]
                    :stroke-image {:id previous-id}
                    :fills [{:fills [{:fill-image {:id previous-id}}]}]}
        add-obj    {:type :add-obj :obj shape}
        plugin     {:type :set-plugin-data :value {:image {:id previous-id}}}
        delete     {:type :del-media :id other-id}
        add-page   {:type :add-page :id previous-id}
        component  {:type :mod-component :id previous-id :objects nil}
        op-change  {:type :mod-obj
                    :operations [{:type :set :attr :fills :val {:fill-image {:id previous-id}}}
                                 {:type :set :attr :fill-image :val {:id "invalid"}}]}
        changes    [add-obj plugin delete add-page component op-change]
        result     (refs/remap-redo-media-ids changes id-map)]
    (t/is (= #{other-id} (refs/get-redo-media-ids changes)))
    (t/is (identical? shape (refs/remap-shape-media-ids shape id-map)))
    (t/is (= result changes))
    (t/is (every? true? (map identical? changes result)))
    (t/is (identical? changes (refs/remap-redo-media-ids changes {})))))
