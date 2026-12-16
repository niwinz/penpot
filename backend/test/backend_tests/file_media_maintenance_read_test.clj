;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-maintenance-read-test
  (:require
   [app.common.uuid :as uuid]
   [clojure.test :as t]
   [maintenance.file-media.source :as src]))

(t/deftest recognizes-only-exact-image-slots
  (let [ids (repeatedly 8 uuid/next)
        [svg fill stroke text position color catalog unrelated] ids
        data {:pages-index
              {uuid/zero {:objects
                          {svg {:type :rect :svg-viewbox {}
                                :metadata {:id svg}
                                :fills [{:fills [{:fill-image {:id fill}}]}]
                                :strokes [{:stroke-image {:id stroke}}]}
                           text {:type :text
                                 :content {:children [{:fills [{:fill-image {:id text}}]}]}
                                 :position-data [{:strokes [{:stroke-image {:id position}}]}]}
                           unrelated {:type :rect :metadata {:id unrelated}}}}}
              :components {color {:deleted true :objects {color {:type :image :metadata {:id color}}}}}
              :colors {color {:image {:id color}}}
              :media {catalog {:id (str catalog)}}}]
    (t/is (= (set (butlast ids)) (src/get-image-ids data)))))

(t/deftest inconsistent-catalog-is-not-missing-media
  (t/is (thrown? clojure.lang.ExceptionInfo
                 (src/get-image-ids {:media {(uuid/next) {:id (uuid/next)}}}))))

(t/deftest classification-uses-owner-not-storage
  (let [[owner other local foreign missing bytes] (repeatedly 6 uuid/next)
        rows {local {:id local :file-id owner :media-id bytes}
              foreign {:id foreign :file-id other :media-id bytes :deleted-at :marked}}]
    (t/is (= {:foreign-media-ids [foreign] :missing-media-ids [missing]}
             (src/classify owner #{local foreign missing} rows)))))
