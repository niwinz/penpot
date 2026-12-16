;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns frontend-tests.data.workspace-clipboard-copy-test
  (:require
   [app.common.data :as d]
   [app.common.geom.point :as gpt]
   [app.common.test-helpers.compositions :as ctho]
   [app.common.test-helpers.files :as cthf]
   [app.common.test-helpers.ids-map :as cthi]
   [app.common.test-helpers.shapes :as cths]
   [app.common.transit :as transit]
   [app.common.types.text :as txt]
   [app.common.uuid :as uuid]
   [app.main.data.changes :as dch]
   [app.main.data.helpers :as dsh]
   [app.main.data.notifications :as ntf]
   [app.main.data.workspace.clipboard :as dwcp]
   [app.main.data.workspace.undo :as dwu]
   [app.main.repo :as rp]
   [app.main.router :as rt]
   [app.main.streams :as ms]
   [app.util.clipboard :as clipboard]
   [app.util.http :as http]
   [app.util.i18n :refer [tr]]
   [app.util.webapi :as wapi]
   [beicon.v2.core :as rx]
   [cljs.test :as t :include-macros true]
   [cuerdas.core :as str]
   [frontend-tests.helpers.async :as async]
   [frontend-tests.helpers.mock :as mock]
   [frontend-tests.helpers.state :as ths]
   [frontend-tests.helpers.wasm :as thw]
   [frontend-tests.tokens.helpers.state :as tohs]
   [potok.v2.core :as ptk]))

(t/use-fixtures :each {:before cthi/reset-idmap!})

(def ^:private current-href "https://penpot.test/#/workspace")

(defn- reject-write
  []
  (js/Promise.reject (js/Error. "Clipboard API is unavailable. (stub)")))

(defn- resolve-write
  []
  (js/Promise.resolve nil))

(defn- ^:async run-copy
  "Runs the watch of `event` with every clipboard write returning
  `(write)`. Resolves to the events it emits and the texts written.

  Options: `:selected-text`, the text selected in the page (default
  \"selected text\"); `:select-rect`, select a rectangle; and
  `:clipboard-item`, expose a `ClipboardItem` so the shape and props
  copies take their `clipboard.write` branch instead of the fallback."
  [event write & {:keys [selected-text select-rect clipboard-item file]
                  :or {selected-text "selected text"}}]
  (let [file    (or file (-> (cthf/sample-file :file1)
                             (cths/add-sample-shape :rect1)))
        store   (ths/setup-store file)
        state   (cond-> @store
                  select-rect
                  (assoc-in [:workspace-local :selected] #{(cthi/id :rect1)}))
        emitted (atom [])
        written (atom [])]
    (when clipboard-item
      (unchecked-set js/globalThis "ClipboardItem" (fn [])))
    (try
      (await (mock/with-mocks*
               {clipboard/to-clipboard (mock/stub (fn [text]
                                                    (swap! written conj text)
                                                    (write)))
                clipboard/to-clipboard-promise (mock/stub (fn [_mime _promise]
                                                            (swap! written conj :clipboard-item)
                                                            (write)))
                http/send! (mock/stub (fn [_] (rx/of {:body (js/Blob.)})))
                wapi/read-file-as-data-url (mock/stub (fn [_] (rx/of "data:image/png;base64,AA==")))
                rt/get-current-href (mock/stub (constantly current-href))
                wapi/get-current-selected-text (mock/stub (constantly selected-text))}
               (await (async/observe (ptk/watch event state (rx/empty))
                                     :on-next #(swap! emitted conj %)))))
      (finally
        (when clipboard-item
          (js-delete js/globalThis "ClipboardItem"))))
    {:events @emitted :written @written}))

(defn- error-toast?
  [event]
  (and (= ::ntf/show (ptk/type event))
       (= :error (get-in (ptk/update event {}) [:notification :level]))))

(t/deftest ^:async a-rejected-copy-id-shows-an-error
  (let [{:keys [events]} (await (run-copy (dwcp/copy-id-to-clipboard "id") reject-write))]
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-copied-id-shows-the-translated-info
  (let [{:keys [events written]} (await (run-copy (dwcp/copy-id-to-clipboard "id") resolve-write))
        notification (:notification (ptk/update (first events) {}))]
    (t/is (= ["id"] written))
    (t/is (= 1 (count events)))
    (t/is (= :info (:level notification)))
    (t/is (= (tr "workspace.clipboard.id-copied") (:content notification)))))

(t/deftest ^:async a-rejected-copy-link-shows-an-error
  (let [{:keys [events]} (await (run-copy (dwcp/copy-link-to-clipboard) reject-write))]
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-copied-link-emits-nothing
  (let [{:keys [events written]} (await (run-copy (dwcp/copy-link-to-clipboard) resolve-write))]
    (t/is (= [current-href] written))
    (t/is (empty? events))))

(t/deftest ^:async a-rejected-copy-as-css-shows-an-error
  (let [{:keys [events]} (await (run-copy (dwcp/copy-selected-css) reject-write))]
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-copied-css-emits-nothing
  (let [{:keys [events written]} (await (run-copy (dwcp/copy-selected-css) resolve-write))]
    (t/is (= 1 (count written)))
    (t/is (empty? events))))

(t/deftest ^:async a-rejected-copy-as-text-shows-an-error
  (let [{:keys [events]} (await (run-copy (dwcp/copy-selected-text) reject-write))]
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-copied-text-emits-nothing
  (let [{:keys [events written]} (await (run-copy (dwcp/copy-selected-text) resolve-write))]
    (t/is (= 1 (count written)))
    (t/is (empty? events))))

(t/deftest ^:async a-rejected-copy-of-a-text-selection-shows-an-error
  (let [{:keys [events written]} (await (run-copy (dwcp/copy-selected) reject-write))]
    (t/is (= ["selected text"] written))
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-copied-text-selection-emits-nothing
  (let [{:keys [events written]} (await (run-copy (dwcp/copy-selected) resolve-write))]
    (t/is (= ["selected text"] written))
    (t/is (empty? events))))

(t/deftest ^:async a-rejected-copy-of-shapes-shows-an-error
  ;; Without `ClipboardItem`: the fallback writes the encoded shapes
  (let [{:keys [events written]}
        (await (run-copy (dwcp/copy-selected) reject-write
                         :selected-text "" :select-rect true))]
    (t/is (= 1 (count written)))
    (t/is (string? (first written)))
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-copied-shape-selection-emits-nothing
  (let [{:keys [events written]}
        (await (run-copy (dwcp/copy-selected) resolve-write
                         :selected-text "" :select-rect true))]
    (t/is (= 1 (count written)))
    (t/is (empty? events))))

(t/deftest ^:async a-rejected-clipboard-item-copy-of-shapes-shows-an-error
  (let [{:keys [events written]}
        (await (run-copy (dwcp/copy-selected) reject-write
                         :selected-text "" :select-rect true :clipboard-item true))]
    (t/is (= [:clipboard-item] written))
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async a-rejected-copy-of-props-shows-an-error
  ;; Without `ClipboardItem`: the fallback writes the encoded props
  (let [{:keys [events written]}
        (await (run-copy (dwcp/copy-selected-props) reject-write :select-rect true))]
    (t/is (= 1 (count written)))
    (t/is (string? (first written)))
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(t/deftest ^:async copied-props-emit-nothing
  (let [{:keys [events written]}
        (await (run-copy (dwcp/copy-selected-props) resolve-write :select-rect true))]
    (t/is (= 1 (count written)))
    (t/is (empty? events))))

(t/deftest ^:async a-rejected-clipboard-item-copy-of-props-shows-an-error
  (let [{:keys [events written]}
        (await (run-copy (dwcp/copy-selected-props) reject-write
                         :select-rect true :clipboard-item true))]
    (t/is (= [:clipboard-item] written))
    (t/is (= 1 (count events)))
    (t/is (error-toast? (first events)))))

(defn- image
  [id]
  {:id id :name "Clipboard image" :width 20 :height 20 :mtype "image/png"})

(defn- image-bytes
  [media name]
  (assoc media :name name :data "data:image/png;base64,AA=="))

(t/deftest ^:async copy-shape-includes-svg-image-metadata-without-a-fill
  (let [media             (image (uuid/next))
        file              (-> (cthf/sample-file :file1)
                              (cths/add-sample-shape :rect1 :metadata media :fills []
                                                     :svg-viewbox {:x 0 :y 0 :width 20 :height 20}))
        {:keys [written]} (await (run-copy (dwcp/copy-selected) resolve-write
                                           :file file :selected-text "" :select-rect true))
        payload           (some-> written first transit/decode-str)]
    (t/is (= #{(:id media)} (into #{} (map :id) (:images payload))))))

(defn- props-payload
  [fills strokes images]
  {:type :copied-props :features #{"components/v2"} :version 1
   :props {:fills (mapv #(hash-map :fill-image % :fill-opacity 1) fills)
           :strokes (mapv #(hash-map :stroke-image % :stroke-width 1
                                     :stroke-alignment :center :stroke-style :solid)
                          strokes)}
   :images images})

(defn- shapes-payload
  [file-id shapes images]
  {:type :copied-shapes :features #{"components/v2"} :version 1 :file-id file-id
   :selected (into (d/ordered-set) (map :id) shapes)
   :objects (d/index-by :id shapes)
   :images images})

(defn- svg-image-shape
  [media]
  (cths/sample-shape nil :name "SVG image"
                     :metadata media :fills [{:fill-image media :fill-opacity 1}]
                     :svg-viewbox {:x 0 :y 0 :width 20 :height 20}))

(defn- get-commit-changes
  [events]
  (some->> events (filter dch/commit?) first deref :redo-changes))

(defn- get-notice
  [events]
  (some #(when (ptk/type? ::ntf/show %) (:notification (ptk/update % {}))) events))

(defn- no-paste?
  [events]
  (not-any? #(or (dch/commit? %)
                 (ptk/type? ::dwu/start-undo-transaction %)
                 (ptk/type? :layout/update %)
                 (ptk/type? :app.main.data.workspace.selection/select-shapes %))
            events))

(defn- set-page
  [state page-id]
  ;; Mirror the page snapshot created by initialize-page* on every visit.
  (assoc state :current-page-id page-id
         :workspace-trimmed-page {:id page-id :name "Page"}))

(defn- setup-paste-store
  [text]
  (let [file  (-> (cthf/sample-file :destination :page-label :original)
                  (cthf/add-sample-page :other-page)
                  (cthf/switch-to-page :original))
        file  (if text
                (ctho/add-frame-with-text file :frame :target "Image fill")
                (cths/add-sample-shape file :target))
        other (cthf/sample-file :other-file :page-label :other-file-page)
        store (ths/setup-store file {:renderer (if text :wasm :svg) :libraries [other]})]
    (ptk/emit! store #(-> %
                          (set-page (cthi/id :original))
                          (assoc :workspace-load-id (uuid/next))
                          (assoc-in [:workspace-local :selected] (d/ordered-set (cthi/id :target)))))
    store))

(defn- switch-paste-target
  [store change]
  (case change
    :file (ptk/emit! store #(-> %
                                (assoc :current-file-id (cthi/id :other-file)
                                       :workspace-load-id (uuid/next))
                                (set-page (cthi/id :other-file-page))))
    :page (ptk/emit! store #(set-page % (cthi/id :other-page)))
    :page-round-trip (ptk/emit! store #(set-page % (cthi/id :other-page))
                                #(set-page % (cthi/id :original)))
    :load (ptk/emit! store #(assoc % :workspace-load-id (uuid/next)))
    :vern (ptk/emit! store #(update-in % [:files (cthi/id :destination) :vern] (fnil inc 0)))
    :restore (ptk/emit! store #(assoc-in % [:workspace-versions :restore]
                                         {:phase :draining
                                          :opening (select-keys % [:current-file-id :workspace-load-id])}))
    :selection (ptk/emit! store #(assoc-in % [:workspace-local :selected] (d/ordered-set)))
    nil))

(defn- ^:async run-paste
  "Watch the actual store events. Retain a read or RPC in a subject while changing the destination."
  [make-payload & {:keys [entry hold change owned upload text]
                   :or {entry dwcp/paste-from-clipboard owned (rx/of [])}}]
  (let [store    (setup-paste-store text)
        payload  (make-payload (:current-file-id @store))
        encoded  (transit/encode-str payload)
        read-bus (rx/subject)
        rpc-bus  (rx/subject)
        requests (atom [])
        events   (atom [])
        started  (atom nil)
        mounted  (rx/subject)
        start    (fn [phase]
                   (reset! started phase)
                   (rx/push! mounted phase))
        sub      (rx/subs! #(swap! events conj %) (ptk/input-stream store))
        mouse    @ms/mouse-position
        uploaded (or upload (rx/of {:id (uuid/next)}))
        read     (fn []
                   (if (= hold :read)
                     (let [answer (async/->promise read-bus)]
                       (start :read)
                       answer)
                     (js/Promise.resolve encoded)))
        blob     #js {:type "application/transit+json" :text read}]
    (rx/push! ms/mouse-position (gpt/point 40 40))
    (try
      (await (mock/with-mocks*
               {clipboard/from-navigator (mock/stub (fn [_] (rx/of blob)))
                clipboard/from-synthetic-clipboard-event (mock/stub (fn [_ _] (rx/of blob)))
                rp/cmd! (mock/stub (fn [cmd params]
                                     (swap! requests conj [cmd params])
                                     (let [phase (if (= cmd :get-owned-file-media-ids) :ownership :upload)]
                                       (if (= phase hold)
                                         (do (start phase) rpc-bus)
                                         (if (= phase :ownership) owned uploaded)))))}
               (ptk/emit! store (tohs/watch-undo-stack) (entry))
               (when hold
                 (await (async/wait-for #(= hold @started) "the held clipboard read or RPC starts"
                                        {:signal mounted :timeout-ms 1000}))
                 (switch-paste-target store change)
                 (case hold
                   :read (rx/push! read-bus encoded)
                   :ownership (rx/push! rpc-bus [])
                   :upload (rx/push! rpc-bus {:id (uuid/next)}))
                 (rx/end! rpc-bus))
               (await (async/settle))
               (when text
                 (await (async/wait-for-store store
                                              #(nil? (get-in @store [:workspace-undo :transaction]))
                                              "the text paste's undo transaction closes")))))
      {:events @events :requests @requests :state @store}
      (finally
        (rx/dispose! sub)
        (ptk/emit! store ::tohs/watch-undo-stack)
        (rx/push! ms/mouse-position mouse)))))

(t/deftest ^:async cross-file-paste-relinks-all-image-slots-in-the-first-commit
  (let [source   (uuid/next)
        media    (image (uuid/next))
        other    (uuid/next)
        local    (uuid/next)
        shapes   [(svg-image-shape media)
                  (cths/sample-shape nil :name "Bitmap" :type :image :metadata media)
                  (cths/sample-shape nil :name "Image path" :fill-image media)
                  (cths/sample-shape nil :name "Plain rectangle" :metadata {:id (:id media)})
                  (cths/sample-shape nil :name "Other rectangle" :metadata {:id other})]
        images   #{(image-bytes media "A") (image-bytes media "B")}
        result   (await (run-paste (fn [_] (shapes-payload source shapes images))
                                   :upload (rx/of {:id local})))
        added    (->> (get-commit-changes (:events result))
                      (filter #(= :add-obj (:type %)))
                      (map :obj))
        svg      (some #(when (:svg-viewbox %) %) added)
        bitmap   (some #(when (= "Bitmap" (:name %)) %) added)
        path     (some #(when (:fill-image %) %) added)
        plain    (some #(when (= {:id (:id media)} (:metadata %)) %) added)]
    (t/is (= 5 (count added)))
    (t/is (= local (get-in svg [:metadata :id]) (get-in svg [:fills 0 :fill-image :id])))
    (t/is (= :rect (:type bitmap)))
    (t/is (= local (get-in bitmap [:fills 0 :fill-image :id])))
    (t/is (nil? (:metadata bitmap)))
    (t/is (= local (get-in path [:fill-image :id])))
    (t/is (some? plain) "An arbitrary rectangle metadata ID must not be remapped")
    (t/is (some #(= other (get-in % [:metadata :id])) added) "Arbitrary metadata does not need image bytes")
    (t/is (= [[:upload-file-media-object (cthi/id :destination)]]
             (mapv (fn [[cmd params]] [cmd (:file-id params)]) (:requests result))))
    (t/is (= 5 (count (dsh/lookup-selected (:state result)))))
    (t/is (= 1 (count (get-in (:state result) [:workspace-undo :items]))))
    (t/is (nil? (get-in (:state result) [:workspace-undo :transaction])))))

(t/deftest ^:async same-file-paste-keeps-image-ids-without-requesting-media
  (let [media  (image (uuid/next))
        shape  (svg-image-shape media)
        result (await (run-paste #(shapes-payload % [shape] #{(image-bytes media "SVG")})))
        added  (->> (get-commit-changes (:events result))
                    (some #(when (= :add-obj (:type %)) (:obj %))))]
    (t/is (= (:id media) (get-in added [:metadata :id]) (get-in added [:fills 0 :fill-image :id])))
    (t/is (empty? (:requests result)))))

(t/deftest ^:async cross-file-paste-relinks-text-fills-and-strokes-and-regenerates-position-data
  (let [media  (image (uuid/next))
        local  (uuid/next)
        props  (:props (props-payload [media] [media] #{}))
        shape  (-> (cths/sample-shape nil :type :text :position-data [] :strokes (:strokes props))
                   (update :content txt/change-text "Image fill")
                   (update :content #(txt/transform-nodes
                                      (fn [node]
                                        (cond-> node
                                          (txt/is-text-node? node) (assoc :fills (:fills props))))
                                      %)))
        result (await (run-paste (fn [_] (shapes-payload (uuid/next) [shape] #{(image-bytes media "Text")}))
                                 :upload (rx/of {:id local})))
        added  (->> (get-commit-changes (:events result))
                    (some #(when (= :add-obj (:type %)) (:obj %))))]
    (t/is (some #(= local (get-in % [:fills 0 :fill-image :id])) (txt/node-seq (:content added))))
    (t/is (= local (get-in added [:strokes 0 :stroke-image :id])))
    (t/is (not (contains? added :position-data)))
    (t/is (= [:upload-file-media-object] (mapv first (:requests result))))))

(t/deftest ^:async missing-cross-file-image-aborts-the-whole-shape-paste
  (let [media  (image (uuid/next))
        shape  (svg-image-shape media)
        result (await (run-paste (fn [_] (shapes-payload (uuid/next) [shape] #{}))))]
    (t/is (no-paste? (:events result)))
    (t/is (= (tr "workspace.clipboard.paste-images-failed") (:content (get-notice (:events result)))))
    (t/is (empty? (:requests result)))))

(t/deftest ^:async a-late-clipboard-read-does-not-start-shape-uploads-in-another-file
  (let [media  (image (uuid/next))
        shape  (svg-image-shape media)
        result (await (run-paste (fn [_] (shapes-payload (uuid/next) [shape] #{(image-bytes media "SVG")}))
                                 :entry #(dwcp/paste-from-event nil true) :hold :read :change :file))]
    (t/is (empty? (:requests result)))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-shape-upload-is-discarded-after-leaving-and-returning-to-the-page
  (let [media  (image (uuid/next))
        shape  (svg-image-shape media)
        result (await (run-paste (fn [_] (shapes-payload (uuid/next) [shape] #{(image-bytes media "SVG")}))
                                 :hold :upload :change :page-round-trip))]
    (t/is (= [:upload-file-media-object] (mapv first (:requests result))))
    (t/is (= #{(cthi/id :target)} (set (dsh/lookup-selected (:state result)))))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-props-read-does-not-start-media-requests-after-a-file-switch
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :entry dwcp/paste-selected-props :hold :read :change :file))]
    (t/is (empty? (:requests result)))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-shape-upload-is-discarded-after-opening-another-file
  (let [media  (image (uuid/next))
        shape  (svg-image-shape media)
        result (await (run-paste (fn [_] (shapes-payload (uuid/next) [shape] #{(image-bytes media "SVG")}))
                                 :hold :upload :change :file))]
    (t/is (= (cthi/id :destination) (get-in (:requests result) [0 1 :file-id])))
    (t/is (= (cthi/id :other-file) (:current-file-id (:state result))))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-props-upload-is-discarded-after-a-vern-change
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :hold :upload :change :vern))]
    (t/is (= [:get-owned-file-media-ids :upload-file-media-object] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-props-upload-is-discarded-while-a-restore-drains
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :hold :upload :change :restore))]
    (t/is (= [:get-owned-file-media-ids :upload-file-media-object] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-props-upload-is-discarded-after-reopening-the-same-workspace
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :hold :upload :change :load))]
    (t/is (= [:get-owned-file-media-ids :upload-file-media-object] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async a-late-ownership-response-does-not-upload-or-apply-props
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :hold :ownership :change :page))]
    (t/is (= [:get-owned-file-media-ids] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))))

(t/deftest ^:async props-reuse-owned-images-and-upload-only-unconfirmed-images
  (let [fill     (image (uuid/next))
        stroke   (image (uuid/next))
        new-id   (uuid/next)
        result   (await (run-paste (fn [_] (props-payload [fill] [stroke] #{(image-bytes stroke "Stroke")}))
                                   :owned (rx/of [(:id fill)]) :upload (rx/of {:id new-id})))
        edited   (dsh/lookup-page-objects (:state result))
        shape    (get edited (cthi/id :target))
        requests (:requests result)
        lookup   (second (first requests))
        redo     (->> (get-commit-changes (:events result))
                      (mapcat :operations)
                      (d/index-by :attr :val))]
    (t/is (= [:get-owned-file-media-ids :upload-file-media-object] (mapv first requests)))
    (t/is (= "no-store" (::rp/cache (meta lookup))))
    (t/is (= (cthi/id :destination) (:file-id lookup)))
    (t/is (= (set (map str [(:id fill) (:id stroke)])) (set (str/split (:ids lookup "") ","))))
    (t/is (= "Stroke" (get-in requests [1 1 :name])))
    (t/is (= (:id fill) (get-in redo [:fills 0 :fill-image :id]) (get-in shape [:fills 0 :fill-image :id])))
    (t/is (= new-id (get-in redo [:strokes 0 :stroke-image :id]) (get-in shape [:strokes 0 :stroke-image :id])))
    (t/is (= 1 (count (get-in (:state result) [:workspace-undo :items]))))
    (t/is (nil? (get-in (:state result) [:workspace-undo :transaction])))))

(t/deftest ^:async props-query-deduplicates-and-chunks-image-ids
  (let [media    (mapv (fn [_] (image (uuid/next))) (range 101))
        result   (await (run-paste (fn [_] (props-payload media [(first media)] #{}))
                                   :owned (rx/of (mapv :id media))))
        requests (:requests result)
        batches  (mapv #(str/split (:ids (second %) "") ",") requests)]
    (t/is (= [:get-owned-file-media-ids :get-owned-file-media-ids] (mapv first requests)))
    (t/is (= [100 1] (mapv count batches)))
    (t/is (= (set (map (comp str :id) media)) (set (mapcat identity batches))))
    (t/is (seq (get-commit-changes (:events result))))))

(t/deftest ^:async props-without-images-do-not-make-media-requests
  (let [result (await (run-paste (fn [_] (props-payload [] [] #{}))))]
    (t/is (empty? (:requests result)))
    (t/is (seq (get-commit-changes (:events result))))))

(t/deftest ^:async props-with-missing-unconfirmed-image-bytes-are-not-partially-applied
  (let [fill   (image (uuid/next))
        stroke (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [fill] [stroke] #{}))
                                 :owned (rx/of [(:id fill)])))]
    (t/is (= [:get-owned-file-media-ids] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))
    (t/is (= (tr "workspace.clipboard.paste-images-failed") (:content (get-notice (:events result)))))))

(t/deftest ^:async props-fall-back-to-upload-only-for-the-old-backend-method-not-found-error
  (let [media  (image (uuid/next))
        new-id (uuid/next)
        result (await (run-paste (fn [_] (props-payload [media] [media] #{(image-bytes media "Both")}))
                                 :owned (rx/throw (ex-info "Unknown method" {:status 404 :type :not-found}))
                                 :upload (rx/of {:id new-id})))
        shape  (get (dsh/lookup-page-objects (:state result)) (cthi/id :target))]
    (t/is (= [:get-owned-file-media-ids :upload-file-media-object] (mapv first (:requests result))))
    (t/is (= new-id (get-in shape [:fills 0 :fill-image :id]) (get-in shape [:strokes 0 :stroke-image :id])))))

(defn- ^:async paste-with-ownership-error
  [error]
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :owned (rx/throw (ex-info "Ownership lookup failed" error))))]
    (t/is (= [:get-owned-file-media-ids] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))
    (t/is (= (tr "workspace.clipboard.paste-images-failed") (:content (get-notice (:events result)))))))

(t/deftest ^:async props-do-not-fall-back-on-the-permission-404
  (await (paste-with-ownership-error {:status 404 :type :not-found :code :object-not-found})))

(t/deftest ^:async props-do-not-fall-back-on-an-unstructured-404
  (await (paste-with-ownership-error {:status 404 :type :unexpected-response})))

(t/deftest ^:async props-do-not-fall-back-on-a-not-found-without-http-404
  (await (paste-with-ownership-error {:type :not-found})))

(t/deftest ^:async props-do-not-fall-back-on-a-present-nil-code
  (await (paste-with-ownership-error {:status 404 :type :not-found :code nil})))

(t/deftest ^:async props-do-not-fall-back-on-an-ownership-timeout
  (await (paste-with-ownership-error {:status 504 :type :gateway-error})))

(t/deftest ^:async failed-props-upload-does-not-open-an-undo-transaction
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :upload (rx/throw (ex-info "Upload failed" {:type :network}))))]
    (t/is (= [:get-owned-file-media-ids :upload-file-media-object] (mapv first (:requests result))))
    (t/is (no-paste? (:events result)))
    (t/is (nil? (get-in (:state result) [:workspace-undo :transaction])))
    (t/is (= (tr "workspace.clipboard.paste-images-failed") (:content (get-notice (:events result)))))))

(t/deftest ^:async props-with-image-fill-relayout-auto-sized-wasm-text-with-one-undo
  (thw/setup-wasm-mocks!)
  (try
    (let [media  (image (uuid/next))
          new-id (uuid/next)
          result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                   :text true :upload (rx/of {:id new-id})))
          shape  (get (dsh/lookup-page-objects (:state result)) (cthi/id :target))
          undo   (:workspace-undo (:state result))]
      (t/is (some #(= new-id (get-in % [:fills 0 :fill-image :id])) (txt/node-seq (:content shape))))
      (t/is (pos? (thw/call-count :get-text-dimensions)))
      (t/is (= 1 (count (:items undo))))
      (t/is (nil? (:transaction undo))))
    (finally
      (thw/teardown-wasm-mocks!))))

(t/deftest ^:async props-with-images-still-target-the-selection-that-started-the-lookup
  (let [media  (image (uuid/next))
        result (await (run-paste (fn [_] (props-payload [media] [] #{(image-bytes media "Fill")}))
                                 :hold :upload :change :selection))
        state  (:state result)
        shape  (get (dsh/lookup-page-objects state) (cthi/id :target))]
    (t/is (empty? (get-in state [:workspace-local :selected])))
    (t/is (uuid? (get-in shape [:fills 0 :fill-image :id])))
    (t/is (not= (:id media) (get-in shape [:fills 0 :fill-image :id])))))
