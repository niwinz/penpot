;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.component-usage
  (:require
   [app.common.files.swap-slots :as cfss]
   [app.common.types.component :as ctk]
   [app.util.pointer-map :as pmap])
  (:import
   java.util.concurrent.CancellationException))

(defn- add-read-error
  [index {:keys [path fragment]} code]
  (-> index
      (assoc :status :read-error)
      (update :read-errors conj
              (cond-> {:path path :code code}
                fragment (assoc :fragment fragment)))))

(defn- read-value
  [index {:keys [fragment] :as location} read-fn]
  (try
    [index (read-fn)]
    (catch Exception cause
      (let [{:keys [type code]} (ex-data cause)]
        (when (or (instance? InterruptedException cause)
                  (instance? CancellationException cause)
                  (= :interrupt type)
                  (.isInterrupted (Thread/currentThread)))
          (throw cause))
        [(add-read-error index location
                         (or code (if fragment :fragment-read-failed :source-read-failed)))
         nil]))))

(defn- read-map
  [index {:keys [path load-fragment] :as location} value]
  (cond
    (pmap/pointer-map? value)
    (let [id                   (pmap/get-id value)
          metadata             (meta value)
          owner                (:file-id metadata)
          fragment             [owner id]
          location             (assoc location :fragment fragment :part-path path)
          index                (assoc-in index [:fragments path] fragment)
          [index fragment-map] (read-value
                                index location
                                (fn []
                                  (pmap/validate-metadata id metadata)
                                  (let [body (load-fragment owner id)]
                                    (cond
                                      (nil? body)
                                      (throw (ex-info "Missing component usage fragment"
                                                      {:code :fragment-not-found}))

                                      (or (not (map? body)) (pmap/pointer-map? body))
                                      (throw (ex-info "Expected a decoded fragment map"
                                                      {:code :invalid-fragment-payload}))

                                      :else body))))]
      [index location fragment-map])

    (map? value)
    [index location value]

    :else
    [(add-read-error index location :invalid-usage-container) location nil]))

(defn- add-part-evidence
  [index {:keys [fragment part-path]} path value]
  (update-in index [:parts part-path]
             (fn [part]
               (assoc-in (cond-> part fragment (assoc :fragment fragment)) path value))))

(defn- scan-entries
  [index location value scan-entry]
  (let [[index location entries] (read-map index location value)]
    (if (nil? entries)
      index
      (let [[index entries] (read-value index location #(seq entries))]
        ;; ObjectsMap can decode entries lazily. Read each value separately,
        ;; so an unreadable entry does not discard evidence from its siblings.
        (reduce (fn [index entry]
                  (let [id (key entry)]
                    (if (uuid? id)
                      (let [location      (update location :path conj id)
                            [index value] (read-value index location #(val entry))]
                        (if (some? value)
                          (scan-entry index location id value)
                          index))
                      index)))
                index
                entries)))))

(defn- get-head-evidence
  [definitions file-id container shape component]
  (if (nil? component)
    {:role :unresolved}
    (let [[owner component-id] component
          root                 (when (= owner file-id) (get-in definitions [component-id :root]))
          own-root             (= root [container (:id shape)])
          role                 (cond
                                 own-root
                                 (if (ctk/in-component-copy? shape) :ambiguous :definition)

                                 (or (ctk/main-instance? shape)
                                     (not (uuid? (:shape-ref shape))))
                                 :ambiguous

                                 :else :use)]
      {:component component :role role})))

(defn- get-ref-evidence
  [shape component]
  (let [shape-ref   (:shape-ref shape)
        touched     (:touched shape)
        slots       (when (and (ctk/instance-head? shape) (set? touched))
                      (into [] (filter #(and (keyword? %) (cfss/swap-slot-group? %))) touched))
        ref-edge    (when (uuid? shape-ref)
                      {:kind :shape-ref :shape-id shape-ref})]
    (cond
      (and (ctk/instance-head? shape) (set? touched) (ctk/swapped? shape))
      (cond-> {}
        ref-edge (assoc :position ref-edge)
        component (assoc :content {:kind :component-root :component component}))

      (seq slots)
      (let [slot (when (= 1 (count slots)) (cfss/get-swap-slot {:touched slots}))]
        (cond-> {}
          slot (assoc :position {:kind :legacy-swap-slot :shape-id slot})
          (and component ref-edge) (assoc :content {:kind :component-shape
                                                    :component component
                                                    :shape-id shape-ref})))

      ref-edge
      {:content-and-position ref-edge})))

(defn- scan-shape
  [index location container id shape definitions]
  (let [[index location shape] (if (pmap/pointer-map? shape)
                                 (read-map index location shape)
                                 [index location shape])]
    (if (and (map? shape) (= id (:id shape)))
      (let [file-id   (get-in index [:source :file-id])
            owner     (:component-file shape)
            target-id (:component-id shape)
            component (when (and (uuid? owner) (uuid? target-id)) [owner target-id])
            parent-id (:parent-id shape)
            children  (when (vector? (:shapes shape)) (into [] (filter uuid?) (:shapes shape)))
            refs      (get-ref-evidence shape component)
            evidence  (cond-> {}
                        (uuid? parent-id) (assoc :parent-id parent-id)
                        (seq children) (assoc :children children)
                        (ctk/instance-root? shape) (assoc :instance-root true)
                        (ctk/instance-head? shape) (assoc :head (get-head-evidence definitions file-id container shape component))
                        (seq refs) (assoc :refs refs))]
        (add-part-evidence index location [:shapes container id] evidence))
      index)))

(defn- scan-objects
  [index location container objects definitions]
  (scan-entries index (update location :path conj :objects) objects
                (fn [index location id shape]
                  (scan-shape index location container id shape definitions))))

(defn- scan-component
  [index location id value]
  (let [[index location component] (read-map index location value)]
    (if (nil? component)
      index
      (let [deleted   (boolean (:deleted component))
            root-id   (:main-instance-id component)
            page-id   (:main-instance-page component)
            container [:component id]
            root      (when (and (uuid? root-id) (or deleted (uuid? page-id)))
                        [(if deleted container [:page page-id]) root-id])
            evidence  (cond-> {:deleted deleted}
                        root (assoc :root root))
            index     (add-part-evidence index location [:definitions id] evidence)
            objects   (:objects component)]
        (if (and deleted (some? objects))
          (scan-objects index location container objects {id evidence})
          index)))))

(defn- scan-page
  [index location id value definitions]
  (let [[index location page] (read-map index location value)]
    (if (nil? page)
      index
      (scan-objects index location [:page id] (:objects page) definitions))))

(defn extract-source
  "Extract component metadata from one decoded main or snapshot payload.

  Source is the canonical file_data key with its string type. A read-error
  result keeps readable evidence but cannot certify coverage. Its errors
  identify the structural path and the enclosing fragment, if any.
  Complete means all required data was read, not that every link is valid.

  Parts are keyed by the nearest fragment's structural path, or [] for inline
  data. A fragment part also names its :fragment [file-id id]. Each part can
  contain :definitions keyed by component ID and :shapes keyed by
  [container-kind container-id], then shape ID. A definition's
  :root is [container shape-id]. A head with no provable target is
  :unresolved; an :ambiguous head has a target but its role is not proved.

  Shape parent IDs and ordered children preserve head scope and subtree
  membership without following potentially cyclic links. Ordinary refs use
  the enclosing heads (including self); a modern swap's position uses
  enclosing heads excluding self. A legacy swap slot names a position
  reached through the parent's ref chain, not a near-main shape ID.
  Neither kind of swap needs its position to prove its named content.

  load-fragment takes the pointer's own file ID and fragment ID and must
  return a decoded map or throw. It owns I/O, checkpoints and recording
  observations for validation. Only structural map positions are read,
  at most once per occurrence; no fragment bodies escape the result.
  :fragments records every such pointer by path, including failed reads.
  The extractor does not open library sources, take locks, or migrate data."
  [source data load-fragment]
  (let [index    {:source (select-keys source [:file-id :id :type])
                  :status :complete
                  :parts {}
                  :fragments {}
                  :read-errors []}
        location {:path [] :part-path [] :load-fragment load-fragment}]
    (cond
      (not (contains? #{"main" "snapshot"} (:type source)))
      (add-read-error index location :unsupported-source-type)

      (or (not (map? data)) (pmap/pointer-map? data))
      (add-read-error index location :invalid-source-payload)

      :else
      (let [index       (if (some? (:components data))
                          (scan-entries index (assoc location :path [:components]) (:components data) scan-component)
                          index)
            definitions (into {} (mapcat :definitions) (vals (:parts index)))]
        (scan-entries index (assoc location :path [:pages-index]) (:pages-index data)
                      (fn [index location id page]
                        (scan-page index location id page definitions)))))))
