;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-media-availability
  (:require
   [app.db :as db]
   [app.features.file-lifecycle :as lifecycle]
   [app.storage :as sto]
   [app.storage.impl :as stimpl]
   [datoteka.io :as io])
  (:import
   java.io.InputStream
   java.nio.file.NoSuchFileException))

(def ^:private sql:get-media
  "SELECT id, file_id, media_id, thumbnail_id, is_local, name, width, height, mtype
     FROM file_media_object
    WHERE id = ANY(?::uuid[]) AND deleted_at IS NULL
    ORDER BY id")

(def ^:private sql:get-objects
  "SELECT id, backend, size, created_at
     FROM storage_object
    WHERE id = ANY(?::uuid[]) AND deleted_at IS NULL AND status = 'valid'
    ORDER BY id")

(defn- get-rows
  [cfg sql ids lock]
  (if (empty? ids)
    []
    (let [conn  (db/get-connection cfg)
          query [(cond-> sql lock (str " FOR SHARE NOWAIT"))
                 (db/create-array conn "uuid" ids)]]
      (if lock
        (lifecycle/lock-rows db/exec! conn query)
        (db/exec! conn query)))))

(defn get-media-rows
  "Read the exact live media rows, retaining their real file owners."
  [cfg ids lock reject]
  (let [rows (get-rows cfg sql:get-media ids lock)]
    (when-not (= ids (into #{} (map :id) rows))
      (reject))
    rows))

(defn get-object-plan
  [cfg rows thumbnail-rows lock reject]
  (let [originals (into #{} (map :media-id) rows)
        ids       (into originals (keep :thumbnail-id) thumbnail-rows)
        objects   (into {} (map (juxt :id identity))
                        (get-rows cfg sql:get-objects (disj ids nil) lock))]
    (when-not (every? objects originals)
      (reject))
    {:rows rows :originals originals :objects objects}))

(defn- object-available?
  [storage row]
  (let [object  (sto/row->storage-object row)
        backend (stimpl/resolve-backend storage (:backend object))]
    (if (= :fs (::sto/type backend))
      ;; Files.exists may return false when it cannot determine existence.
      ;; Open and read a byte so access errors are not reported as absence.
      (try
        (with-open [^InputStream input (io/input-stream (sto/get-object-path storage object))]
          (.read input)
          true)
        (catch NoSuchFileException _ false))
      (stimpl/exists-object? backend object))))

(defn probe-objects
  "Check each distinct original and optional thumbnail. Only confirmed absence
   is a missing object; transport and permission errors propagate."
  [cfg {:keys [objects originals] :as plan} reject]
  (let [storage (sto/resolve cfg)]
    (assoc plan :objects
           (into {}
                 (filter (fn [[id object]]
                           (or (object-available? storage object)
                               (when (contains? originals id)
                                 (reject)))))
                 objects))))

(defn revalidate-plan
  [preflight {:keys [rows originals objects] :as plan} reject]
  (when-not (and (= rows (:rows preflight))
                 (every? #(= (get objects %) (get-in preflight [:objects %])) originals))
    (reject))
  ;; Thumbnails are optional. Keep one only if the probe found it and its
  ;; metadata still describes the same live object under the write locks.
  (assoc plan :objects (into {} (filter (fn [[id object]]
                                          (= object (get-in preflight [:objects id]))))
                             objects)))
