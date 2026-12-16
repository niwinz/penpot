;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.binfile-prescan-test
  (:require
   [app.binfile.common :as bfc]
   [app.binfile.v3 :as v3]
   [app.common.uuid :as uuid]
   [clojure.test :as t])
  (:import
   java.io.ByteArrayInputStream
   java.io.IOException
   java.nio.charset.StandardCharsets
   java.util.zip.CRC32
   java.util.zip.ZipEntry))

(defn- json-entry
  [^bytes content]
  (let [crc (CRC32.)]
    (.update crc content)
    (doto (ZipEntry. "manifest.json")
      (.setSize (alength content))
      (.setCrc (.getValue crc)))))

(defn- utf8
  ^bytes [^String value]
  (.getBytes value StandardCharsets/UTF_8))

(defn- read-json-entry
  [cfg entry stream]
  (with-redefs-fn {#'v3/zip-entry-stream (constantly stream)}
    #(@#'v3/read-entry cfg nil entry)))

(defn- read-error
  [cfg entry stream]
  (try
    (read-json-entry cfg entry stream)
    nil
    (catch clojure.lang.ExceptionInfo cause
      (ex-data cause))))

(t/deftest json-entry-counts-its-complete-utf8-content-once
  (let [content (utf8 "{\"name\":\"árbol\"}\t\r\n ")
        cfg     (@#'v3/setup-limits {::bfc/import-max-text-total-size (alength content)})]
    (t/is (= {:name "árbol"}
             (read-json-entry cfg (json-entry content) (ByteArrayInputStream. content))))
    (t/is (= (alength content) @(::v3/accumulated-total-text-size cfg)))))

(t/deftest json-entry-rejects-a-checksum-mismatch
  (let [entry   (json-entry (utf8 "{\"name\":\"Oak\"}"))
        content (utf8 "{\"name\":\"Ash\"}")
        error   (read-error (@#'v3/setup-limits {}) entry (ByteArrayInputStream. content))]
    (t/is (= :validation (:type error)))
    (t/is (= :inconsistent-penpot-file (:code error)))))

(t/deftest json-entry-rejects-a-length-mismatch
  (let [content (utf8 "{\"name\":\"Oak\"}")
        entry   (doto (json-entry content) (.setSize (inc (alength content))))
        error   (read-error (@#'v3/setup-limits {}) entry (ByteArrayInputStream. content))]
    (t/is (= :inconsistent-penpot-file (:code error)))))

(t/deftest json-entry-requires-a-single-value
  (let [content (utf8 "[] []")
        error   (read-error (@#'v3/setup-limits {}) (json-entry content) (ByteArrayInputStream. content))]
    (t/is (= :inconsistent-penpot-file (:code error)))))

(t/deftest json-entry-charges-trailing-whitespace-to-the-text-budget
  (let [content (utf8 (str "{}" (apply str (repeat 9000 " "))))
        cfg     (@#'v3/setup-limits {::bfc/import-max-text-total-size 8192})
        error   (read-error cfg (json-entry content) (ByteArrayInputStream. content))]
    (t/is (= :binfile-text-total-too-large (:code error)))))

(t/deftest json-entry-preserves-an-operational-read-error
  (let [cause  (IOException. "unable to read archive")
        stream (proxy [ByteArrayInputStream] [(byte-array 0)]
                 (read
                   ([] (throw cause))
                   ([_] (throw cause))
                   ([_ _ _] (throw cause))))]
    (t/is (identical? cause
                      (try
                        (read-json-entry (@#'v3/setup-limits {}) (json-entry (utf8 "{}")) stream)
                        (catch IOException error error))))))

(t/deftest prescan-ignores-entries-outside-the-manifest
  (let [file-id (uuid/next)
        foreign (uuid/next)
        media-id (uuid/next)
        object-id (uuid/next)
        cfg {::v3/manifest {:files [{:id file-id}]}
             ::v3/entries-index {:media {(str file-id) [{:id media-id :entry :accepted}]
                                         (str foreign) [{:id (uuid/next) :entry :foreign}]}}}
        reads (atom [])]
    (binding [bfc/*state* (volatile! {})]
      (with-redefs-fn {#'v3/read-entry
                       (fn [_ _ entry]
                         (swap! reads conj entry)
                         (if (= entry :foreign)
                           (throw (ex-info "foreign entry must not be read" {}))
                           {:id media-id :media-id object-id}))
                       #'v3/decode-media identity
                       #'v3/validate-media identity}
        #(do
           (t/is (= {object-id #{"file-media-object"}}
                    (@#'v3/read-storage-references cfg)))
           (t/is (= [:accepted] @reads)))))))

(t/deftest prescan-caches-only-accepted-metadata-for-duplicate-files
  (let [file-id (uuid/next)
        media-id (uuid/next)
        object-id (uuid/next)
        cfg {::v3/manifest {:files [{:id file-id} {:id file-id}]}
             ::v3/entries-index {:media {(str file-id)
                                         [{:id media-id :entry :accepted}
                                          {:id (uuid/next) :entry :mismatch}]}}}
        reads (atom [])]
    (binding [bfc/*state* (volatile! {})]
      (with-redefs-fn {#'v3/read-entry
                       (fn [_ _ entry]
                         (swap! reads conj entry)
                         {:id media-id :media-id object-id})
                       #'v3/decode-media identity
                       #'v3/validate-media identity}
        #(do
           (t/is (= {object-id #{"file-media-object"}}
                    (@#'v3/read-storage-references cfg)))
           (t/is (= 1 (count (@#'v3/read-file-media cfg file-id))))
           (t/is (= 1 (count (@#'v3/read-file-media cfg file-id))))
           (t/is (= [:accepted :mismatch] @reads))
           (t/is (= 1 (count (get-in @bfc/*state* [:input-cache file-id :media])))))))))

(defn- get-duplicate-media-error
  [first-original second-original]
  (let [file-id  (uuid/next)
        media-id (uuid/next)
        cfg      {::v3/manifest {:files [{:id file-id}]}
                  ::v3/entries-index {:media {(str file-id)
                                              [{:id media-id :entry first-original}
                                               {:id media-id :entry second-original}]}}}]
    (binding [bfc/*state* (volatile! {})]
      (with-redefs-fn {#'v3/read-entry
                       (fn [_ _ object-id]
                         {:id media-id :media-id object-id})
                       #'v3/decode-media identity
                       #'v3/validate-media identity}
        #(try
           (@#'v3/read-storage-references cfg)
           nil
           (catch clojure.lang.ExceptionInfo cause
             (select-keys (ex-data cause) [:type :code])))))))

(t/deftest prescan-rejects-a-repeated-media-id-with-the-same-original
  (let [original (uuid/next)]
    (t/is (= {:type :validation :code :inconsistent-penpot-file}
             (get-duplicate-media-error original original)))))

(t/deftest prescan-rejects-a-repeated-media-id-with-different-originals
  (let [first-original  (uuid/next)
        second-original (uuid/next)]
    (t/is (= {:type :validation :code :inconsistent-penpot-file}
             (get-duplicate-media-error first-original second-original)
             (get-duplicate-media-error second-original first-original)))))

(t/deftest prescan-validates-thumbnail-before-checking-its-identity
  (let [file-id (uuid/next)
        cfg {::v3/manifest {:files [{:id file-id}]}
             ::v3/entries-index {:thumbnails {(str file-id)
                                              [{:page-id (uuid/next)
                                                :frame-id (uuid/next)
                                                :tag "frame"
                                                :entry :invalid}]}}}]
    (binding [bfc/*state* (volatile! {})]
      (with-redefs-fn {#'v3/read-entry (fn [& _] {})
                       #'v3/decode-file-thumbnail identity
                       #'v3/validate-file-thumbnail
                       (fn [_] (throw (ex-info "invalid thumbnail" {:code :invalid})))}
        #(t/is (= :invalid
                  (try (@#'v3/read-storage-references cfg)
                       (catch clojure.lang.ExceptionInfo e (:code (ex-data e))))))))))
