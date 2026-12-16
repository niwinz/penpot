;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.runtime
  (:require
   [app.common.data :as d]
   [app.db :as db]
   [app.main :as main]
   [app.migrations :as migrations]
   [app.storage :as sto]
   [clojure.string :as str]
   [integrant.core :as ig]
   [maintenance.file-media.source :as src])
  (:import
   (java.sql SQLException)
   (java.util UUID)))

(defn parse-id
  [value]
  (when-not (re-matches #"(?i)[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}" value)
    (src/fail :invalid-uuid-option))
  (UUID/fromString value))

(defn positive-int
  [maximum value]
  (let [n (parse-long value)]
    (if (and n (<= 1 n maximum)) n (src/fail :invalid-numeric-option))))

(defn- parse-run-name
  [value]
  (if (and (<= (count value) 128)
           (not (str/blank? value))
           (not (re-find #"\p{Cc}" value)))
    value
    (src/fail :invalid-run-name)))

(def common-options
  {"--run" [:run-id parse-run-name]
   "--max-payload-mib" [:max-payload-mib (partial positive-int 512)]})

(defn parse-options
  [options args]
  (loop [args (seq args) result {}]
    (if-let [[option & more] args]
      (if-let [[key parse] (get options option)]
        (do
          (when (contains? result key)
            (src/fail :duplicate-cli-option))
          (if parse
            (let [value (first more)]
              (when (or (nil? value) (.startsWith ^String value "--"))
                (src/fail :missing-cli-value))
              (recur (next more) (assoc result key (parse value))))
            (recur more (assoc result key true))))
        (src/fail :unknown-cli-option))
      result)))

(defn bound-transaction
  [cfg]
  (db/exec-one! cfg ["SELECT set_config('lock_timeout','2s',true),
                             set_config('statement_timeout','60s',true),
                             set_config('idle_in_transaction_session_timeout','90s',true)"]))

(defn sql-state
  [cause]
  (loop [cause cause]
    (cond
      (nil? cause) nil
      (instance? SQLException cause) (.getSQLState ^SQLException cause)
      :else (recur (ex-cause cause)))))

(defn fatal?
  [cause]
  (let [state (sql-state cause)]
    (or (.isInterrupted (Thread/currentThread))
        (some #(instance? InterruptedException %)
              (take-while some? (iterate ex-cause cause)))
        (and state (or (.startsWith ^String state "08")
                       (contains? #{"57P01" "57P02" "57P03" "25P03" "25P04"} state))))))

(defn error-code
  [cause]
  (let [state (sql-state cause)
        code  (or (:maintenance/error (ex-data cause)) (:code (ex-data cause)))]
    (cond
      state (str "sql-" state)
      (keyword? code) (name code)
      :else "unexpected-error")))

(defn call-attempt
  "A failed target must not poison the queue transaction. Never settle a
   cancellation or a broken session as an ordinary target failure."
  [cfg f]
  (let [conn (::db/conn cfg)
        sp   (db/savepoint conn)]
    (try
      (let [result (f)]
        (db/release! conn sp)
        result)
      (catch Exception cause
        (when (fatal? cause)
          (throw cause))
        (db/rollback! conn sp)
        (db/release! conn sp)
        {:error (error-code cause)
         :retry (contains? #{"55P03" "40P01" "40001" "57014"} (sql-state cause))}))))

(defn get-layout
  [cfg]
  (let [{:keys [kind-required refs pointer-column legacy-step typed-step branches history-constraints]}
        (db/exec-one! cfg
                      ["SELECT
                          (SELECT attnotnull FROM pg_attribute WHERE attrelid = 'public.file_change'::regclass
                             AND attname = 'kind' AND NOT attisdropped) AS kind_required,
                          to_regclass('public.file_data_refs') IS NOT NULL AS refs,
                          to_regclass('public.file_branch') IS NOT NULL AS branches,
                          (SELECT count(*) FROM pg_constraint
                            WHERE conrelid = 'public.file_change'::regclass
                              AND conname IN ('file_change_base_snapshot_fkey', 'file_change_payload_fkey')
                              AND convalidated) AS history_constraints,
                          EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'public.file_data'::regclass
                             AND attname = 'storage_object_id' AND NOT attisdropped) AS pointer_column,
                           EXISTS (SELECT 1 FROM public.migrations WHERE module = 'main'
                              AND step = '0159-add-file-data-storage-object-id') AS legacy_step,
                          EXISTS (SELECT 1 FROM public.migrations WHERE module = 'main'
                                  AND step = '0160-ensure-file-change-kind-and-revision-uniqueness') AS typed_step"])]
    (cond
      (and legacy-step pointer-column (false? kind-required) (not refs) (not typed-step)
           (not branches) (zero? history-constraints)) "2.20"
      (and legacy-step pointer-column kind-required refs typed-step
           branches (= 2 history-constraints)) "2.21"
      :else (src/fail :unsupported-or-transitional-schema))))

(defn get-adapter
  [layout]
  (var-get (requiring-resolve
            (case layout
              "2.20" 'maintenance.file-media.compat-220/adapter
              "2.21" 'maintenance.file-media.compat-221/adapter))))

(defn get-context
  [cfg {:keys [max-payload-mib]} writable?]
  (let [{:keys [target read-only]}
        (db/exec-one! cfg ["SELECT current_database() || '@' || COALESCE(host(inet_server_addr()), 'local')
                                  || ':' || current_setting('port') AS target,
                                  pg_is_in_recovery() OR current_setting('transaction_read_only') = 'on'
                                    AS read_only"])]
    (when (and writable? read-only)
      (src/fail :database-read-only))
    (let [layout (get-layout cfg)]
      (when-not (case layout
                  "2.20" (requiring-resolve 'app.util.pointer-map/*legacy-file-id*)
                  "2.21" (requiring-resolve 'app.features.fdata/encode-file-data))
        (src/fail :backend-schema-incompatible))
      (when (:pending
             (db/exec-one! cfg ["SELECT EXISTS (SELECT 1 FROM unnest(?::text[]) AS required(step)
                                                  WHERE NOT EXISTS (
                                                    SELECT 1 FROM public.migrations
                                                     WHERE module = 'main' AND step = required.step))
                                    AS pending"
                                (db/create-array (::db/conn cfg) "text" (mapv :name migrations/migrations))]))
        (src/fail :backend-schema-migrations-pending))
      {:target target :adapter (get-adapter layout)
       :max-payload-bytes (* (or max-payload-mib 128) 1024 1024)})))

(defmethod ig/init-key ::pool
  [_ cfg]
  ;; Unlike the app component, do not log the PostgreSQL URI.
  (db/create-pool (merge db/defaults (d/without-nils cfg))))

(defmethod ig/halt-key! ::pool
  [_ pool]
  (.close ^java.lang.AutoCloseable pool))

(defn- confirm-write
  [{:keys [target]} operation {:keys [run-id init] :as options}]
  (binding [*out* *err*]
    (println "Database:" target)
    (println "Run:" (pr-str run-id))
    (if (= operation :inventory)
      (do
        (println "Inventory main designs and retained snapshots; write only to the operational table.")
        (when init (println "Create the operational table if absent."))
        (prn (if-let [bounds (not-empty (select-keys options [:lower-file-id :upper-file-id]))]
               bounds
               {:scope :all-files})))
      (do
        (println "Repair selected designs and snapshots, and update the operational table.")
        (prn (merge {:concurrency 1
                     :scope (cond (:id options) :one-target
                                  (:type options) :target-type
                                  :else :all-inventoried-targets)}
                    (select-keys options [:type :file-id :id :blank-storage-id :concurrency :retry-failed])))))
    (print "Type yes to continue: ")
    (flush))
  (when-not (= "yes" (read-line))
    (src/fail :write-not-confirmed)))

(defn run
  [options operation f]
  (when-not (:run-id options)
    (src/fail :missing-required-options))
  (let [writable? (or (= operation :inventory) (:apply options))
        base   main/system-config
        pool   (-> (::db/pool base)
                   (assoc ::db/name :file-media-maintenance
                          ::db/min-size 0
                          ::db/max-size (+ 2 (get options :concurrency 1))))
        config (-> (select-keys base [::sto/storage :app.storage.s3/backend :app.storage.fs/backend
                                      :app.worker/netty-io-executor :app.metrics/metrics])
                   (assoc ::pool pool)
                   (assoc-in [::sto/storage ::db/pool] (ig/ref ::pool)))
        _      (ig/load-namespaces config)
        system (ig/init (ig/expand config))]
    (try
      (let [cfg     (assoc system ::db/pool (::pool system))
            context (db/tx-run! cfg
                                (fn [tx]
                                  (bound-transaction tx)
                                  (get-context tx options writable?)))]
        (when writable? (confirm-write context operation options))
        (assoc (f (merge cfg context) options) :target (:target context)))
      (finally
        (ig/halt! system)))))

(defn dispatch
  [usage args f]
  (try
    (if (= args '("--help"))
      (println usage)
      (let [{:keys [incomplete] :as result} (f)]
        (prn result)
        (when incomplete
          (System/exit 2))))
    (catch Exception cause
      (binding [*out* *err*]
        (prn {:error (error-code cause)}))
      (System/exit 1))))
