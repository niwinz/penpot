;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.repair
  (:require
   [app.db :as db]
   [maintenance.file-media.relink :as relink]
   [maintenance.file-media.runtime :as rt]
   [maintenance.file-media.source :as src]
   [maintenance.file-media.work :as work])
  (:import
   (java.util.concurrent Callable ExecutorCompletionService Executors Future)))

(def ^:private usage
  "Inspect a media repair run, or use --apply --blank-storage-id UUID and confirm to repair it.
   Required: --run NAME
   Optional: --type file|snapshot --id UUID [--file-id UUID for a snapshot]
             --concurrency N --retry-failed --max-payload-mib N")

(defn- repair-target
  [{:keys [adapter] :as cfg} {:keys [type file-id] :as target} blank]
  (when-not (db/xact-try-lock! cfg file-id)
    ;; Present this like a lock timeout so it is eligible on a later invocation.
    (throw (java.sql.SQLException. "file advisory lock is busy" "55P03")))
  (if-let [file (src/get-target adapter cfg (assoc target :type "file" :id file-id) true)]
    (if-let [parent (if (= type "file") file (src/get-target adapter cfg target true))]
      (let [design (src/get-design adapter cfg target parent true)
            ids    (src/get-image-ids (:data design))
            rows   (src/get-media-rows cfg ids true)
            {:keys [foreign-media-ids missing-media-ids] :as invalid}
            (src/classify file-id ids rows)]
        (if (or (seq foreign-media-ids) (seq missing-media-ids))
          (let [replacements (relink/get-replacements cfg file-id rows invalid blank)
                updated      (relink/replace-ids (:data design) replacements (set missing-media-ids))
                data         (src/reattach design updated)]
            (relink/insert-rows cfg replacements)
            ((if (= type "file") (:write-main adapter) (:write-snapshot adapter))
             cfg target design data)
            {:outcome "repaired"})
          {:outcome "unchanged"}))
      {:outcome "gone"})
    {:outcome "gone"}))

(defn attempt
  [cfg options blank]
  (db/tx-run! cfg
              (fn [tx]
                (rt/bound-transaction tx)
                (when-let [job (work/claim tx options)]
                  (let [result (rt/call-attempt tx #(repair-target tx job blank))]
                    (work/settle tx job result)
                    true)))))

(defn- drain-worker
  [cfg options blank]
  (loop []
    (when (attempt cfg options blank)
      (recur))))

(defn- drain
  [cfg {:keys [concurrency] :or {concurrency 1} :as options} blank]
  (with-open [pool (Executors/newFixedThreadPool (int concurrency))]
    (let [completion (ExecutorCompletionService. pool)
          worker     (bound-fn [] (drain-worker cfg options blank))]
      (dotimes [_ concurrency]
        (.submit completion ^Callable worker))
      (try
        (dotimes [_ concurrency]
          (.get ^Future (.take completion)))
        (catch java.util.concurrent.ExecutionException cause
          (.shutdownNow pool)
          (throw (ex-cause cause)))
        (catch InterruptedException cause
          (.shutdownNow pool)
          (.interrupt (Thread/currentThread))
          (throw cause))))))

(defn- inspect-run
  [cfg {:keys [run-id] :as options} lock?]
  (rt/bound-transaction cfg)
  (work/check-table cfg)
  (let [run (work/verify-run cfg (work/get-run cfg run-id lock?))]
    (when-not (= "ready" (:status run))
      (src/fail :inventory-not-ready))
    (when (and (:id options)
               (nil? (db/exec-one! cfg ["SELECT id FROM penpot_ops.file_media_repair_work
                                          WHERE run_id = ? AND type = ? AND file_id = ? AND id = ?"
                                        run-id (:type options) (:file-id options) (:id options)])))
      (src/fail :target-not-in-inventory))
    run))

(defn repair
  [cfg {:keys [apply run-id blank-storage-id] :as options}]
  (when apply
    (let [[blank started-at]
          (db/tx-run! cfg
                      (fn [tx]
                        (let [run   (inspect-run tx options true)
                              blank (relink/get-blank tx blank-storage-id)]
                          (work/bind-blank tx options run)
                          [blank (:started-at (db/exec-one! tx ["SELECT clock_timestamp() AS started_at"]))])))]
      (drain cfg (assoc options :started-at started-at) blank)))
  (db/tx-run! cfg
              (fn [tx]
                (inspect-run tx options false)
                (assoc (work/summarize tx options) :run run-id :apply (boolean apply)))))

(defn- parse-type
  [value]
  (if (#{"file" "snapshot"} value) value (src/fail :invalid-target-type)))

(defn- get-options
  [args]
  (let [{:keys [apply type id file-id blank-storage-id] :as options}
        (rt/parse-options
         (merge rt/common-options
                {"--apply" [:apply]
                 "--type" [:type parse-type]
                 "--id" [:id rt/parse-id]
                 "--file-id" [:file-id rt/parse-id]
                 "--blank-storage-id" [:blank-storage-id rt/parse-id]
                 "--concurrency" [:concurrency (partial rt/positive-int 16)]
                 "--retry-failed" [:retry-failed]})
         args)]
    (when (and apply (nil? blank-storage-id))
      (src/fail :missing-blank-storage-id))
    (when (or (and (or id file-id) (not (and type id)))
              (and (= "snapshot" type) id (nil? file-id))
              (and (= "file" type) file-id (not= id file-id)))
      (src/fail :invalid-target-selection))
    (cond-> options
      (and (= "file" type) id) (assoc :file-id id))))

(defn -main
  [& args]
  (rt/dispatch usage args
               #(let [opts (get-options args)]
                  (rt/run opts :repair repair))))
