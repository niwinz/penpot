;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.inventory
  (:require
   [app.db :as db]
   [maintenance.file-media.runtime :as rt]
   [maintenance.file-media.source :as src]
   [maintenance.file-media.work :as work]))

(def ^:private usage
  "Inventory file and snapshot media. Required: --expect-target DB@IP:PORT --expect-version VERSION --run-id UUID
   Optional: --init --lower-file-id UUID --upper-file-id UUID --page-size N --max-payload-mib N")

(defn- get-page
  [{:keys [adapter] :as cfg}
   {:keys [scan-type lower-file-id upper-file-id scan-max-file-id cursor-file-id cursor-id]} size]
  (when scan-max-file-id
    (let [main?  (= scan-type "file")
          column (if main? "id" "file_id")
          sql    (str (if main?
                        "SELECT 'file' AS type, id AS file_id, id FROM public.file WHERE "
                        (str "SELECT 'snapshot' AS type, file_id, id FROM public.file_change WHERE "
                             (:snapshot-predicate adapter) " AND "))
                      column " <= ?"
                      (when lower-file-id (str " AND " column " >= ?"))
                      (when upper-file-id (str " AND " column " <= ?"))
                      (when cursor-file-id (if main? " AND id > ?" " AND (file_id, id) > (?, ?)"))
                      " ORDER BY " (if main? "id" "file_id, id") " LIMIT ?")]
      (db/exec! cfg
                (cond-> [sql scan-max-file-id]
                  lower-file-id (conj lower-file-id)
                  upper-file-id (conj upper-file-id)
                  cursor-file-id (conj cursor-file-id)
                  (and cursor-file-id (not main?)) (conj cursor-id)
                  true (conj size))))))

(defn- inspect-target
  [{:keys [adapter] :as cfg} {:keys [file-id] :as target}]
  (let [parent (src/get-target adapter cfg target false)
        design (src/get-design adapter cfg target parent false)
        ids    (src/get-image-ids (:data design))]
    (src/classify file-id ids (src/get-media-rows cfg ids false))))

(defn scan-page
  [cfg {:keys [run-id page-size] :or {page-size 8} :as options}]
  (db/tx-run!
   cfg
   (fn [tx]
     (db/exec-one! tx ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"])
     (rt/bound-transaction tx)
     (let [run (work/verify-run tx (work/get-run tx run-id true))]
       (when (= "scanning" (:status run))
         (if-let [targets (seq (get-page tx run page-size))]
           (do
             (doseq [target targets]
               (let [{:keys [error foreign-media-ids missing-media-ids] :as result}
                     (rt/call-attempt tx #(inspect-target tx target))]
                 (when (or error (seq foreign-media-ids) (seq missing-media-ids))
                   (work/stage tx options target result))))
             (work/checkpoint tx options (last targets) (count targets))
             true)
           (do
             (work/checkpoint tx options
                              (when (= "file" (:scan-type run)) {:type "snapshot"})
                              0)
             (= "file" (:scan-type run)))))))))

(defn inventory
  [cfg {:keys [run-id init] :as options}]
  (db/tx-run! cfg
              (fn [tx]
                (rt/bound-transaction tx)
                (when init (work/init tx))
                (work/check-table tx)
                (work/begin-run tx options)))
  (loop []
    (when (scan-page cfg options)
      (recur)))
  (db/tx-run! cfg
              (fn [tx]
                (rt/bound-transaction tx)
                (let [run    (work/get-run tx run-id false)
                      counts (work/summarize tx {:run-id run-id})]
                  (-> counts
                      (assoc :run-id run-id :scanned (:scanned run)
                             :incomplete (pos? (:failed counts))))))))

(defn -main
  [& args]
  (rt/dispatch usage args
               #(let [opts (rt/parse-options
                            (merge rt/common-options
                                   {"--init" [:init]
                                    "--lower-file-id" [:lower-file-id rt/parse-id]
                                    "--upper-file-id" [:upper-file-id rt/parse-id]
                                    "--page-size" [:page-size (partial rt/positive-int 1000)]})
                            args)]
                  (rt/run opts true inventory))))
