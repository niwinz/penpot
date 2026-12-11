;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns app.tasks.file-purge-scheduler
  "Discover due files and schedule purge rechecks."
  (:require
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.library-purge :as libraries]
   [app.jobs :as jobs]
   [app.tasks.purge-authorization :as authorization]
   [app.tasks.purge-queue :as queue]
   [integrant.core :as ig]))

(defn reconcile-file
  "Admit a recheck for a current reason. Execution revalidates the file;
   neither discovery nor a copy's wakeup authorizes deletion."
  [cfg params]
  (if-not (libraries/file-jobs-enabled?)
    {:status :disabled}
    (db/tx-run! cfg
                (fn [{:keys [::db/conn] :as cfg}]
                  (let [tenant (cf/get :tenant)
                        free   (queue/get-free-slots conn tenant)]
                    (cond
                      (nil? free)  {:status :busy}
                      (zero? free) {:status :full}
                      :else
                      (let [{:keys [file-id project-id team-id reason]} params
                            root   (cond team-id {:type :team :id team-id}
                                         project-id {:type :project :id project-id}
                                         :else {:type :file :id file-id})
                            params (-> params
                                       (dissoc :generation :legacy)
                                       (assoc :reason (or reason {:version 1 :root root})))]
                        (if (authorization/get-locked-authorization conn :file params)
                          (if-let [job-id (queue/submit-file cfg params)]
                            {:status :admitted :job-id job-id}
                            {:status :not-admitted})
                          {:status :ineligible}))))))))

(def ^:private sql:root-page
  "SELECT f.id
     FROM file AS f
     LEFT JOIN purge_file_discovery AS s ON s.file_id = f.id
     LEFT JOIN LATERAL (
       SELECT max(j.created_at) AS checked_at FROM job AS j
        WHERE j.tenant = ? AND j.queue = 'purge' AND j.name = 'purge-file'
          AND j.label = concat('file-root:', f.id)
     ) AS history ON true
    WHERE f.deleted_at <= ?
       AND ((? AND COALESCE(s.checked_at, history.checked_at) IS NULL)
            OR (NOT ? AND COALESCE(s.checked_at, history.checked_at) <= ?))
      AND NOT EXISTS (SELECT 1 FROM job AS j WHERE j.tenant = ? AND j.queue = 'purge'
                       AND j.name = 'purge-file' AND j.status IN ('new', 'scheduled', 'running', 'retry')
                       AND j.params->>'file-id' = f.id::text)
     ORDER BY COALESCE(s.checked_at, history.checked_at) NULLS FIRST, f.deleted_at, f.id
    LIMIT ? FOR UPDATE OF f SKIP LOCKED")

(defn- admit-root-page
  [{:keys [::db/conn] :as cfg} fresh cutoff limit]
  (if (zero? limit)
    {:admitted 0 :visited 0 :more false}
    (let [now      (ct/now)
          page     (db/exec! conn [sql:root-page (cf/get :tenant) now fresh fresh cutoff (cf/get :tenant) limit])
          admitted (reduce (fn [total {:keys [id]}]
                             (db/exec-one! conn ["INSERT INTO purge_file_discovery (file_id, checked_at)
                                                   VALUES (?, ?)
                                                   ON CONFLICT (file_id)
                                                   DO UPDATE SET checked_at = EXCLUDED.checked_at" id now])
                             (if (queue/submit-root-file cfg id) (inc total) total))
                           0 page)]
      {:admitted admitted :visited (count page)
       :more (and (pos? admitted) (= limit (count page)))})))

(defn- get-turn
  "Rotate a durable turn bit outside the scheduler fairness queue."
  [conn key]
  (:turn (db/exec-one! conn ["INSERT INTO purge_discovery_cursor (object_type, heartbeat_at)
                               VALUES (?, clock_timestamp())
                               ON CONFLICT (object_type) DO UPDATE SET heartbeat_at =
                                 CASE WHEN purge_discovery_cursor.heartbeat_at IS NULL
                                      THEN clock_timestamp() ELSE NULL END
                               RETURNING heartbeat_at IS NOT NULL AS turn" key])))

(defn- admit-root-files
  [{:keys [::db/conn] :as cfg} limit]
  (if (zero? limit)
    {:admitted 0 :more false}
    (let [cutoff     (:after-at (db/exec-one! conn ["INSERT INTO purge_discovery_cursor (object_type, after_at, after_id)
                                                      VALUES ('file-root-retry-cycle', ?, '00000000-0000-0000-0000-000000000000')
                                                      ON CONFLICT (object_type) DO UPDATE
                                                        SET after_at = COALESCE(purge_discovery_cursor.after_at, EXCLUDED.after_at),
                                                            after_id = COALESCE(purge_discovery_cursor.after_id, EXCLUDED.after_id)
                                                      RETURNING after_at"
                                                    (ct/minus (ct/now) (ct/duration "1m"))]))
          fresh-turn (get-turn conn "file-root-fresh-turn")
          fresh-n    (if (= limit 1) (if fresh-turn 1 0) (- limit (quot limit 2)))
          retry-n    (- limit fresh-n)
          fresh      (admit-root-page cfg true cutoff fresh-n)
          retry      (admit-root-page cfg false cutoff retry-n)
          remaining  (- limit (:visited fresh) (:visited retry))
          extra-fresh (cond
                        (< (:visited fresh) fresh-n) false
                        (< (:visited retry) retry-n) true
                        :else (= fresh-n 0))
          extra      (when (pos? remaining)
                       (admit-root-page cfg extra-fresh cutoff remaining))
          retry-end  (or (and (pos? retry-n) (< (:visited retry) retry-n))
                         (and extra (not extra-fresh) (< (:visited extra) remaining)))
          fresh-more (or (:more fresh) (and extra-fresh (:more extra)))
          retry-more (and (not retry-end) (or (:more retry) (and (not extra-fresh) (:more extra))))]
      (when retry-end
        (db/exec-one! conn ["UPDATE purge_discovery_cursor SET after_at = NULL, after_id = NULL
                             WHERE object_type = 'file-root-retry-cycle'"]))
      {:admitted (+ (:admitted fresh) (:admitted retry) (or (:admitted extra) 0))
       :more (or fresh-more retry-more)
       :delay (when-not fresh-more "30s")})))

(defn- discover-files
  [cfg]
  (queue/run-discovery
   cfg :file
   admit-root-files))

(defmethod ig/init-key ::job-def
  [_ cfg]
  (let [schema [:map {:closed true}]]
    {::jobs/name :file-purge-scheduler
     ::jobs/schema schema
     ::jobs/decoder (sm/decoder schema sm/json-transformer)
     ::jobs/validator (sm/validator schema)
     ::jobs/result-schema [:map [:admitted ::sm/int]]
     ::jobs/handler (fn [_ _] (discover-files cfg))}))
