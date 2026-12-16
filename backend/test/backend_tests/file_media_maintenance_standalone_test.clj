;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-maintenance-standalone-test
  (:require
   [clojure.string :as str]
   [clojure.test :as t]
   [maintenance.file-media.standalone :as standalone]))

(defn- run-help
  [& args]
  (binding [*command-line-args* args]
    (with-out-str (load-string (standalone/render-script)))))

(t/deftest reports-the-two-standalone-commands-by-default
  (t/is (= "Usage: java -jar penpot.jar file-media-maintenance.clj inventory|repair [options]"
           (str/trim (run-help)))))

(t/deftest forwards-inventory-help-to-the-existing-command
  (t/is (str/includes? (run-help "inventory" "--help") "--lower-file-id")))

(t/deftest forwards-repair-help-to-the-existing-command
  (t/is (str/includes? (run-help "repair" "--help") "--blank-storage-id")))

(t/deftest generates-the-same-script-from-the-same-sources
  (t/is (= (standalone/render-script) (standalone/render-script))))
