(ns scriptum.yggdrasil-test
  "Yggdrasil compliance tests for scriptum adapter."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [scriptum.yggdrasil :as sy]
            [scriptum.core :as pl]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [org.replikativ.scriptum BranchIndexWriter]))

(defn- temp-dir []
  (str (Files/createTempDirectory "scriptum-test-"
                                  (make-array FileAttribute 0))))

(defn- delete-dir-recursive [path]
  (let [dir (java.io.File. path)]
    (when (.exists dir)
      (doseq [f (reverse (file-seq dir))]
        (.delete f)))))

(defn- make-fixture
  "Create a compliance test fixture for a fresh scriptum system.
   All fixture functions return the (possibly updated) system value."
  []
  {:create-system (fn []
                    (let [path (temp-dir)]
                      (sy/create path {:system-name "test-scriptum"})))
   :mutate (fn [sys]
             (let [writer (get (:writers sys) (:current-branch-name sys))]
               (pl/add-doc writer {:content (str "doc-" (System/nanoTime))})
               sys))
   :commit (fn [sys msg]
             (let [writer (get (:writers sys) (:current-branch-name sys))]
               (pl/commit! writer msg)
               sys))
   :close! (fn [sys]
             (sy/close! sys))
   ;; Data consistency operations
   :write-entry (fn [sys key value]
                  (let [writer (get (:writers sys) (:current-branch-name sys))]
                    (pl/add-doc writer {:_key {:value key :type :string :stored? true}
                                        :_value {:value value :type :text :stored? true}})
                    sys))
   :read-entry (fn [sys key]
                 (let [writer (get (:writers sys) (:current-branch-name sys))
                       results (pl/search writer {:term [:_key key]})]
                   (get (first results) "_value")))
   :count-entries (fn [sys]
                    (let [writer (get (:writers sys) (:current-branch-name sys))]
                      (pl/num-docs writer)))
   :delete-entry (fn [sys key]
                   (let [writer (get (:writers sys) (:current-branch-name sys))]
                     (pl/delete-docs writer "_key" key)
                     sys))
   :supports-concurrent? false})

;; ============================================================
;; Run all compliance tests
;; ============================================================

(deftest ^:compliance full-compliance-suite
  (let [fixture (make-fixture)]
    (if (ns-resolve 'yggdrasil.types 'deleted-snapshot-ids)
      ;; The ordinary adapter implements the original deletion-list API.
      ;; Under the newer protocol the coordinator MUST reject it. Exercise
      ;; every other compliance test, including those after the sweep test.
      (doseq [[_ tests] compliance/all-tests
              check tests]
        (if (= check compliance/test-gc-sweep)
          (testing "legacy collection cannot accept a retention list"
            (is (= ::p/unknown-sweep-contract
                   (try (check fixture) :accepted
                        (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))
          (check fixture)))
      (compliance/run-compliance-tests fixture))))

;; ============================================================
;; Individual test groups (for targeted debugging)
;; ============================================================

(deftest system-identity-tests
  (let [fix (make-fixture)]
    (compliance/test-system-identity fix)))

(deftest snapshotable-tests
  (let [fix (make-fixture)]
    (compliance/test-snapshot-id-after-commit fix)
    (compliance/test-parent-ids-root-commit fix)
    (compliance/test-parent-ids-chain fix)
    (compliance/test-snapshot-meta fix)
    (compliance/test-as-of fix)))

(deftest branchable-tests
  (let [fix (make-fixture)]
    (compliance/test-initial-branches fix)
    (compliance/test-create-branch fix)
    (compliance/test-checkout fix)
    (compliance/test-branch-isolation fix)
    (compliance/test-delete-branch fix)))

(deftest branch-source-must-exist
  (let [{:keys [create-system write-entry read-entry commit]} (make-fixture)
        sys (atom (create-system))
        branch-dir (java.io.File. (:base-path @sys) "branches")
        branches #(set (.list branch-dir))
        read-doc (fn [branch key] (read-entry (p/checkout @sys branch) key))]
    (try
      (swap! sys #(-> %
                      (write-entry "shared" "base")
                      (commit "base")
                      (p/branch! :other)
                      (write-entry "later" "main only")
                      (commit "main advanced")))
      (let [before (branches)]
        (doseq [source [:missing "missing" :missing/main (random-uuid) (str (random-uuid))]]
          (testing (pr-str source)
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Source branch not found"
                                  (swap! sys p/branch! :unexpected source)))
            (is (= #{:main :other} (p/branches @sys)))
            (is (= before (branches)))
            (is (= :main (p/current-branch @sys)))
            (is (= "main only" (read-doc :main "later")))
            (is (= "base" (read-doc :other "shared")))
            (is (nil? (read-doc :other "later"))))))
      (swap! sys #(-> %
                      (p/branch! :implicit)
                      (p/branch! :default nil)
                      (p/branch! :explicit :other)
                      (p/branch! :named "other" {})))
      (doseq [branch [:implicit :default]]
        (is (= "main only" (read-doc branch "later"))))
      (doseq [branch [:explicit :named]]
        (is (= "base" (read-doc branch "shared")))
        (is (nil? (read-doc branch "later"))))
      (finally
        (sy/close! @sys)
        (delete-dir-recursive (:base-path @sys))))))

(deftest graphable-tests
  (let [fix (make-fixture)]
    (compliance/test-history fix)
    (compliance/test-history-limit fix)
    (compliance/test-ancestors fix)
    (compliance/test-ancestor-predicate fix)
    (compliance/test-common-ancestor fix)
    (compliance/test-commit-graph fix)
    (compliance/test-commit-info fix)))

(deftest mergeable-tests
  (let [fix (make-fixture)]
    (compliance/test-merge fix)
    (compliance/test-merge-parent-ids fix)
    (compliance/test-conflicts-empty-for-compatible fix)))

(deftest data-consistency-tests
  (let [fix (make-fixture)]
    (compliance/test-write-read-roundtrip fix)
    (compliance/test-count-after-writes fix)
    (compliance/test-multiple-entries-readable fix)
    (compliance/test-branch-data-isolation fix)
    (compliance/test-merge-data-visibility fix)
    (compliance/test-as-of-data-consistency fix)
    (compliance/test-delete-entry-consistency fix)
    (compliance/test-overwrite-entry fix)))

(deftest direct-sweep-cannot-discard-retained-ids
  (when (ns-resolve 'yggdrasil.types 'deleted-snapshot-ids)
    (let [{:keys [create-system mutate commit close!]} (make-fixture)
          sys (create-system)]
      (try
        (let [s (-> sys mutate (commit "one"))
              id (p/snapshot-id s)
              s (-> s mutate (commit "two"))
              before (vec (p/history s))]
          (is (not= id (p/snapshot-id s)))
          (is (false? (:garbage-collectable (p/capabilities s))))
          (is (= ::p/unknown-sweep-contract
                 (try (p/gc-sweep! s #{id}) :accepted
                      (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))
          (is (= before (vec (p/history s)))))
        (finally (close! sys))))))
