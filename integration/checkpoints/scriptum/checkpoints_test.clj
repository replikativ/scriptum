(ns scriptum.checkpoints-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is use-fixtures]]
            [konserve.core :as k]
            [konserve.store :as ks]
            [scriptum.checkpoints :as cp]
            [scriptum.core :as sc]
            [scriptum.konserve :as sk])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:dynamic *config* nil)
(def ^:dynamic *token* nil)

(use-fixtures :each
  (fn [test]
    (let [dir (.toFile (Files/createTempDirectory "scriptum-owner" (make-array FileAttribute 0)))]
      (binding [*config* {:backend :file :path (str dir "/index") :id (random-uuid)}
                *token* (random-uuid)]
        (try (test)
             (finally (run! io/delete-file (reverse (file-seq dir)))))))))

(defn- doc [s] {:name {:type :string :value s :stored? true}})
(defn- create! [] (cp/create! *config* *token* [(doc "base")]))
(defn- open! [] (cp/open! *config* *token*))
(defn- docs [owner snapshot]
  (cp/with-snapshot owner snapshot
    #(into #{} (map (fn [d] (get d "name"))) (sc/search-store-snapshot % :all))))
(defn- error [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(deftest durable-transfer-and-collision
  (let [[address attempt]
        (with-open [o (create!)]
          (let [base (:canonical (cp/inventory o))
                {:keys [snapshot attempt result]}
                (cp/write-at! o "a" base #(do (sc/add-doc % (doc "review")) :ok))]
            (is (= :ok result))
            (is (= #{"base"} (docs o base)))
            (is (= #{"base" "review"} (docs o snapshot)))
            (is (= ::cp/already-open (error open!)))
            (is (= ::cp/root-exists (error #(cp/retain! o "a" base))))
            (is (= ::cp/root-exists
                   (error #(cp/write-at! o "a" base (fn [_] (is false))))))
            (let [hold (cp/retain! o "b" snapshot)]
              (cp/release! o "a" attempt)
              (cp/collect! o)
              [snapshot hold])))]
    (with-open [o (open!)]
      (is (= #{"base" "review"} (docs o address)))
      (cp/release! o "b" attempt)
      (cp/release! o "b" attempt)
      (let [base (:canonical (cp/inventory o))
            new-id (cp/retain! o "b" base)]
        (is (= ::cp/wrong-attempt (error #(cp/release! o "b" attempt))))
        (is (= new-id (get-in (cp/inventory o) [:roots "b" :attempt])))
        (is (= ::cp/unheld-snapshot (error #(docs o address))))
        (Thread/sleep 10)
        (cp/collect! o)
        (is (not (k/exists? (:store o) (sk/snapshot-key address) {:sync? true})))
        (is (= #{"base"} (docs o base)))))))

(deftest legacy-access-and-identity
  (let [base (with-open [o (create!)] (:canonical (cp/inventory o)))
        store (ks/connect-store *config* {:sync? true})
        before (k/get store sk/format-key nil {:sync? true})]
    (doseq [f [#(sk/mark store)
               #(sk/gc! store (:id *config*))
               #(sk/gc-cache! store "unused")
               #(sk/delete-branch! store "main")]]
      (is (= ::sk/owner-required (error f))))
    (is (= ::cp/store-create-failed (error create!)))
    (is (= ::cp/not-initializing (error #(cp/resume-creation! *config* *token* []))))
    (is (thrown? Exception (cp/open! *config* (random-uuid))))
    (is (= ::cp/wrong-store (error #(cp/open! (assoc *config* :id (random-uuid)) *token*))))
    (is (= before (k/get store sk/format-key nil {:sync? true})))
    (with-open [o (open!)]
      (is (= #{"base"} (docs o base))))))

(deftest creation-refuses-existing-stores
  (is (.mkdir (io/file (:path *config*))))
  (is (= ::cp/store-create-failed (error create!)))
  (is (empty? (.list (io/file (:path *config*)))))
  (let [s (ks/connect-store *config* {:sync? true})]
    (sk/ensure-format! s)
    (is (= ::cp/store-create-failed (error create!)))
    (is (= {:version 3} (k/get s sk/format-key nil {:sync? true})))
    (is (set? (sk/gc! s (:id *config*))))))

(deftest replaced-directory-is-never-swept
  (with-open [o (create!)]
    (let [path (:path *config*)
          original (io/file (str path ".original"))]
      (is (.renameTo (io/file path) original))
      (let [replacement (ks/create-store *config* {:sync? true})]
        (k/assoc replacement :untouched 42 {:sync? true})
        (is (= ::cp/replaced-directory (error #(cp/collect! o))))
        (is (= 42 (k/get replacement :untouched nil {:sync? true}))))))
  (is (= ::cp/wrong-store (error open!))))

(deftest interrupted-creation-and-attempt
  (let [fail (fn [& _] (throw (ex-info "interrupted" {:type ::interrupted})))]
    (with-redefs [sc/seal-generation! fail]
      (is (= ::interrupted (error create!))))
    (is (= ::cp/partial-creation (error open!)))
    (with-open [o (cp/resume-creation! *config* *token* [(doc "base")])]
      (let [base (:canonical (cp/inventory o))]
        (is (= #{"base"} (docs o base)))
        (is (= ::interrupted (error #(cp/write-at! o "a" base fail))))
        (is (= ::cp/recovery-required (error #(cp/collect! o))))
        (is (= :writing (get-in (cp/inventory o) [:roots "a" :status])))))
    (with-redefs [sk/cleanup-detached-workspace! (constantly false)]
      (is (= ::cp/cleanup-pending (error open!))))
    (with-open [o (open!)]
      (is (empty? (:roots (cp/inventory o))))
      (is (map? (cp/collect! o))))))

(deftest collector-waits-for-read-and-write
  (with-open [o (create!)]
    (let [base (:canonical (cp/inventory o))]
      (doseq [op [#(cp/with-snapshot o base %) #(cp/write-at! o "attempt" base %)]]
        (let [entered (promise)
              finish (promise)
              started (promise)
              active (future (op (fn [_]
                                   (deliver entered true)
                                   (is (= ::cp/reentrant-access (error #(cp/collect! o))))
                                   (deref finish 10000 nil))))]
          (try
            (is (true? (deref entered 10000 nil)))
            (let [collector (future (deliver started true) (cp/collect! o))]
              (is (true? (deref started 10000 nil)))
              (is (= :waiting (deref collector 100 :waiting)))
              (deliver finish true)
              (is (some? (deref active 10000 nil)))
              (is (map? (deref collector 10000 nil))))
            (finally (deliver finish true))))))))

(deftest refuse-incomplete-history-before-collection
  (with-open [o (create!)]
    (let [base (:canonical (cp/inventory o))
          {:keys [snapshot]} (cp/write-at! o "review" base #(sc/add-doc % (doc "review")))
          store (:store o)
          parent (first (sk/snapshot-parents store snapshot))]
      (k/assoc store :untouched 42 {:sync? true})
      (k/dissoc store (sk/snapshot-key parent) {:sync? true})
      (Thread/sleep 10)
      (is (thrown? clojure.lang.ExceptionInfo (cp/collect! o)))
      (is (= 42 (k/get store :untouched nil {:sync? true})))))
  (is (thrown? clojure.lang.ExceptionInfo (open!))))

(deftest seed-fails-before-first-stamp
  (with-redefs [k/update (fn [& _] (throw (ex-info "unavailable" {:type ::failed})))]
    (is (= ::failed (error create!))))
  (is (= ::cp/wrong-store (error open!)))
  (is (= ::cp/wrong-store (error #(cp/resume-creation! *config* *token* []))))
  (is (= ::cp/store-create-failed (error create!))))

(deftest managed-upload-failure-stays-inside-the-owner
  (with-open [o (create!)]
    (let [base (:canonical (cp/inventory o))
          caller (Thread/currentThread)
          calls (atom [])]
      (with-redefs [k/bassoc (fn [& _]
                               (swap! calls conj (Thread/currentThread))
                               (throw (java.io.IOException. "upload interrupted")))]
        (is (thrown? java.io.IOException
                     (cp/write-at! o "failed" base #(sc/add-doc % (doc "private"))))))
      (is (= [caller] @calls) "no detached uploads can outlive the failed call")
      (cp/release! o "failed" (get-in (cp/inventory o) [:roots "failed" :attempt]))
      (cp/collect! o)
      (is (= #{"base"} (docs o base))))))

(deftest an-older-dependency-refuses-before-creation
  (let [resolve-fn requiring-resolve]
    (with-redefs [requiring-resolve (fn [sym]
                                      (when-not (= sym 'konserve.filestore/cleanup-staging!)
                                        (resolve-fn sym)))]
      (is (= ::cp/unsupported-konserve (error create!)))
      (is (not (.exists (io/file (:path *config*))))))))

(deftest staging-requires-valid-ownership-and-lineage
  (let [{:keys [canonical]} (with-open [o (create!)] (cp/inventory o))
        file (io/file (:path *config*) (str canonical ".ksv." (random-uuid) ".new"))
        store (ks/connect-store *config* {:sync? true})
        snapshot (sk/read-snapshot store canonical)]
    (spit file "uncommitted stage")
    (is (= ::cp/wrong-store (error #(cp/open! (assoc *config* :id (random-uuid)) *token*))))
    (is (.exists file))
    (k/dissoc store (sk/snapshot-key canonical) {:sync? true})
    (is (thrown? clojure.lang.ExceptionInfo (open!)))
    (is (.exists file))
    (k/assoc store (sk/snapshot-key canonical) snapshot {:sync? true})
    (with-open [o (open!)]
      (is (not (.exists file)))
      (is (= #{"base"} (docs o canonical))))))
