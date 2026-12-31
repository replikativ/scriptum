(ns scriptum.checkpoints-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is use-fixtures]]
            [konserve.core :as k]
            [konserve.gc :as kgc]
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

(deftest a-held-descendant-protects-intermediate-versions
  (let [[before after]
        (with-open [o (create!)]
          (let [a (:canonical (cp/inventory o))
                b (cp/write-at! o "parent" a #(sc/add-doc % (doc "B")))
                c (cp/write-at! o "child" (:snapshot b) #(sc/add-doc % (doc "C")))
                sibling (cp/write-at! o "other" a #(sc/add-doc % (doc "sibling")))]
            (cp/retain! o "change" (:snapshot c))
            (doseq [[root item] [["parent" b] ["child" c] ["other" sibling]]]
              (cp/release! o root (:attempt item)))
            ;; A physically present but unreachable sibling confers no rights.
            (is (= ::cp/unheld-snapshot (error #(docs o (:snapshot sibling)))))
            (is (= ::cp/unheld-snapshot (error #(cp/retain! o "bad" (:snapshot sibling)))))
            (is (= ::cp/unheld-snapshot (error #(cp/write-at! o "bad" (:snapshot sibling) identity))))
            (cp/collect! o)
            [(:snapshot b) (:snapshot c)]))]
    (with-open [o (open!)]
      (with-redefs [sk/snapshot-lineage (fn [& _] (throw (AssertionError. "direct tip walked history")))]
        (is (= #{"base" "B" "C"} (docs o after))))
      (is (= #{"base" "B"} (docs o before)))
      (let [other (cp/write-at! o "retry" before #(sc/add-doc % (doc "D")))]
        (is (= #{"base" "B" "D"} (docs o (:snapshot other)))))
      (is (uuid? (cp/retain! o "before" before)))
      (cp/release! o "change" (get-in (cp/inventory o) [:roots "change" :attempt]))
      (is (= ::cp/unheld-snapshot (error #(docs o after))))
      (is (= #{"base" "B"} (docs o before))))))

(deftest prepare-under-nested-readers
  (with-open [o (create!)]
    (let [a (:canonical (cp/inventory o))
          b (:snapshot (cp/write-at! o "source" a #(sc/add-doc % (doc "B"))))
          c (:snapshot (cp/write-at! o "target" a #(sc/add-doc % (doc "C"))))
          attempt (get-in (cp/inventory o) [:roots "source" :attempt])
          nested #(cp/with-snapshot o %1 (fn [_] (%2)))
          blocked (fn []
                    (doseq [f [#(cp/release! o "source" attempt)
                               #(cp/retain! o "bad" a)
                               #(cp/collect! o)
                               #(.close o)]]
                      (is (= ::cp/reentrant-access (error f)))))
          prepare (fn [writer]
                    (blocked)
                    (is (= ::cp/reentrant-access (error #(docs o a))))
                    (is (= ::cp/reentrant-access (error #(cp/write-at! o "bad" c identity))))
                    (sc/add-doc writer (doc "D"))
                    :ok)
          write #(cp/write-at! o "merged" c prepare)
          result (nested a (fn [] (nested b (fn [] (nested c write)))))]
      (is (= :ok (:result result)))
      (is (= #{"base" "C" "D"} (docs o (:snapshot result))))
      (nested a (fn []
                  (let [fail (fn [_] (throw (ex-info "failed" {:type ::failed})))]
                    (is (= ::failed (error #(cp/write-at! o "failed" c fail))))
                    (is (= ::failed (error #(cp/with-snapshot o c fail)))))
                  (blocked)
                  (is (= #{"base" "B"} (docs o b)))))
      (cp/release! o "failed" (get-in (cp/inventory o) [:roots "failed" :attempt]))
      (is (map? (cp/collect! o))))))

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
    (is (= ::cp/wrong-store (error #(cp/open! (assoc *config* :backend :lmdb) *token*))))
    (is (not (.exists (io/file (:path *config*) "data.mdb"))))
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

(deftest collection-requires-retained-snapshots-on-reread
  (with-open [o (create!)]
    (let [key (sk/snapshot-key (:canonical (cp/inventory o)))
          read-key k/get]
      (doseq [bad [nil {:files {}}]]
        (let [reads (atom 0)
              swept? (atom false)]
          (with-redefs [k/get (fn [store k & args]
                                (if (and (= key k) (= 2 (swap! reads inc)))
                                  bad
                                  (apply read-key store k args)))
                        kgc/sweep! (fn [& _] (reset! swept? true))]
            (is (thrown? clojure.lang.ExceptionInfo (cp/collect! o)))
            (is (= 2 @reads))
            (is (false? @swept?))))))))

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

(deftest generic-store-keeps-backend-options-out-of-the-inventory
  ;; A registry-backed memory store exercises the generic dispatch and
  ;; independent workspace. Only the lifetime of this JVM is claimed.
  (let [cfg {:backend :memory :id (random-uuid)
             :workspace (str (:path *config*) "-workspace")
             :application-option "host-only"}
        backend (dissoc cfg :workspace)
        releases (atom 0)
        release ks/release-store]
    (try
      (with-redefs [ks/release-store (fn [config store opts]
                                       (is (= backend config))
                                       (swap! releases inc)
                                       (release config store opts))]
        (let [{:keys [snapshot attempt]}
              (with-open [o (cp/create! cfg *token* [(doc "base")])]
                (let [base (:canonical (cp/inventory o))
                      stamp (k/get (:store o) sk/format-key nil {:sync? true})]
                  (is (= #{:backend :cache :cache-key :id :enrollment}
                         (set (keys (:owner stamp)))))
                  (is (= :memory (get-in stamp [:owner :backend])))
                  (is (= ::cp/already-open (error #(cp/open! cfg *token*))))
                  (cp/write-at! o "branch" base #(sc/add-doc % (doc "private")))))]
          (is (= 1 @releases))
          (is (= ::cp/wrong-store (error #(cp/open! cfg (random-uuid)))))
          (is (= 2 @releases) "failed admission must release the connection")
          (with-open [o (cp/open! cfg *token*)]
            (let [base (:canonical (cp/inventory o))]
              (is (nil? (:staging (cp/collect! o))))
              (is (= #{"base"} (docs o base)))
              (is (= #{"base" "private"} (docs o snapshot)))
              (cp/release! o "branch" attempt)
              (Thread/sleep 10)
              (cp/collect! o)
              (is (not (k/exists? (:store o) (sk/snapshot-key snapshot) {:sync? true})))
              (is (empty? (:roots (cp/inventory o))))))
          (is (= 3 @releases))))
      (finally (ks/delete-store backend {:sync? true})))))

(deftest generic-admission-verifies-the-empty-keyspace
  (let [cfg {:backend :memory :id (random-uuid)}
        store (ks/create-store cfg {:sync? true})]
    (try
      (k/assoc store :untouched 42 {:sync? true})
      ;; A backend's existence check may see only its own marker.
      (with-redefs [ks/store-exists? (constantly false)
                    ks/create-store (constantly store)]
        (doseq [[suffix enumerate] [["nonempty" k/keys] ["unknown" (constantly nil)]]]
          (let [config (assoc cfg :workspace (str (:path *config*) suffix))]
            (with-redefs [k/keys enumerate]
              (is (= ::cp/store-create-failed
                     (error #(with-open [_ (cp/create! config *token* [])] nil)))))
            (is (nil? (k/get store sk/format-key nil {:sync? true})))
            (is (= 42 (k/get store :untouched nil {:sync? true}))))))
      (finally (ks/delete-store cfg {:sync? true})))))

(deftest refuse-unsafe-configurations
  (doseq [cfg [(assoc *config* :flags 0)
               (assoc *config* :backend :lmdb :flags 0)
               (assoc *config* :config {:sync-blob? false})
               {:backend :tiered :id (random-uuid) :workspace (:path *config*)
                :write-policy :write-behind}
               {:backend :memory :id (random-uuid)}]]
    (is (= ::cp/unsupported-store (error #(cp/create! cfg *token* [])))))
  (is (not (.exists (io/file (:path *config*))))))

(deftest interrupted-collection-drains-dispatched-deletes
  (with-open [o (create!)]
    (let [s (:store o)
          seed (:canonical (cp/inventory o))
          victim (random-uuid)
          _ (k/assoc s victim "unreferenced" {:sync? true})
          _ (Thread/sleep 10)
          started (promise)
          released (promise)
          finished (promise)
          caller (promise)
          outcome (promise)
          original k/dissoc]
      (with-redefs [k/dissoc (fn [store key opts]
                               (if (= victim key)
                                 (try (deliver started true)
                                      (deref released 10000 :timeout)
                                      (original store key opts)
                                      (finally (deliver finished true)))
                                 (original store key opts)))]
        (let [worker (future
                       (deliver caller (Thread/currentThread))
                       (let [status (try (cp/collect! o) :returned
                                         (catch InterruptedException _ :interrupted)
                                         (catch Throwable _ :failed))]
                         (deliver outcome [status (realized? finished) (Thread/interrupted)])))]
          (try
            (is (= true (deref started 10000 :timeout)))
            (.interrupt ^Thread @caller)
            (is (= :blocked (deref outcome 300 :blocked)))
            (finally (deliver released true)))
          (is (= true (deref finished 10000 :timeout)))
          (is (= [:interrupted true true] (deref outcome 10000 :timeout)))
          (deref worker 10000 :timeout)
          (is (= #{"base"} (docs o seed))))))))

(deftest repeated-indirect-review-reads
  (with-open [o (create!)]
    (let [base (:canonical (cp/inventory o))
          edits (loop [chain [] tip base]
                  (if (= 16 (count chain))
                    chain
                    (let [name (str "edit" (count chain))
                          edit (cp/write-at! o name tip #(sc/add-doc % (doc name)))]
                      (when-let [[slot previous] (peek chain)]
                        (cp/release! o slot (:attempt previous)))
                      (recur (conj chain [name edit]) (:snapshot edit)))))
          address (:snapshot (second (first edits)))
          [slot last-edit] (peek edits)
          lineage (sk/snapshot-lineage (:store o) #{base (:snapshot last-edit)})
          inspect #(docs o address)
          visits (atom [])
          read! @#'sk/retained-snapshot]
      (with-redefs-fn
        {#'sk/retained-snapshot (fn [store id]
                                  (swap! visits conj id)
                                  (read! store id))}
        (fn []
          (is (= #{"base" "edit0"} (inspect)))
          (is (= lineage (set @visits)))
          (reset! visits [])
          (dotimes [_ 16] (is (= #{"base" "edit0"} (inspect))))
          (is (= {address 16} (frequencies @visits)))
          ;; An already materialized file cannot stand in for a
          ;; missing durable blob on the cached membership path.
          (with-redefs [k/exists? (constantly false)]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"missing blob" (inspect))))
          (reset! visits [])
          (is (= #{"base" "edit0"} (inspect)))
          (is (= lineage (set @visits)))
          (reset! visits [])
          (is (true? (cp/includes? o (:snapshot last-edit) address)))
          (is (some #{base} @visits))
          (cp/collect! o)
          (reset! visits [])
          (is (= #{"base" "edit0"} (inspect)))
          (is (= lineage (set @visits)))
          (is (= ::failed (error #(cp/with-snapshot o address
                                    (fn [_] (throw (ex-info "failed" {:type ::failed})))))))
          (reset! visits [])
          (is (= #{"base" "edit0"} (inspect)))
          (is (= lineage (set @visits)))
          (cp/release! o slot (:attempt last-edit))
          (is (= ::cp/unheld-snapshot (error inspect))))))))
