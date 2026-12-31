(ns scriptum.ownership-test
  "Replay the executable definitions checked by Ansatz against a file store."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [konserve.core :as k]
            [scriptum.checkpoints :as cp]
            [scriptum.core :as sc]
            [scriptum.konserve :as sk]
            [scriptum.ownership :as m]
            [scriptum.yggdrasil.checkpoints :as w]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:dynamic *host* nil)

(use-fixtures :each
  (fn [test]
    (let [dir (.toFile (Files/createTempDirectory "ownership" (make-array FileAttribute 0)))]
      (binding [*host* {:config {:backend :file :path (str dir "/index") :id (random-uuid)}
                        :enrollment (random-uuid) :authority (random-uuid)}]
        (try (test)
             (finally (run! io/delete-file (reverse (file-seq dir)))))))))

(defn- fresh []
  (cp/create! (:config *host*) (:enrollment *host*) [{:body "seed"}]))

(defn- reopen [] (cp/open! (:config *host*) (:enrollment *host*)))

(defn- system [o]
  (p/with-checkpoints (w/system o (:authority *host*))))

(defn- reason [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn- write [s name base]
  (first (p/write-at! s name base (fn [w] (sc/add-doc w {:body name}) :ok))))

(defn- size [r] (sc/count-store-snapshot r :all))

(deftest exact-ownership
  (with-open [o (fresh)]
    (let [s (system o)
          other (p/with-checkpoints (w/system o (random-uuid)))
          base (p/checkpoint-id s)]
      (is (= (p/checkpoint-key s) (p/checkpoint-key other)))
      (is (not (p/supports-conditional-publication? s)))
      (is (= ::p/unsupported (reason #(p/publish! s base base))))
      (doseq [[i tagged?] (map-indexed vector [true false])
              [j caller] (map-indexed vector [s other])]
        (let [name (str "root-" i "-" j)
              allowed (m/entitled tagged? 0 j)]
          (if tagged? (p/retain! s name base) (cp/retain! o name base))
          (let [attempt (get-in (cp/inventory o) [:roots name :attempt])]
            (is (= allowed (contains? (p/root-names caller) name)))
            (is (= (when-not allowed ::p/incomplete) (reason #(p/release! caller [name]))))
            (is (= (m/survive true allowed) (contains? (:roots (cp/inventory o)) name)))
            (when-not allowed (cp/release! o name attempt)))))
      (let [stale (cp/retain! o "native" base)]
        (cp/release! o "native" stale)
        (let [current (cp/retain! o "native" base)]
          (doseq [[ordinal receipt] [[1 stale] [2 current]]]
            (is (= (m/matches 2 ordinal)
                   (nil? (reason #(cp/release! o "native" receipt))))))))
      (p/retain! s "owned" base)
      (p/retain! other "foreign" base)
      (let [before (cp/inventory o)]
        (is (= ::p/root-exists (reason #(p/retain! s "foreign" base))))
        (is (= ::p/incomplete (reason #(p/release! s ["owned" "foreign"]))))
        (is (= before (cp/inventory o))))
      (p/release! s ["owned" "absent" "owned"])
      (p/release! other ["foreign"])
      (is (empty? (:roots (cp/inventory o)))))))

(deftest transfer-and-ancestry
  (let [descriptor
        (with-open [o (fresh)]
          (let [s (system o)
                seed (p/checkpoint-id s)
                a (write s "first" seed)
                b (write s "second" a)
                sibling (write s "sibling" seed)]
            (is (true? (p/includes-checkpoint? s b a)))
            (is (true? (p/includes-checkpoint? s b seed)))
            (is (true? (p/includes-checkpoint? s b b)))
            (is (= ::cp/unheld-snapshot
                   (reason #(p/with-checkpoint s b
                              (fn [_] (throw (ex-info "nested" {:type ::cp/unheld-snapshot})))))))
            (is (false? (p/includes-checkpoint? s b sibling)))
            (is (false? (p/includes-checkpoint? s a b)))
            (is (= ::p/version-gone (reason #(p/includes-checkpoint? s b (random-uuid)))))
            (p/release! s ["first" "sibling"])
            (cp/collect! o)
            (is (= 2 (p/with-checkpoint s a size)))
            (is (= ::p/version-gone (reason #(p/with-checkpoint s sibling size))))
            (p/as-of s b)))]
    (with-open [o (reopen)]
      (let [s (system o)
            id (:version descriptor)]
        (is (= 3 (w/with-view s descriptor size)))
        (is (= ::p/unsupported (reason #(w/with-view s (assoc descriptor :identity []) size))))
        (is (= id (:id (p/snapshot-meta s id))))
        (doseq [[old new] [[true false] [true true] [false true] [false false]]]
          (when (and old new) (p/retain! s "replacement" id))
          (when-not old (p/release! s [(if new "second" "replacement")]))
          (cp/collect! o)
          (is (= (m/protected old new)
                 (k/exists? (:store o) (sk/snapshot-key id) {:sync? true}))))
        (is (= ::p/version-gone (reason #(w/with-view s descriptor size))))))))

(defn- lose-reply [n f]
  ;; Interrupt exactly one durable inventory transition. Konserve's
  ;; four-argument assoc forwards to its five-argument arity.
  (let [persist #'cp/persist!
        original @persist
        left (atom n)]
    (with-redefs-fn
      {persist (fn [owner before after]
                 (let [answer (original owner before after)]
                   (when (zero? (swap! left dec))
                     (throw (ex-info "Simulated lost reply" {:type ::lost})))
                   answer))}
      #(reason f))))

(deftest lost-acknowledgments
  (with-open [o (fresh)]
    (let [s (system o)
          base (p/checkpoint-id s)]
      (is (= ::lost (lose-reply 1 #(write s "reserved" base))))
      (is (= ::lost (lose-reply 2 #(write s "sealed" base))))
      (is (= ::lost (lose-reply 1 #(p/retain! s "held" base))))
      (is (= ::w/failed-callback
             (reason #(p/write-at! s "failed" base
                                   (fn [_] (throw (ex-info "collision" {:type ::p/root-exists})))))))
      (is (= #{"reserved" "sealed" "held" "failed"} (p/root-names s)))))
  (with-open [o (reopen)]
    (let [s (system o)]
      (doseq [[name sealed] [["reserved" false] ["sealed" true] ["held" true] ["failed" false]]]
        (testing name
          (is (= (m/recover true sealed) (contains? (p/root-names s) name)))))
      (is (= 2 (p/with-checkpoint s (get-in (cp/inventory o) [:roots "sealed" :snapshot]) size)))
      (is (= ::lost (lose-reply 1 #(p/release! s ["sealed" "held"]))))))
  (with-open [o (reopen)]
    (let [s (system o)]
      (p/release! s ["sealed" "held"])
      (is (empty? (p/root-names s))))))
