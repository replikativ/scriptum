(ns probe
  (:require [clojure.edn :as edn]
            [konserve.core :as k]
            [scriptum.checkpoints :as cp]
            [scriptum.core :as sc]
            [scriptum.konserve :as sk]))

(defn- doc [s] {:name {:type :string :stored? true :value s}})
(defn- docs [o a]
  (cp/with-snapshot o a #(frequencies (map (fn [d] (get d "name"))
                                           (sc/search-store-snapshot % :all)))))

(defn- refusal [f]
  (try (with-open [_ (f)] :accepted)
       (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn- edit [o root base value]
  (cp/write-at! o root base #(do (sc/add-doc % (doc value)) :edited)))

(defn- author [dir config token]
  (with-open [o (cp/create! config token [(doc "A")])]
    (assert (= ::cp/already-open (refusal #(cp/open! config token))))
    (let [base (:canonical (cp/inventory o))
          b (edit o "first" base "B")
          c (edit o "second" (:snapshot b) "C")
          sibling (edit o "sibling" base "S")
          hold (cp/retain! o "review" (:snapshot c))]
      (assert (= {"A" 1 "S" 1} (docs o (:snapshot sibling))))
      (assert (= {"A" 1 "B" 1 "C" 1} (docs o (:snapshot c))))
      (doseq [[n item] [["first" b] ["second" c] ["sibling" sibling]]]
        (cp/release! o n (:attempt item)))
      (spit (str dir "/receipt.edn")
            {:a base :b (:snapshot b) :c (:snapshot c)
             :s (:snapshot sibling) :hold hold})
      (cp/write-at! o "incomplete" base
                    (fn [w]
                      (sc/add-doc w (doc "interrupted"))
                      (spit (str dir "/ready") "writer")
                      (loop [i 0]
                        (when (= i 600) (throw (ex-info "no contender" {})))
                        (when-not (.exists (java.io.File. dir "halt"))
                          (Thread/sleep 100)
                          (recur (inc i))))
                      (.halt (Runtime/getRuntime) 17))))))

(defn- recover [dir config token]
  (let [{:keys [a b c s hold]} (edn/read-string (slurp (str dir "/receipt.edn")))]
    (assert (= ::cp/wrong-store (refusal #(cp/open! (assoc config :id (random-uuid)) token))))
    (with-open [o (cp/open! config token)]
      (let [{:keys [canonical roots]} (cp/inventory o)
            exists? #(k/exists? (:store o) (sk/snapshot-key %) {:sync? true})]
        (assert (= canonical a))
        (assert (= #{"review"} (set (keys roots))))
        (assert (= hold (get-in roots ["review" :attempt])))
        (assert (= c (get-in roots ["review" :snapshot])))
        (cp/collect! o)
        (assert (every? exists? [a b c]))
        (assert (not (exists? s)))
        (assert (= {"A" 1} (docs o a)))
        (assert (= {"A" 1 "B" 1 "C" 1} (docs o c)))
        (cp/release! o "review" hold)
        (cp/collect! o)
        (assert (not-any? exists? [b c]))
        (assert (= {"A" 1} (docs o a)))
        (println "Recovered A and held A/B/C, removed sibling, then reclaimed B and C.")))))

(defn- config [backend dir]
  (assoc (case backend
           "lmdb" {:backend :lmdb :path (str dir "/index")}
           "h2" {:backend :jdbc :workspace (str dir "/cache")
                 :dbtype "h2" :user "sa" :password ""
                 :dbname (str dir "/db;WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE")})
         :id (random-uuid)))

(defn -main [backend mode dir]
  (require (case backend
             "lmdb" 'konserve-lmdb.store
             "h2" 'konserve-jdbc.core))
  (let [path (str dir "/store.edn")]
    (when (= mode "author")
      (spit path [(config backend dir) (random-uuid)]))
    (let [[config token] (edn/read-string (slurp path))]
      (case mode
        "author" (author dir config token)
        "contender" (do (assert (= ::cp/already-open (refusal #(cp/open! config token))))
                        (println "Second owner refused.")
                        (spit (str dir "/halt") "ok"))
        "recover" (recover dir config token))))
  (shutdown-agents))
