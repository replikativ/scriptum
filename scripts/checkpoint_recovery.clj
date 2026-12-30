(ns checkpoint-recovery
  "Run only via scripts/checkpoint-recovery.sh on a disposable store."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [konserve.core :as k]
            [scriptum.checkpoints :as cp]
            [scriptum.core :as sc]
            [scriptum.konserve :as sk]))

(let [[dir step] *command-line-args*
      config {:backend :file :path (str dir "/index")
              :id #uuid "89aa4115-9dba-4daa-908f-c931586c2ead"}
      token #uuid "bafdc6e9-9dbd-4542-9974-bf229dbcf7ac"
      docs [{:name {:type :string :value "base" :stored? true}}]
      segment (io/file dir "segment")
      segment-key (io/file dir "key.edn")
      snapshot-key (io/file dir "snapshot.edn")
      stop! (fn [& _]
              (spit (io/file dir step) step)
              ;; This isolated worker has no other tasks. Kill it without
              ;; running any JVM shutdown hooks or closing the owner.
              (.waitFor (.start (ProcessBuilder.
                                 ^java.util.List ["/bin/kill" "-KILL"
                                                  (str (.pid (java.lang.ProcessHandle/current)))])))
              (throw (ex-info "SIGKILL failed" {})))]
  (println "Checkpoint restart" step)
  (case step
    "seed" (with-redefs [sc/seal-generation! stop!] (cp/create! config token docs))
    "resume" (with-open [_ (cp/resume-creation! config token docs)] nil)
    (with-open [o (cp/open! config token)]
      (let [{:keys [canonical roots]} (cp/inventory o)
            read-at #(cp/with-snapshot o % (fn [reader]
                                             (into #{} (map (fn [d] (get d "name")))
                                                   (sc/search-store-snapshot reader :all))))
            write! #(cp/write-at! o "review" canonical
                                  (fn [writer]
                                    (sc/add-doc writer {:name {:type :string :value "private"
                                                               :stored? true}})))
            review (get roots "review")
            held (get roots "retained")]
        (assert (= #{"base"} (read-at canonical)))
        (when-not (#{"transfer" "release" "collect" "verify"} step)
          (assert (empty? roots)))
        (case step
          "reserve" (with-redefs [sc/begin-generation stop!] (write!))
          "edit" (cp/write-at! o "review" canonical stop!)
          ;; Stop inside the first new segment stream. Save this tiny
          ;; fixture separately so the next JVM can retry the exact key.
          "stream"
          (let [put k/bassoc]
            (with-redefs [k/bassoc
                          (fn [store key input opts]
                            (let [bytes (.readAllBytes input)
                                  calls (atom 0)
                                  stream (proxy [java.io.ByteArrayInputStream] [bytes]
                                           (read
                                             ([] (proxy-super read))
                                             ([buf off len]
                                              (when (= 2 (swap! calls inc)) (stop!))
                                              (proxy-super read buf off (min 1 len)))))]
                              (spit segment-key (pr-str key))
                              (with-open [out (io/output-stream segment)] (.write out bytes))
                              (put store key stream opts)))]
              (write!)))
          "snapshot"
          (let [update! k/update
                store (:store o)
                key (edn/read-string (slurp segment-key))]
            (assert (not-any? #(.endsWith (.getName %) ".new")
                              (.listFiles (io/file (:path config)))))
            (assert (not (k/exists? store key {:sync? true})))
            (with-open [in (io/input-stream segment)]
              (k/bassoc store key in {:sync? true}))
            (let [retried (k/bget store key #(.readAllBytes (:input-stream %)) {:sync? true})]
              (assert (java.util.Arrays/equals ^bytes retried ^bytes (java.nio.file.Files/readAllBytes (.toPath segment)))))
            (with-redefs [k/update
                          (fn [store key f opts]
                            (if (= [:scriptum :snapshot] (take 2 key))
                              (update! store key (fn [_]
                                                   (spit snapshot-key (pr-str key))
                                                   (stop!)) nil opts)
                              (update! store key f nil opts)))]
              (write!)))
          "seal"
          (let [seal sc/seal-generation!
                key (edn/read-string (slurp snapshot-key))]
            (assert (not (k/exists? (:store o) key {:sync? true})))
            (with-redefs [sc/seal-generation! (fn [w] (seal w nil nil) (stop!))]
              (write!)))
          "hold" (with-redefs [sc/release-generation! stop!] (write!))
          "transfer" (do
                       (assert (= #{"base" "private"} (read-at (:snapshot review))))
                       (cp/retain! o "retained" (:snapshot review))
                       (stop!))
          "release" (do
                      (assert (= (:snapshot review) (:snapshot held)))
                      (cp/release! o "review" (:attempt review))
                      (stop!))
          "collect" (do
                      (assert (nil? review))
                      (with-redefs [sk/gc-cache! stop!] (cp/collect! o)))
          "verify" (do
                     (assert (= #{"retained"} (set (keys roots))))
                     (cp/collect! o)
                     (assert (= #{"base" "private"} (read-at (:snapshot held))))
                     (cp/release! o "retained" (:attempt held))
                     (cp/collect! o)
                     (assert (empty? (:roots (cp/inventory o))))))))))
(shutdown-agents)
