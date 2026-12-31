(ns worlds
  "Disposable private-world checks. Use bash worlds.sh."
  (:require [scriptum.yggdrasil.checkpoints :as b]
            [clojure.edn :as edn]
            [org.replikativ.spindel.core :as sp :refer [task]]
            [org.replikativ.spindel.stores :as stores]
            [org.replikativ.spindel.stores.store :as store]
            [org.replikativ.spindel.stores.yggdrasil :as y]
            [scriptum.checkpoints :as cp]
            [scriptum.core :as sc]
            [yggdrasil.protocols :as p]))

(defn- documents [reader]
  (frequencies (map #(get % "name") (sc/search-store-snapshot reader :all))))

(def checks (atom []))
(defn- check [label x]
  (when-not x (throw (ex-info (str "Unexpected result " label) {:check label})))
  (swap! checks conj label))
(defn- done [p] (deref p 30000 ::timeout))
(defn- close! [w]
  (let [outcome (stores/await-closed (stores/close! w) 30000)]
    (when-not (= :deleted (:status outcome))
      (throw (ex-info "Incomplete cleanup" {:outcome outcome})))))
(defn- doc [name] {:name {:type :string :stored? true :value name}})
(defn- write! [w ref f]
  (sp/value (sp/with-world w (task (stores/write ref f))) 30000 ::timeout))
(defn- add! [w ref value]
  (write! w ref (fn [writer] (sc/add-doc writer (doc value)) :ok)))
(defn- reason [f] (try (f) nil (catch Exception e (:type (ex-data e)))))

(defn- preflight! [sys owner]
  (let [s (p/with-checkpoints sys)
        base (p/checkpoint-id s)
        name (str "test-" (random-uuid))
        foreign (str "foreign-" (random-uuid))
        attempt (cp/retain! owner foreign base)]
    (check :missing (= ::p/version-gone (reason #(p/with-checkpoint s (random-uuid) documents))))
    (check :collision (= ::p/root-exists (reason #(p/retain! s foreign base))))
    (check :foreign-protected (= ::p/incomplete (reason #(p/release! s [foreign]))))
    (check :foreign-intact (and (empty? (p/root-names s))
                                (contains? (:roots (cp/inventory owner)) foreign)))
    (cp/release! owner foreign attempt)
    (p/retain! s name base)
    (p/release! s [name])
    (p/release! s [name])
    (check :no-async (= ::p/unsupported (reason #(p/as-of s base {:sync? false}))))
    (check :preflight-empty (empty? (p/root-names s)))))

(defn- detached-review! [root ref owner]
  ;; A separate two-fork chain. Close BOTH worlds before looking at the
  ;; retained review. A live parent would otherwise mask an unprotected base.
  (let [parent (stores/fork! root)
        _ (check :edit-detached-parent (= :ok (add! parent ref "parent")))
        child (stores/fork! parent)
        _ (check :edit-detached-child (= :ok (add! child ref "child")))
        {:keys [status holder changes]} (done (stores/retain! (stores/changes child)))]
    (check :retain-detached (= :retained status))
    (close! child)
    (close! parent)
    (cp/collect! owner)
    (try
      (check :detached-after (= {"A" 1 "parent" 1 "child" 1}
                                (stores/view-change changes :search :after documents)))
      (let [before (try (stores/view-change changes :search :before documents)
                        (catch Exception e (:type (ex-data e))))]

        (check :detached-before (= {"A" 1 "parent" 1} before)))
      (finally (close! holder)))))

(defn- prepare! [root ref owner]
  (let [proposal (stores/fork! root)
        target (stores/fork! root)
        _ (check :proposal-write (= :ok (add! proposal ref "proposed")))
        _ (check :target-write (= :ok (add! target ref "concurrent")))
        {:keys [status holder changes]} (done (stores/retain! (stores/changes proposal)))
        merge! (fn [{:keys [before after target writer]}]
                 (when-not (and (= {"A" 1} (documents before))
                                (= {"A" 1 "proposed" 1} (documents after))
                                (= {"A" 1 "concurrent" 1} (documents target)))
                   (throw (ex-info "Unexpected resolver inputs" {})))
                 ;; Application merge rule for the one additive change.
                 (sc/add-doc writer (doc "proposed"))
                 :ok)]
    (check :proposal-retained (= :retained status))
    (close! proposal)
    (cp/collect! owner)
    (check :conflict (= :conflict (:status (done (stores/land-in-fork! target changes)))))
    (let [prepared (done (stores/prepare! changes target merge!))]
      (close! holder)

      (check :prepared (= :retained (:status prepared)))
      (cp/collect! owner)
      (check :target-still-isolated (= {"A" 1 "concurrent" 1}
                                       (stores/view-in target ref documents)))
      (check :prepared-adoption (= :landed (:status (done (stores/land-in-fork! target (:changes prepared))))))
      (close! (:holder prepared))
      (cp/collect! owner)
      (check :combined (= {"A" 1 "proposed" 1 "concurrent" 1}
                          (stores/view-in target ref documents))))
    (close! target)))

(defn- failed-write! [root ref owner]
  (let [w (stores/fork! root)
        raised (reason #(write! w ref
                                (fn [writer]
                                  (sc/add-doc writer (doc "never"))
                                  ;; Callback exceptions must never masquerade
                                  ;; as reservation collisions to Spindel.
                                  (throw (ex-info "Expected failure" {:type ::p/root-exists})))))]
    (check :callback-failed (= ::b/failed-callback raised))
    (check :no-failed-result (= {"A" 1} (stores/view-in w ref documents)))
    (check :failed-reservation (= [:writing] (mapv :status (vals (:roots (cp/inventory owner))))))
    (close! w)
    (cp/collect! owner)
    (check :failed-cleanup (empty? (:roots (cp/inventory owner))))))

(defn- exercise! [owner]
  (let [sys (b/system owner (random-uuid))
        provider (y/world-store sys)
        root (sp/world)
        a {"A" 1}
        ab (assoc a "B" 1)
        abc (assoc ab "C" 1)]
    (preflight! sys owner)
    (let [base (stores/register! root :search provider)
          ref (stores/store-ref root :search)
          report (sp/with-world root (sp/spin (stores/query ref documents)))
          query #(sp/value (sp/in-world % report) 30000 ::timeout)
          author (stores/fork! root)
          sibling (stores/fork! root)]
      (check :publication-off (not (store/-can-publish? provider)))
      (check :inherited (= a (query author) (query sibling) (query root)))
      (check :no-roots-at-fork (empty? (store/-branches provider)))
      (check :author-write (= :ok (add! author ref "B")))
      (check :invalidated (= ab (query author)))
      (check :isolated (= a (query sibling) (query root)))
      (let [child (stores/fork! author)]
        (check :nested-base (= ab (query child)))
        (check :child-write (= :ok (add! child ref "C")))
        (check :nested-view (= abc (query child)))
        (check :parent-still-isolated (= ab (query author)))
        (let [{:keys [status holder changes]} (done (stores/retain! (stores/changes child)))]
          (check :retain-child (= :retained status))
          (close! child)
          (cp/collect! owner)
          (check :child-base (= ab (stores/view-change changes :search :before documents)))
          (check :child-review-after-deletion (= abc (stores/view-change changes :search :after documents)))
          (check :adopt-child (= :landed (:status (done (stores/land-in-fork! author changes)))))
          (close! holder)))
      (cp/collect! owner)
      (check :adopted (= abc (query author)))
      (check :sibling-still-isolated (= a (query sibling)))
      (let [{:keys [status holder changes]} (done (stores/retain! (stores/changes author)))]
        (check :retain-author (= :retained status))
        (close! author)
        (cp/collect! owner)
        (check :retained-base (= a (stores/view-change changes :search :before documents)))
        (check :retained-after-deletion (= abc (stores/view-change changes :search :after documents)))
        (check :adopt-sibling (= :landed (:status (done (stores/land-in-fork! sibling changes)))))
        ;; A disposable refusal test. The provider refuses canonical moves.
        (let [plan (stores/publication-plan changes [:search])
              reply (done (stores/publish! root changes plan))]
          (check :refused (and (= :failed (:status reply))
                               (= ::stores/unsupported (:type (ex-data (:error reply))))
                               (empty? (:published reply)))))
        (close! holder))
      (cp/collect! owner)
      (check :sibling-retained (= abc (query sibling) (stores/view-in sibling ref documents)))
      (check :seed-retained (= a (query root) (stores/view-in root ref documents)))
      (check :seed-id (= base (store/-head provider)))
      (close! sibling)
      (failed-write! root ref owner)
      (prepare! root ref owner)
      (detached-review! root ref owner)
      (close! root)
      (check :no-spindel-leftovers (empty? (stores/leftovers provider)))
      (check :no-native-holds (empty? (store/-branches provider)))
      (cp/collect! owner)
      base)))

(defn- config [dir backend]
  (if (= backend :h2)
    {:backend :jdbc :id (random-uuid) :workspace (str dir "/cache")
     :dbtype "h2" :user "sa" :password ""
     :dbname (str dir "/db;WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE")}
    {:backend backend :id (random-uuid) :path (str dir "/index")}))

(defn- refuse-existing-lmdb! [dir]
  (let [path (java.io.File. dir "unrelated")
        cfg {:backend :lmdb :path (.getAbsolutePath path) :id (random-uuid)}
        token (random-uuid)
        refused? #(= ::cp/store-create-failed
                     (reason (fn [] (with-open [_ (cp/create! cfg token [])] :created))))]
    (assert (.mkdir path))
    (check :reject-empty-directory (refused?))
    (check :no-database-created (empty? (.list path)))
    (let [marker (java.io.File. path "existing")]
      (spit marker "preserve")
      (check :reject-populated-directory (refused?))
      (check :untouched (= ["existing"] (vec (.list path))))
      (check :preserved (= "preserve" (slurp marker))))
    (check :no-local-cache (not (.exists (java.io.File. (str path ".cache-" token)))))))

(defn- trial! [dir backend]
  (let [cfg (config dir backend)
        token (random-uuid)]
    (reset! checks [])
    (when (= backend :lmdb) (refuse-existing-lmdb! dir))
    (let [base (with-open [owner (cp/create! cfg token [(doc "A")])] (exercise! owner))]
      (with-open [owner (cp/open! cfg token)]
        (check :reopened (= {:canonical base :roots {}} (cp/inventory owner)))
        (check :seed-only (= {"A" 1} (cp/with-snapshot owner base documents)))))
    (prn {:backend backend :checks (count @checks)})))

;; The fixture has an exclusive host and each previous JVM has exited.
;; These files model application records surviving a process halt.
(defn- save! [dir key record]
  (spit (str dir "/" key ".edn") (pr-str record)))

(defn- load-record [dir key]
  (edn/read-string (slurp (str dir "/" key ".edn"))))

(defn- cut [provider world]
  {:search {:identity (store/-identity provider) :version (:search (stores/versions world))}})

(defn- author! [dir backend]
  (let [cfg (config dir backend)
        token (random-uuid)
        authority (random-uuid)
        foreign (str "spindel-" stores/session "-999999")]
    (save! dir "host" {:config cfg :token token :authority authority :session stores/session})
    (with-open [o (cp/create! cfg token [(doc "A")])]
      (let [provider (y/world-store (b/system o authority))
            root (sp/world)
            seed (stores/register! root :search provider)
            other (cp/retain! o foreign seed)
            parent (stores/fork! root)
            _ (add! parent :search "B")
            child (stores/fork! parent)
            _ (add! child :search "C")
            review (done (stores/retain! (stores/changes child)))]
        (assert (= :retained (:status review)))
        (save! dir "review" {:begin (cut provider child) :review-basis (cut provider parent)
                             :foreign foreign :receipt other})
        (close! child)
        (close! parent)
        (cp/collect! o)
        (.halt (Runtime/getRuntime) 17)))))

(defn- resume! [dir handoff?]
  (let [{:keys [config token authority session]} (load-record dir "host")
        {:keys [begin review-basis foreign receipt]} (load-record dir "review")]
    (save! dir (if handoff? "restart" "last") stores/session)
    (with-open [o (cp/open! config token)]
      (let [provider (y/world-store (b/system o authority))
            root (sp/world)
            _ (stores/register! root :search provider)
            prior (if handoff? [session] [session (load-record dir "restart")])
            _ (assert (= (set prior) (set (keys (stores/leftovers provider)))))
            child (stores/fork! root {:begin begin :review-basis review-basis})
            review (done (stores/retain! (stores/changes child)))
            cs (:changes review)]
        (assert (= :retained (:status review)))
        (close! child)
        (when handoff?
          (save! dir "replacement" {:session stores/session :begin begin :review-basis review-basis})
          (.halt (Runtime/getRuntime) 18))
        (assert (= {:session (last prior) :begin begin :review-basis review-basis}
                   (load-record dir "replacement")))
        (doseq [ended prior] (stores/remove-session! provider ended))
        (cp/collect! o)
        (assert (= receipt (get-in (cp/inventory o) [:roots foreign :attempt])))
        (assert (= {"A" 1 "B" 1} (stores/view-change cs :search :before documents)))
        (assert (= {"A" 1 "B" 1 "C" 1} (stores/view-change cs :search :after documents)))
        (let [target (stores/fork! root {:begin review-basis})
              _ (add! target :search "D")
              result (done (stores/prepare! cs target
                                            (fn [{:keys [writer target]}]
                                              (assert (= {"A" 1 "B" 1 "D" 1} (documents target)))
                                              (sc/add-doc writer (doc "C"))
                                              :ok)))]
          (assert (= :retained (:status result)))
          (assert (= :landed (:status (done (stores/land-in-fork! target (:changes result))))))
          (assert (= {"A" 1 "B" 1 "C" 1 "D" 1} (stores/view-in target :search documents)))
          (close! (:holder result))
          (close! target))
        (close! (:holder review))
        (close! root)
        (assert (empty? (stores/leftovers provider)))
        (cp/release! o foreign receipt)
        (cp/collect! o)
        (assert (empty? (:roots (cp/inventory o))))
        (println "Retained review restored twice, prepared and adopted without leaks.")))))

(defn -main [backend phase dir]
  (case backend
    "file" nil
    "lmdb" (require 'konserve-lmdb.store)
    "h2" (require 'konserve-jdbc.core))
  (try
    (case phase
      "author" (do (trial! (str dir "/trial") (keyword backend))
                   (author! dir (keyword backend)))
      "handoff" (resume! dir true)
      "recover" (resume! dir false))
    (finally (shutdown-agents))))
