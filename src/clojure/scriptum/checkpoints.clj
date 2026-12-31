(ns scriptum.checkpoints
  "Exclusive ownership of Scriptum snapshots over a dedicated Konserve
  store and local Lucene workspace. Persist enrollment outside the store
  before creation. Use only the owner and close it before reopening in
  another process."
  (:require [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.store :as ks]
            [konserve.utils :as ku]
            [scriptum.checkpoints.backend :as backend]
            [scriptum.core :as sc]
            [scriptum.konserve :as sk])
  (:import [java.io Closeable]
           [java.nio.channels FileChannel]
           [java.nio.file Files LinkOption StandardOpenOption]))

(defn- refuse [reason]
  (throw (ex-info (str "scriptum checkpoint owner: " (name reason)) {:type reason})))

;; Some OS locks are per process and can be dropped by closing another
;; channel for the same file. Refuse a second JVM-local open before opening it.
(defonce ^:private claims (atom #{}))

(defn- acquire! [path]
  (let [[old _] (swap-vals! claims conj path)]
    (when (contains? old path) (refuse ::already-open)))
  (try
    (let [ch (FileChannel/open (.toPath (io/file (str path ".owner.lock")))
                               (into-array [StandardOpenOption/CREATE StandardOpenOption/WRITE]))]
      (try
        (when-not (.tryLock ch) (refuse ::already-open))
        ch
        (catch Throwable e (.close ch) (throw e))))
    (catch Throwable e (swap! claims disj path) (throw e))))

(defrecord ^:private Owner [store scope ^FileChannel channel busy dispose! review]
  Closeable
  (close [_]
    (locking busy
      (when @busy (refuse ::reentrant-access))
      (reset! review nil)
      (when (.isOpen channel) (dispose!)))))

(defn- valid-name? [root]
  (and (string? root) (re-matches #"[A-Za-z0-9][A-Za-z0-9_-]{0,119}" root)))

(defn- read-stamp! [{:keys [store scope]}]
  (backend/check-paths! scope)
  (let [{:keys [version owner] :as state}
        (k/get store sk/format-key nil {:sync? true})]
    (when-not (and (= sk/owned-format-version version) (= owner scope))
      (refuse ::wrong-store))
    state))

(defn- valid-claim? [{:keys [claim status snapshot] :as entry}]
  ;; Entries from 0.1.37 and direct callers carry no adapter authority.
  (or (not (contains? entry :claim))
      (and (uuid? (:authority claim))
           (uuid? (:base claim))
           (case (:operation claim)
             :retain (and (= :held status) (= snapshot (:base claim)))
             :write (or (= :held status) (= snapshot (:base claim)))
             false))))

(defn- inventory! [owner]
  (let [{:keys [canonical roots initializing] :as state} (read-stamp! owner)]
    (when initializing (refuse ::partial-creation))
    (when-not (and (uuid? canonical) (map? roots)
                   (every? (fn [[root {:keys [attempt status snapshot] :as entry}]]
                             (and (valid-name? root) (valid-claim? entry)
                                  (uuid? attempt) (uuid? snapshot)
                                  (#{:writing :held} status)))
                           roots)
                   (= (count roots) (count (set (map :attempt (vals roots))))))
      (refuse ::invalid-inventory))
    state))

(defn- persist! [{:keys [store] :as owner} before after]
  ;; A failed or lost acknowledgment leaves either the old or the new
  ;; record. Reload on every operation. Never roll back a possibly held tip.
  (when-not (= before (read-stamp! owner)) (refuse ::changed-inventory))
  (k/assoc store sk/format-key after {:sync? true}))

(defn- exclusive
  ([owner f] (exclusive owner :admin f))
  ([{:keys [^FileChannel channel busy review] :as owner} operation f]
   (locking busy
     (when-not (.isOpen channel) (refuse ::closed))
     ;; Same-thread preparation can hold immutable before/after/target
     ;; readers while writing a fresh generation. Never reenter a writer.
     (let [outer @busy]
       (when (and outer (not (and (= outer :read) (#{:read :write} operation))))
         (refuse ::reentrant-access))
       (when-not (= :read operation) (reset! review nil))
       (reset! busy operation)
       (try
         (f (inventory! owner))
         (catch Throwable t (reset! review nil) (throw t))
         (finally (reset! busy outer)))))))

(defn- tips [{:keys [canonical roots]}]
  (into #{canonical} (map :snapshot) (vals roots)))

(defn- clean! [{:keys [scope]} attempt]
  (backend/check-paths! scope)
  (let [cache (:cache scope)
        path (.toPath (io/file cache (str attempt)))]
    (when-not (and (sk/cleanup-detached-workspace! cache (str attempt))
                   (Files/notExists path (into-array [LinkOption/NOFOLLOW_LINKS])))
      (refuse ::cleanup-pending))
    ;; Order removal of the workspace before forgetting its name.
    (backend/force-directory! (.toPath (io/file cache)))))

(defn- recover! [{:keys [store] :as owner} state]
  ;; There is no live writer once a new process has exclusive ownership.
  ;; An interrupted reservation carries only its base. A held generation
  ;; survives even if its caller never received the reply.
  (sk/snapshot-lineage store (tips state))
  (backend/reclaim-staging! owner)
  (doseq [[_ {:keys [attempt status]}] (:roots state) :when (= :writing status)]
    (clean! owner attempt))
  (let [held (into {} (filter #(= :held (:status (val %)))) (:roots state))]
    (when-not (= held (:roots state))
      (persist! owner state (assoc state :roots held)))))

(defn- initialize! [{:keys [scope store] :as owner} documents]
  ;; The seed uses a durable attempt ID too. A failed creation can be
  ;; restarted explicitly, without interpreting an unknown store as new.
  (let [{:keys [initializing] :as before} (read-stamp! owner)]
    (when-not (and (uuid? initializing) (empty? (:roots before)) (nil? (:canonical before)))
      (refuse ::not-initializing))
    (backend/reclaim-staging! owner)
    (clean! owner initializing)
    (let [writer (sc/begin-generation (assoc store ::sk/owner scope) (:cache scope)
                                      nil {:workspace-id (str initializing)})]
      (try
        (doseq [document documents] (sc/add-doc writer document))
        (let [address (sc/seal-generation! writer)]
          (clean! owner initializing)
          (persist! owner before (-> before (dissoc :initializing) (assoc :canonical address)))
          (sc/release-generation! writer))
        (finally (sc/abort-generation! writer))))))

(defn- connect! [config enrollment mode documents]
  (let [{:keys [config lock] :as plan} (backend/prepare config enrollment)
        channel (acquire! lock)
        connected (volatile! nil)
        dispose! (fn []
                   (try
                     (when-let [store @connected]
                       (ks/release-store config store {:sync? true}))
                     (finally
                       (.close channel)
                       (swap! claims disj lock))))]
    (try
      (let [create? (= mode :create)
            provisioned (backend/provision! plan create?)
            store (vreset! connected (backend/connect! plan create?))
            scope (backend/bind-store! provisioned)
            owner (->Owner store scope channel (atom nil) dispose! (atom nil))]
        (backend/validate! store scope create?)
        (when create?
          ;; Probe for absence so the first staged write cannot leave a
          ;; zero-length final file if the process dies before the rename.
          (k/update store sk/format-key
                    (fn [old]
                      (when (some? old) (refuse ::wrong-store))
                      {:version sk/owned-format-version :owner scope
                       :roots {} :initializing (random-uuid)})
                    {:sync? true}))
        (when (#{:create :resume} mode) (initialize! owner documents))
        (exclusive owner #(recover! owner %))
        owner)
      (catch Throwable e
        (try (dispose!) (catch Throwable cleanup (.addSuppressed e cleanup)))
        (throw e)))))

(defn create!
  "Create a dedicated Konserve store with immutable canonical documents.
  File and LMDB configs use an absolute :path. Other backends require a
  fresh, persistent absolute :workspace for local Lucene files. The host
  must fence creation, all access and recovery across machines and prevent
  delayed writes from older operations. See README for backend requirements.
  Persist the store id and a fresh enrollment UUID before calling. This
  never converts an existing index."
  [config enrollment documents]
  (connect! config enrollment :create documents))

(defn resume-creation!
  "Retry only a recorded, unfinished creation with the original seed data.
  If a failure preceded its first stamp there is no proof of ownership.
  Quarantine those paths and use a fresh location."
  [config enrollment documents]
  (connect! config enrollment :resume documents))

(defn open!
  "Reopen and reconcile a dedicated store. Requires the original enrollment."
  [config enrollment]
  (connect! config enrollment :open nil))

(defn inventory
  "Return the canonical address and persistent root inventory. Recovering
  a lost reply requires an independent journal of never-reused names.
  Inventory alone grants no cleanup rights."
  [owner]
  (exclusive owner :read #(select-keys % [:canonical :roots])))

(defn- require-retained! [{:keys [store]} state address]
  ;; A retained change may have only its :after tip directly held.
  ;; Check the lineage only when :before is an indirect ancestor.
  (let [held (tips state)]
    (when-not (or (contains? held address)
                  (and (uuid? address)
                       (contains? (sk/snapshot-lineage store held) address)))
      (throw (ex-info "Snapshot is outside the protected history"
                      {:type ::unheld-snapshot :address address})))))

(defn includes?
  "Does the retained head descend from address, including equality?
  Check only the head's history for inclusion. An unretained operand
  or missing history is an error, never evidence of divergence."
  [{:keys [store] :as owner} head address]
  (exclusive owner :read
             (fn [state]
               (require-retained! owner state head)
               (let [history (sk/snapshot-lineage store #{head})]
                 (if (contains? history address)
                   true
                   (do (require-retained! owner state address)
                       (sk/snapshot-lineage store #{address})
                       false))))))

(defn- reserve! [owner state root address status authority]
  (when-not (or (nil? authority) (uuid? authority)) (refuse ::invalid-authority))
  (when-not (valid-name? root) (refuse ::invalid-name))
  (when (contains? (:roots state) root) (refuse ::root-exists))
  (require-retained! owner state address)
  (let [entry (cond-> {:attempt (random-uuid) :status status :snapshot address}
                authority (assoc :claim {:authority authority :base address
                                         :operation (if (= :writing status) :write :retain)}))
        reserved (assoc-in state [:roots root] entry)]
    (persist! owner state reserved)
    reserved))

(defn retain!
  "Hold a protected snapshot or ancestor under a fresh name. Return its release UUID."
  ([owner root address] (retain! owner root address nil))
  ([owner root address authority]
   (exclusive owner #(get-in (reserve! owner % root address :held authority) [:roots root :attempt]))))

(defn release!
  "Release a matching attempt. A stale release cannot drop a reused name."
  [owner root attempt]
  (exclusive owner
             (fn [state]
               (when-let [entry (get-in state [:roots root])]
                 (when-not (= attempt (:attempt entry)) (refuse ::wrong-attempt))
                 (when (= :writing (:status entry)) (clean! owner attempt))
                 (persist! owner state (update state :roots dissoc root)))
               nil)))

(defn release-owned!
  "Release a batch of never-reused names issued under a host authority.
  The caller must prove that use has ended. Reject mixed ownership before
  any cleanup. Absence is harmless after a lost release reply."
  [owner authority names]
  (when-not (uuid? authority) (refuse ::invalid-authority))
  (exclusive owner
             (fn [{:keys [roots] :as state}]
               (let [entries (select-keys roots names)]
                 (when-not (every? #(= authority (get-in % [:claim :authority])) (vals entries))
                   (refuse ::foreign-root))
                 (when (seq entries)
                   (doseq [{:keys [attempt status]} (vals entries) :when (= :writing status)]
                     (clean! owner attempt))
                   (persist! owner state (update state :roots #(reduce dissoc % (keys entries)))))
                 nil))))

(defn- check-read! [{:keys [store review] :as owner} state address]
  ;; Cache membership only. The owner monitor serializes these reads
  ;; with any change of protection. Never remember a reader or payload.
  (let [held (tips state)
        key [held address]]
    (when-not (contains? held address)
      (if (= key @review)
        (sk/snapshot-lineage store #{address} #{address})
        (do (require-retained! owner state address)
            (reset! review key))))))

(defn with-snapshot
  "Read a protected snapshot or ancestor. Readers may nest on the same
  thread and prepare a fresh generation via write-at!. Return plain data
  and do not retain the reader."
  [{:keys [store scope] :as owner} address f]
  (exclusive owner :read
             (fn [state]
               (check-read! owner state address)
               (with-open [reader (sc/open-store-snapshot (assoc store ::sk/owner scope)
                                                          (:cache scope) address)]
                 (f reader)))))

(defn write-at!
  "Run f once on a private generation at a protected base. The callback
  performs synchronous document edits and returns plain data. It must not
  manage the writer lifecycle, escape the handle or reenter the owner.
  Inspect inventory after a failed call. Release only a proven attempt."
  ([owner root base f] (write-at! owner root base nil f))
  ([{:keys [store scope] :as owner} root base authority f]
   (exclusive owner :write
              (fn [state]
                (let [reserved (reserve! owner state root base :writing authority)
                      attempt (get-in reserved [:roots root :attempt])
                      writer (sc/begin-generation (assoc store ::sk/owner scope) (:cache scope)
                                                  base {:workspace-id (str attempt)})]
                  (try
                    (let [result (f writer)
                          address (sc/seal-generation! writer)
                          held (assoc (get-in reserved [:roots root]) :status :held :snapshot address)]
                      (clean! owner attempt)
                      (persist! owner reserved (assoc-in reserved [:roots root] held))
                      (sc/release-generation! writer)
                      (assoc held :result result))
                    (finally (sc/abort-generation! writer))))))))

(defn collect!
  "Collect only after validating every live history under exclusive ownership."
  [{:keys [store scope] :as owner}]
  (exclusive owner
             (fn [state]
               (when (some #(= :writing (:status %)) (vals (:roots state)))
                 (refuse ::recovery-required))
               (let [roots (sk/snapshot-lineage store (tips state))
                     managed (assoc store ::sk/owner scope ::sk/collection state)]
                 {:staging (backend/reclaim-staging! owner)
                  :store (sk/gc! managed (:id scope) (ku/now) roots)
                  :cache (sk/gc-cache! managed (:cache scope) roots)}))))
