(ns scriptum.checkpoints
  "Exclusive local ownership of Scriptum snapshots. Use a fresh dedicated
  file store. The host persists its enrollment UUID before creation and
  retains it independently of the store path. All access goes through the
  open owner. Close it before reopening in another process."
  (:require [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.store :as ks]
            [konserve.utils :as ku]
            [scriptum.core :as sc]
            [scriptum.konserve :as sk])
  (:import [java.io Closeable]
           [java.nio.channels FileChannel]
           [java.nio.file Files LinkOption Path StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributes]))

(defn- refuse [reason]
  (throw (ex-info (str "scriptum checkpoint owner: " (name reason)) {:type reason})))

(defn- directory-id [path]
  (let [a (Files/readAttributes (.toPath (io/file path)) BasicFileAttributes
                                (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))]
    (when-not (and (.isDirectory a) (.fileKey a)) (refuse ::invalid-directory))
    (str (.fileKey a))))

(defn- force-directory! [^Path path]
  (with-open [channel (FileChannel/open path (into-array [StandardOpenOption/READ]))]
    (.force channel true)))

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

(defrecord ^:private Owner [store scope ^FileChannel channel busy]
  Closeable
  (close [_]
    (locking busy
      (when @busy (refuse ::reentrant-access))
      (when (.isOpen channel)
        (.close channel)
        (swap! claims disj (:path scope))))))

(defn- valid-name? [root]
  (and (string? root) (re-matches #"[A-Za-z0-9][A-Za-z0-9_-]{0,119}" root)))

(defn- check-paths! [scope]
  (let [{:keys [path cache store-key cache-key]} scope]
    (when-not (and (= store-key (directory-id path)) (= cache-key (directory-id cache)))
      (refuse ::replaced-directory))))

(defn- read-stamp! [{:keys [store scope]}]
  (check-paths! scope)
  (let [{:keys [version owner] :as state}
        (k/get store sk/format-key nil {:sync? true})]
    (when-not (and (= sk/owned-format-version version) (= owner scope))
      (refuse ::wrong-store))
    state))

(defn- inventory! [owner]
  (let [{:keys [canonical roots initializing] :as state} (read-stamp! owner)]
    (when initializing (refuse ::partial-creation))
    (when-not (and (uuid? canonical) (map? roots)
                   (every? (fn [[root {:keys [attempt status snapshot]}]]
                             (and (valid-name? root) (uuid? attempt) (uuid? snapshot)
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

(defn- exclusive [{:keys [^FileChannel channel busy] :as owner} f]
  (locking busy
    (when-not (.isOpen channel) (refuse ::closed))
    (when @busy (refuse ::reentrant-access))
    (reset! busy true)
    (try
      (f (inventory! owner))
      (finally (reset! busy false)))))

(defn- tips [{:keys [canonical roots]}]
  (into #{canonical} (map :snapshot) (vals roots)))

(defn- clean! [{:keys [scope]} attempt]
  (check-paths! scope)
  (let [cache (:cache scope)
        path (.toPath (io/file cache (str attempt)))]
    (when-not (and (sk/cleanup-detached-workspace! cache (str attempt))
                   (Files/notExists path (into-array [LinkOption/NOFOLLOW_LINKS])))
      (refuse ::cleanup-pending))
    ;; Order removal of the workspace before forgetting its name.
    (force-directory! (.toPath (io/file cache)))))

(defn- staging-cleaner []
  ;; Older client profiles can still load the ordinary Scriptum namespaces.
  ;; Refuse the dedicated layout before allocating any files under them.
  (or (requiring-resolve 'konserve.filestore/cleanup-staging!)
      (refuse ::unsupported-konserve)))

(defn- reclaim-staging! [{:keys [store scope]}]
  (check-paths! scope)
  ;; A previous transition may have lost its reply after the atomic rename
  ;; but before forcing the directory. Complete that barrier before cleanup.
  (force-directory! (.toPath (io/file (:path scope))))
  ((staging-cleaner) store {:exclusive? true :directory-id (:store-key scope)}))

(defn- recover! [{:keys [store] :as owner} state]
  ;; There is no live writer once a new process has exclusive ownership.
  ;; An interrupted reservation carries only its base. A held generation
  ;; survives even if its caller never received the reply.
  (sk/snapshot-lineage store (tips state))
  (reclaim-staging! owner)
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
    (reclaim-staging! owner)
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

(defn- connect! [{:keys [backend path id] :as config} enrollment mode documents]
  (when-not (and (= :file backend) (string? path) (.isAbsolute (io/file path)) (uuid? id)
                 (uuid? enrollment) (= #{:backend :path :id} (set (keys config)))
                 (not (Files/isSymbolicLink (.toPath (io/file path)))))
    (refuse ::unsupported-store))
  (staging-cleaner)
  (let [path (.getCanonicalPath (io/file path))
        config (assoc config :path path)
        cache (str path ".cache-" enrollment)
        channel (acquire! path)]
    (try
      (when (= mode :create)
        ;; Konserve's create-store checks for existence and then connects.
        ;; Reserve both new directories with atomic fail-if-present instead.
        (when-not (.mkdir (io/file path)) (refuse ::store-create-failed))
        (when-not (.mkdir (io/file cache)) (refuse ::cache-create-failed))
        (force-directory! (.getParent (.toPath (io/file path)))))
      (let [scope {:id id :enrollment enrollment :path path :cache cache
                   :store-key (directory-id path) :cache-key (directory-id cache)}
            store (ks/connect-store config {:sync? true})
            owner (->Owner store scope channel (atom false))]
        (when-not (and (true? (get-in store [:config :sync-blob?]))
                       (false? (get-in store [:config :in-place?])))
          (refuse ::unsupported-store))
        (when (= mode :create)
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
        (.close channel)
        (swap! claims disj path)
        (throw e)))))

(defn create!
  "Create a dedicated local file store with immutable canonical documents.
  Supply {:backend :file :path ... :id UUID} and a fresh enrollment UUID.
  Both directories must be new. This never converts an existing index."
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
  (exclusive owner #(select-keys % [:canonical :roots])))

(defn- require-tip! [state address]
  (when-not (contains? (tips state) address) (refuse ::unheld-snapshot)))

(defn- reserve! [owner state root address status]
  (when-not (valid-name? root) (refuse ::invalid-name))
  (when (contains? (:roots state) root) (refuse ::root-exists))
  (require-tip! state address)
  (let [entry {:attempt (random-uuid) :status status :snapshot address}
        reserved (assoc-in state [:roots root] entry)]
    (persist! owner state reserved)
    reserved))

(defn retain!
  "Hold a protected tip under a fresh name. Return the attempt UUID for release."
  [owner root address]
  (exclusive owner #(get-in (reserve! owner % root address :held) [:roots root :attempt])))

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

(defn with-snapshot
  "Call f once on a scoped reader. Return plain data and do not retain the reader."
  [{:keys [store scope] :as owner} address f]
  (exclusive owner
             (fn [state]
               (require-tip! state address)
               (with-open [reader (sc/open-store-snapshot (assoc store ::sk/owner scope)
                                                          (:cache scope) address)]
                 (f reader)))))

(defn write-at!
  "Run f once on a private generation at a protected base. The callback
  performs synchronous document edits and returns plain data. It must not
  manage the writer lifecycle, escape the handle or reenter the owner.
  Inspect inventory after a failed call. Release only a proven attempt."
  [{:keys [store scope] :as owner} root base f]
  (exclusive owner
             (fn [state]
               (let [reserved (reserve! owner state root base :writing)
                     attempt (get-in reserved [:roots root :attempt])
                     writer (sc/begin-generation (assoc store ::sk/owner scope) (:cache scope)
                                                 base {:workspace-id (str attempt)})]
                 (try
                   (let [result (f writer)
                         address (sc/seal-generation! writer)
                         held {:attempt attempt :status :held :snapshot address}]
                     (clean! owner attempt)
                     (persist! owner reserved (assoc-in reserved [:roots root] held))
                     (sc/release-generation! writer)
                     (assoc held :result result))
                   (finally (sc/abort-generation! writer)))))))

(defn collect!
  "Collect only after validating every live history under exclusive ownership."
  [{:keys [store scope] :as owner}]
  (exclusive owner
             (fn [state]
               (when (some #(= :writing (:status %)) (vals (:roots state)))
                 (refuse ::recovery-required))
               (let [roots (sk/snapshot-lineage store (tips state))
                     managed (assoc store ::sk/owner scope ::sk/collection state)]
                 {:staging (reclaim-staging! owner)
                  :store (sk/gc! managed (:id scope) (ku/now) roots)
                  :cache (sk/gc-cache! managed (:cache scope) roots)}))))
