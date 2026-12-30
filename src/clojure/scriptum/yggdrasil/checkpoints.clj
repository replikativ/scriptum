(ns scriptum.yggdrasil.checkpoints
  "Synchronous Yggdrasil checkpoints for an exclusive Scriptum owner.
  Requires Yggdrasil 0.5.74. Keep the owner open through final cleanup."
  (:require [scriptum.checkpoints :as cp]
            [scriptum.konserve :as sk]
            [yggdrasil.protocols :as p]))

(defn- exact [id f]
  (try
    (f)
    (catch clojure.lang.ExceptionInfo e
      (case (:type (ex-data e))
        ::cp/unheld-snapshot (throw (p/gone (get (ex-data e) :address id) e))
        ::cp/root-exists (throw (ex-info "Private name is occupied" {:type ::p/root-exists} e))
        ::cp/foreign-root (throw (p/incomplete :foreign-root "Cannot release another owner's root" {}))
        (throw e)))))

(defn- with-reader [owner id f]
  ;; Only translate failures while opening the requested snapshot.
  ;; A nested read or user callback owns its own exception semantics.
  (let [opened (volatile! false)]
    (try
      (cp/with-snapshot owner id (fn [reader] (vreset! opened true) (f reader)))
      (catch clojure.lang.ExceptionInfo e
        (if (and (not @opened) (= ::cp/unheld-snapshot (:type (ex-data e))))
          (throw (p/gone id e))
          (throw e))))))

(defn- sync-only! [opts]
  (when-not (or (nil? opts) (= {} opts) (= {:sync? true} opts))
    (throw (p/unsupported :options "Only synchronous Scriptum reads are available" {}))))

(defn- invoke-writer [f writer]
  ;; Even an exception with the exact reservation error type is a failed
  ;; callback, never a collision. The caller still owes cleanup.
  (try
    (f writer)
    (catch Exception e
      (throw (ex-info "Scriptum edit failed" {:type ::failed-callback} e)))))

(defrecord ^:private PrivateIndex [owner authority identity]
  p/SystemIdentity
  (system-id [_] (str (get-in owner [:scope :enrollment])))
  (system-type [_] :scriptum)
  (capabilities [_] {:snapshotable true :checkpoints true :retainable true
                     :isolated-writes true :conditional-publication false})

  p/Snapshotable
  (snapshot-id [_] (:canonical (cp/inventory owner)))
  (parent-ids [_] #{})
  (as-of [s id] (p/as-of s id nil))
  (as-of [_ id opts]
    (sync-only! opts)
    (exact id #(cp/with-snapshot owner id (constantly {:identity identity :version id}))))
  (snapshot-meta [s id] (p/snapshot-meta s id nil))
  (snapshot-meta [_ id opts]
    (sync-only! opts)
    (exact id #(cp/with-snapshot owner id
                 (fn [_] {:id id :parents (sk/snapshot-parents (:store owner) id)}))))

  p/Checkpointable
  (-checkpoint-config [_ opts]
    (sync-only! opts)
    (cp/inventory owner)
    {:identity identity})
  (checkpoint-key [s] (:identity (p/checkpoint-config s)))
  (checkpoint-id [s] (p/checkpoint-config s) (p/snapshot-id s))
  (with-checkpoint [s id f]
    (p/checkpoint-config s)
    (with-reader owner id f))

  p/Retainable
  (retain! [s root id]
    (p/checkpoint-config s)
    (p/check-root! root)
    (exact id #(cp/retain! owner root id authority))
    nil)
  (release! [s roots]
    (p/checkpoint-config s)
    (let [names (mapv p/check-root! roots)]
      (exact nil #(cp/release-owned! owner authority names))))
  (root-names [s]
    (p/checkpoint-config s)
    (into #{} (keep (fn [[name entry]]
                      (when (= authority (get-in entry [:claim :authority])) name)))
          (:roots (cp/inventory owner))))

  p/IsolatedWrites
  (write-at! [s root base f]
    (p/checkpoint-config s)
    (p/check-root! root)
    (let [{:keys [snapshot result]}
          (exact base #(cp/write-at! owner root base authority (partial invoke-writer f)))]
      [snapshot result]))

  ;; Spindel uses lineage to validate a private review basis during
  ;; restoration. No operation can change this system's canonical head.
  p/ConditionalPublication
  (includes-checkpoint? [s head id]
    (p/checkpoint-config s)
    (exact id #(cp/includes? owner head id)))
  (publish! [_ _ _]
    (throw (p/unsupported :publication "The Scriptum seed is immutable" {}))))

(defn system
  "Bind an open dedicated owner to a host's durable authority UUID.
  Persist the UUID independently before dispatch. A name must never be
  reused within the authority, even across restarts. A host must settle
  each expired session before releasing its private roots."
  [owner authority]
  (when-not (uuid? authority)
    (throw (p/unsupported :authority "A durable host UUID is required" {})))
  (let [{:keys [id enrollment]} (:scope owner)
        seed (:canonical (cp/inventory owner))]
    (->PrivateIndex owner authority [::seed id enrollment seed])))

(defn with-view
  "Read a descriptor returned by as-of. It carries no lease or authority.
  The callback must return plain data and leave the reader with the owner."
  [system {:keys [identity version]} f]
  (when-not (and (= (:identity system) identity) (uuid? version))
    (throw (p/unsupported :scope "Snapshot belongs to another Scriptum index" {})))
  (with-reader (:owner system) version f))
