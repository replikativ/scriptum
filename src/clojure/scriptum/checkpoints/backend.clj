(ns scriptum.checkpoints.backend
  "Store admission and recovery hooks for dedicated checkpoint stores.
  The Lucene workspace is local even when the store is remote."
  (:require [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.protocols :as p]
            [konserve.store :as ks])
  (:import [java.nio.channels FileChannel]
           [java.nio.file Files LinkOption Path StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributes]))

(defn- refuse [reason]
  (throw (ex-info (str "scriptum checkpoint store: " (name reason))
                  {:type (keyword "scriptum.checkpoints" (name reason))})))

(defn- directory-id [path]
  (let [a (Files/readAttributes (.toPath (io/file path)) BasicFileAttributes
                                (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))]
    (when-not (and (.isDirectory a) (.fileKey a)) (refuse :invalid-directory))
    (str (.fileKey a))))

(defn force-directory! [^Path path]
  (with-open [channel (FileChannel/open path (into-array [StandardOpenOption/READ]))]
    (.force channel true)))

(defn- canonical [path]
  (when-not (and (string? path) (.isAbsolute (io/file path))
                 (not (Files/isSymbolicLink (.toPath (io/file path)))))
    (refuse :unsupported-store))
  (.getCanonicalPath (io/file path)))

(defn- staging-cleaner []
  ;; Older client profiles can still load ordinary Scriptum stores.
  (or (requiring-resolve 'konserve.filestore/cleanup-staging!)
      (refuse :unsupported-konserve)))

(defn prepare
  "Compute the local exclusion and cache paths before acquiring the lock."
  [{:keys [backend id path workspace] :as config} enrollment]
  (when-not (and (keyword? backend) (uuid? id) (uuid? enrollment)
                 (not= backend :tiered)
                 (not (contains? config :flags)))
    (refuse :unsupported-store))
  (if (#{:file :lmdb} backend)
    (let [path (canonical path)
          allowed (if (= :lmdb backend) #{:id :backend :path :map-size} #{:id :backend :path})]
      (when-not (every? allowed (keys config)) (refuse :unsupported-store))
      (when (= backend :file) (staging-cleaner))
      {:config (assoc config :path path) :enrollment enrollment
       :lock path :path path :cache (str path ".cache-" enrollment)})
    (let [local (canonical workspace)]
      {:config (dissoc config :workspace) :enrollment enrollment
       :lock local :cache local})))

(defn check-paths! [{:keys [path store-key cache cache-key]}]
  (when-not (and (= cache-key (directory-id cache))
                 (or (nil? path) (= store-key (directory-id path))))
    (refuse :replaced-directory)))

(defn provision!
  "Provision only new stores. The host fences creation on generic backends."
  [{:keys [path cache config enrollment]} create?]
  (when create?
    ;; LMDB owns directory creation. Refuse *any* pre-existing path, even
    ;; an empty directory that store-exists? would classify as absent.
    (when (and path
               (not (if (= :lmdb (:backend config))
                      (Files/notExists (.toPath (io/file path)) (make-array LinkOption 0))
                      (.mkdir (io/file path)))))
      (refuse :store-create-failed))
    (when-not (.mkdir (io/file cache)) (refuse :cache-create-failed))
    (force-directory! (.getParent (.toPath (io/file cache)))))
  ;; Store only stable identity fields. Connection settings stay private.
  (cond-> {:id (:id config) :enrollment enrollment
           :cache cache :cache-key (directory-id cache)}
    path (assoc :path path)
    (and path (not (and create? (= :lmdb (:backend config)))))
    (assoc :store-key (directory-id path))
    (not= :file (:backend config)) (assoc :backend (:backend config))))

(defn bind-store!
  "Record the identity of a newly created LMDB directory under the owner
  lock. On reopen keep the identity sampled before backend access."
  [{:keys [path store-key] :as scope}]
  (let [bound (if (and path (nil? store-key))
                (do (force-directory! (.getParent (.toPath (io/file path))))
                    (assoc scope :store-key (directory-id path)))
                scope)]
    (check-paths! bound)
    bound))

(defn connect! [{:keys [path config]} create?]
  ;; Opening an arbitrary directory through LMDB would create database files
  ;; before the enrollment check. Use its default file layout as a preflight.
  (when (and path (not create?))
    (let [data (.toPath (io/file path "data.mdb"))
          opts (into-array [LinkOption/NOFOLLOW_LINKS])]
      (when-not (if (= :lmdb (:backend config))
                  (Files/isRegularFile data opts)
                  (Files/notExists data opts))
        (refuse :wrong-store))))
  ;; Only the file backend connects to a pre-reserved directory.
  (if (and create? (not= :file (:backend config)))
    (do (when-not (false? (ks/store-exists? config {:sync? true})) (refuse :store-create-failed))
        (ks/create-store config {:sync? true}))
    (ks/connect-store config {:sync? true})))

(defn validate! [store scope create?]
  (when-not (and (associative? store) (= (:id scope) (p/store-id store)))
    (refuse :unsupported-store))
  ;; A backend existence probe may see only a marker. Never enroll an
  ;; unmarked namespace whose other keys would later be swept.
  (when (and create? (not= :file (get scope :backend :file)))
    (let [entries (k/keys store {:sync? true})]
      (when-not (and (coll? entries) (empty? entries))
        (refuse :store-create-failed))))
  (when (and (= :file (get scope :backend :file))
             (not (and (true? (get-in store [:config :sync-blob?]))
                       (false? (get-in store [:config :in-place?])))))
    (refuse :unsupported-store)))

(defn reclaim-staging!
  "Called under exclusive ownership after validating the live inventory."
  [{:keys [store scope]}]
  (check-paths! scope)
  (when (= :file (get scope :backend :file))
    ;; A lost reply may follow an atomic rename with the directory unforced.
    (force-directory! (.toPath (io/file (:path scope))))
    ((staging-cleaner) store {:exclusive? true :directory-id (:store-key scope)})))
