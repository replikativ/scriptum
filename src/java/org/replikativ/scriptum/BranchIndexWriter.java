package org.replikativ.scriptum;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;

/**
 * A branch-aware IndexWriter that wraps Lucene's IndexWriter with COW branching semantics.
 *
 * <p>Directory layout:
 *
 * <pre>
 *   basePath/                    -- shared segment files (the "trunk")
 *     _0.cfs, _1.cfs, ...      -- segment files written by main before fork
 *     segments_N               -- main's commit points (all retained until gc)
 *   basePath/branches/exp/      -- experiment branch overlay
 *     _10000.cfs, ...           -- segments written only on experiment
 *     segments_N               -- experiment's commit points
 * </pre>
 *
 * <p>Segment files are never automatically deleted. Cleanup happens only via explicit {@link
 * #gc(Instant)} calls, which check all branch references before removing any files.
 *
 * <p>Each commit stores a timestamp in user-data, enabling snapshot retention with date-based
 * cutoffs.
 *
 * <p>Usage:
 *
 * <pre>
 *   BranchIndexWriter main = BranchIndexWriter.create(basePath, "main");
 *   main.addDocument(doc);
 *   main.commit();  // stores timestamp in commit user-data
 *
 *   BranchIndexWriter experiment = main.fork("experiment");
 *   experiment.addDocument(doc2);
 *   experiment.commit();
 *
 *   // Later: clean up old snapshots
 *   main.gc(Instant.now().minus(Duration.ofDays(7)));
 * </pre>
 */
public class BranchIndexWriter implements Closeable {

  /** Check if a Lucene index exists at the given path. */
  private static boolean indexExistsAt(Path path) {
    try (Directory dir = MMapDirectory.open(path)) {
      return DirectoryReader.indexExists(dir);
    } catch (IOException e) {
      return false;
    }
  }

  private static final ObjectMapper JSON = new ObjectMapper();

  /** The branch that "self-overlays" the base path in the directory-backed model. */
  private static final String MAIN_BRANCH_NAME = "main";

  /**
   * What a branch may be called. A whitelist, because the name becomes a directory under {@code
   * branches/} and several operations delete from that path.
   *
   * <p>The store-backed model has validated this since a review found that an empty name made a
   * branch view the cache root and {@code ".."} escaped it entirely; the path-backed model had
   * nothing. Here {@code ""} and {@code "."} put a branch's segments directly in {@code branches/},
   * where {@code discoverBranches} cannot see them — so they were invisible to the fork guard and
   * unprotected from a collection on main.
   */
  private static final java.util.regex.Pattern BRANCH_NAME =
      java.util.regex.Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");

  /**
   * Reject only names that would escape or collide with the branch layout.
   *
   * <p>The bar for a name that ALREADY EXISTS: it has to resolve to a directory under {@code
   * branches/} and nowhere else. Everything short of that is a naming preference, and released
   * versions of scriptum accepted it.
   */
  private static void checkBranchPathSafe(String branchName) throws IOException {
    if (branchName == null
        || branchName.isEmpty()
        || ".".equals(branchName)
        || "..".equals(branchName)
        || branchName.indexOf('/') >= 0
        || branchName.indexOf('\\') >= 0
        || branchName.indexOf('\u0000') >= 0) {
      throw new IOException(
          "scriptum: " + branchName + " is not a usable branch name; it would not resolve to a"
              + " directory under branches/");
    }
  }

  /** The stricter bar for a name being INVENTED, by {@code create} or {@code fork}. */
  private static void checkBranchName(String branchName) throws IOException {
    checkBranchPathSafe(branchName);
    if (!BRANCH_NAME.matcher(branchName).matches()) {
      throw new IOException(
          "scriptum: "
              + branchName
              + " is not a usable branch name; it must match "
              + BRANCH_NAME.pattern());
    }
  }

  /**
   * One lock per index root, so forks of one index serialize.
   *
   * <p>{@code fork} refuses an existing target, but the check and the write of the cloned commit
   * point are not atomic together and the target's own write lock is only taken afterwards, when
   * the IndexWriter is constructed. Two concurrent forks to one new name therefore both passed and
   * the loser wrote its clone into a directory the winner owned, leaving it unreadable. Serializing
   * is the same answer the store-backed model uses.
   */
  private static final java.util.concurrent.ConcurrentMap<String, Object> FORK_LOCKS =
      new java.util.concurrent.ConcurrentHashMap<>();

  private static Object forkLock(Path basePath) {
    return FORK_LOCKS.computeIfAbsent(basePath.toAbsolutePath().normalize().toString(), k -> new Object());
  }

  private static final String COMMIT_TIMESTAMP_KEY = "scriptum.timestamp";
  private static final String COMMIT_MESSAGE_KEY = "scriptum.message";
  private static final String COMMIT_BRANCH_KEY = "scriptum.branch";
  private static final String COMMIT_UUID_KEY = "scriptum.uuid";
  private static final String COMMIT_PARENT_IDS_KEY = "scriptum.parent-ids";
  private static final String COMMIT_CRYPTO_HASH_KEY = "scriptum.crypto-hash";
  private static final String HASH_METADATA_DIR = "scriptum-hashes";

  private final IndexWriter writer;
  private final Directory directory;
  private final BranchDeletionPolicy deletionPolicy;
  private final BranchAwareMergePolicy mergePolicy;
  private final String branchName;
  private final Path basePath;
  private final Analyzer analyzer;
  private final boolean isMainBranch;
  private final boolean cryptoHash;

  // Optional message for the next commit
  private volatile String pendingCommitMessage;

  // UUID of the last commit (for parent-id chain)
  private volatile String lastCommitId;
  private volatile String lastContentHash; // Merkle root hash (when crypto-hash enabled)

  // Extra parent UUIDs for merge commits (set before commit, cleared after)
  private volatile String pendingExtraParentIds;

  // Cache of segment name -> file hashes (for crypto-hash mode)
  private final Map<String, Map<String, UUID>> segmentHashCache;

  private BranchIndexWriter(
      IndexWriter writer,
      Directory directory,
      BranchDeletionPolicy deletionPolicy,
      BranchAwareMergePolicy mergePolicy,
      String branchName,
      Path basePath,
      Analyzer analyzer,
      boolean isMainBranch,
      boolean cryptoHash) {
    this.writer = writer;
    this.directory = directory;
    this.deletionPolicy = deletionPolicy;
    this.mergePolicy = mergePolicy;
    this.branchName = branchName;
    this.basePath = basePath;
    this.analyzer = analyzer;
    this.isMainBranch = isMainBranch;
    this.cryptoHash = cryptoHash;
    this.segmentHashCache = cryptoHash ? new java.util.concurrent.ConcurrentHashMap<>() : null;
  }

  /** Initialize lastCommitId from the latest existing commit's UUID. */
  /**
   * The generation of the newest commit point, after a commit has landed.
   *
   * <p>NOT {@code IndexWriter.commit()}'s return value, which is a SEQUENCE NUMBER — Lucene's
   * ordering token for concurrent operations — and bears no relation to the {@code segments_N}
   * generation. It was returned as {@code :generation} anyway, stored under that name by the
   * metadata index and handed back by {@code find-generation}, so {@code open-reader-at} on it
   * always failed: four commits reported 3, 6, 9, 12 where the generations were 1, 2, 3, 4.
   * {@code gc!} then rebuilt the same entries from {@code listSnapshots} with real generations,
   * so one key answered differently before and after a collection.
   *
   * <p>Falls back to the sequence number only when there is no commit point to read, which cannot
   * happen after a successful commit.
   */
  private long lastCommitGeneration(long fallback) {
    IndexCommit last = deletionPolicy.getLastCommit();
    return last != null ? last.getGeneration() : fallback;
  }

  /**
   * Restore the merkle root of the branch head, alongside its commit id.
   *
   * <p>Only {@code lastCommitId} was restored, so after reopening a crypto-hash index {@code
   * getLastContentHash} answered null — and `scriptum.audit`'s `-merkle-root` with it — until the
   * process happened to commit again.
   */
  private void initLastContentHash() {
    if (!cryptoHash || lastCommitId == null || basePath == null) {
      return;
    }
    try {
      Map<String, Object> metadata = loadSegmentHashMetadata(lastCommitId);
      if (metadata != null) {
        lastContentHash = (String) metadata.get("content-hash");
      }
    } catch (IOException e) {
      // leave null; the next commit recomputes it
    }
  }

  private void initLastCommitId() {
    IndexCommit last = deletionPolicy.getLastCommit();
    if (last != null) {
      try {
        Map<String, String> userData = last.getUserData();
        lastCommitId = userData.get(COMMIT_UUID_KEY);
      } catch (IOException e) {
        // If we can't read user-data, leave null (first commit will have no parent)
      }
    }
  }

  /**
   * Create a new BranchIndexWriter at the given path.
   *
   * @param basePath the root path for the index
   * @param branchName the name of the branch (typically "main")
   * @return a new BranchIndexWriter
   */
  public static BranchIndexWriter create(Path basePath, String branchName) throws IOException {
    return create(basePath, branchName, new StandardAnalyzer(), false);
  }

  /**
   * Create a new BranchIndexWriter at the given path with a custom analyzer.
   *
   * <p>On creation, discovers existing branches under basePath/branches/ and configures the merge
   * policy to protect shared segments.
   *
   * @param basePath the root path for the index
   * @param branchName the name of the branch
   * @param analyzer the analyzer to use for text processing
   * @return a new BranchIndexWriter
   */
  public static BranchIndexWriter create(Path basePath, String branchName, Analyzer analyzer)
      throws IOException {
    return create(basePath, branchName, analyzer, false);
  }

  /**
   * Create a new BranchIndexWriter with optional crypto-hash support.
   *
   * <p>When cryptoHash is true, commits use content-addressable merkle hashing where the commit
   * UUID is derived from the hash of all segment file contents plus the parent commit hash. This
   * enables tamper detection and auditability.
   *
   * @param basePath the root path for the index
   * @param branchName the name of the branch
   * @param analyzer the analyzer to use for text processing
   * @param cryptoHash if true, use merkle hashing for commits
   * @return a new BranchIndexWriter
   */
  /**
   * Open a writer over a Directory supplied by the caller, with no base path.
   *
   * <p>For a store-backed index, where a branch is a manifest in konserve rather than a directory
   * under {@code branches/}. Everything a writer does to DOCUMENTS — add, update, delete, commit,
   * search, open a reader — is pure Lucene and works unchanged over any Directory. What does not
   * carry over is branch TOPOLOGY: {@code fork}, {@code discoverBranches} and {@code gc} all
   * resolve paths beneath {@code basePath}, and a store-backed index answers those from its
   * manifests instead ({@code scriptum.konserve}). Calling them here throws rather than
   * dereferencing a null path.
   *
   * <p>The deletion and merge policies are still installed. Neither is needed by the manifest
   * model — merges are branch-local there, and reachability from the live manifests replaces
   * ref-counting — but they are harmless, and leaving them in keeps one writer implementation
   * instead of two.
   *
   * <p>OWNERSHIP: this writer closes the supplied Directory in {@link #close()}, like every other
   * constructor here. The parameter was documented as caller-owned, and {@code
   * scriptum.core/close!} closed it a second time on that basis — the second close threw
   * AlreadyClosedException on a Directory that reports it.
   *
   * @param directory the Directory to write through; this writer closes it
   * @param branchName the branch this writer is on
   * @param analyzer the analyzer to use for text processing
   * @return a new BranchIndexWriter with no base path
   */
  public static BranchIndexWriter createOver(Directory directory, String branchName, Analyzer analyzer)
      throws IOException {
    return createOver(directory, branchName, analyzer, new BranchDeletionPolicy());
  }

  /**
   * Open a writer for a detached immutable generation.
   *
   * <p>Unlike {@link #createOver}, this keeps only the latest Lucene commit point. The external
   * embedder owns history through immutable snapshot addresses, so retaining old {@code
   * segments_N} files in every derived generation would duplicate that history and keep it live
   * after the external roots dropped it.
   *
   * @param directory the private detached Directory; this writer closes it
   * @param logicalName a diagnostic name, never a mutable Scriptum branch
   * @param analyzer analyzer for this generation
   * @return a latest-only writer with no base path
   */
  public static BranchIndexWriter createDetachedOver(
      Directory directory, String logicalName, Analyzer analyzer) throws IOException {
    return createOver(directory, logicalName, analyzer, new LatestOnlyBranchDeletionPolicy());
  }

  private static BranchIndexWriter createOver(
      Directory directory,
      String branchName,
      Analyzer analyzer,
      BranchDeletionPolicy deletionPolicy)
      throws IOException {
    BranchAwareMergePolicy mergePolicy =
        new BranchAwareMergePolicy(new org.apache.lucene.index.TieredMergePolicy());

    IndexWriterConfig config = new IndexWriterConfig(analyzer);
    config.setIndexDeletionPolicy(deletionPolicy);
    config.setMergePolicy(mergePolicy);
    config.setOpenMode(IndexWriterConfig.OpenMode.CREATE_OR_APPEND);

    IndexWriter writer = new IndexWriter(directory, config);

    // isMainBranch from the NAME, not a constant. It was hardcoded true, so every
    // store-backed branch — forks included — answered true to isMainBranch(), and
    // scriptum.core/main-branch? with it. In the manifest model the flag only
    // means "is this the branch called main"; the path-overlay sense it carries
    // for directory-backed writers has no counterpart here.
    BranchIndexWriter biw =
        new BranchIndexWriter(
            writer, directory, deletionPolicy, mergePolicy, branchName, null, analyzer,
            MAIN_BRANCH_NAME.equals(branchName), false);

    // Adopt the branch's existing head, exactly as create() and open() do.
    // Skipping it left lastCommitId null on every reopen, so the next commit
    // recorded NO parent — a spurious root per open, and a fork whose first
    // commit had no parent at all, leaving the fork point nowhere in the graph.
    // That breaks ancestors, common-ancestor and commit-graph for store-backed
    // indices.
    biw.initLastCommitId();
    biw.initLastContentHash();

    return biw;
  }

  /** Whether this writer has a base path, i.e. is the directory-backed kind. */
  public boolean hasBasePath() {
    return basePath != null;
  }

  public static BranchIndexWriter create(
      Path basePath, String branchName, Analyzer analyzer, boolean cryptoHash) throws IOException {
    checkBranchName(branchName);
    Files.createDirectories(basePath);

    boolean isMain = MAIN_BRANCH_NAME.equals(branchName);

    // All branches — including main — go through BranchedDirectory so the
    // write lock is per-branch (branchName + "_write.lock") instead of the
    // shared "write.lock" at basePath. Main "self-overlays" basePath: its
    // overlay and base both physically point at basePath, but they're
    // independent MMapDirectory instances so the lock-file name becomes
    // "main_write.lock" via BranchedDirectory.obtainLock's prefix. Non-main
    // branches keep their existing layout at basePath/branches/<name>/.
    Path overlayPath = isMain ? basePath : basePath.resolve("branches").resolve(branchName);
    if (!isMain) {
      Files.createDirectories(overlayPath);
    }

    Directory baseDir = MMapDirectory.open(basePath);
    Directory overlayDir;
    BranchedDirectory branchDir;
    try {
      overlayDir = isMain ? MMapDirectory.open(basePath) : MMapDirectory.open(overlayPath);
      try {
        branchDir = new BranchedDirectory(baseDir, overlayDir, branchName);
        // branchDir now owns baseDir and overlayDir.
      } catch (RuntimeException e) {
        overlayDir.close();
        throw e;
      }
    } catch (IOException e) {
      baseDir.close();
      throw e;
    }

    BranchDeletionPolicy deletionPolicy = new BranchDeletionPolicy();
    BranchAwareMergePolicy mergePolicy =
        new BranchAwareMergePolicy(new org.apache.lucene.index.TieredMergePolicy());

    IndexWriterConfig config = new IndexWriterConfig(analyzer);
    config.setIndexDeletionPolicy(deletionPolicy);
    config.setMergePolicy(mergePolicy);
    config.setOpenMode(IndexWriterConfig.OpenMode.CREATE_OR_APPEND);

    IndexWriter writer;
    try {
      writer = new IndexWriter(branchDir, config);
    } catch (IOException e) {
      branchDir.close();
      throw e;
    }

    BranchIndexWriter biw =
        new BranchIndexWriter(
            writer, branchDir, deletionPolicy, mergePolicy, branchName, basePath, analyzer, isMain,
            cryptoHash);

    // Initialize parent tracking from existing commits
    biw.initLastCommitId();
    biw.initLastContentHash();

    // Discover existing branches and protect their shared segments
    biw.discoverAndProtectBranches();

    return biw;
  }

  /**
   * Open an existing branch writer (non-main branch).
   *
   * <p>Opens a BranchedDirectory with the base as read-only and the overlay for writes.
   *
   * @param basePath the root path of the index
   * @param branchName the name of the branch to open
   * @param analyzer the analyzer to use
   * @return a BranchIndexWriter for the branch
   */
  public static BranchIndexWriter open(Path basePath, String branchName, Analyzer analyzer)
      throws IOException {
    // ONLY THE UNSAFE FORMS, not the whitelist. `create` and `fork` may be strict
    // about names they are about to invent; `open` may not, because scriptum has
    // released versions that accepted anything. Applying the whitelist here made
    // existing branches — "my branch", "café", "feature#1", "_scratch" — throw on
    // open with no way back, turning a naming preference into a compatibility
    // break. Their data was never at risk (branch protection walks directories,
    // not names), but the handles were dead.
    checkBranchPathSafe(branchName);
    Path branchPath = basePath.resolve("branches").resolve(branchName);
    if (!Files.isDirectory(branchPath)) {
      // The main branch writes directly to basePath (not branches/main/), so it
      // legitimately has no directory here. ONLY main: the fallback used to
      // apply to any name, so `open` on a typo silently CREATED that branch —
      // a real overlay that `discoverBranches` then reported and that `fork`
      // now refuses by name.
      if (MAIN_BRANCH_NAME.equals(branchName)
          && Files.isDirectory(basePath)
          && indexExistsAt(basePath)) {
        // Detect crypto-hash from existing index metadata
        boolean cryptoHash = false;
        try (Directory dir = MMapDirectory.open(basePath)) {
          SegmentInfos infos = SegmentInfos.readLatestCommit(dir);
          Map<String, String> userData = infos.getUserData();
          cryptoHash = "true".equals(userData.get(COMMIT_CRYPTO_HASH_KEY));
        } catch (IOException e) {
          // Default to false if we can't read
        }
        return create(basePath, branchName, analyzer, cryptoHash);
      }
      throw new IOException(
          "scriptum: branch " + branchName + " does not exist at " + branchPath
              + "; `open` opens an existing branch — use `fork` to create one");
    }

    Directory baseDir = MMapDirectory.open(basePath);
    try {
      Directory overlayDir = MMapDirectory.open(branchPath);
      try {
        BranchedDirectory branchDir = new BranchedDirectory(baseDir, overlayDir, branchName);
        // branchDir now owns baseDir and overlayDir (closes them in its close())

        BranchDeletionPolicy deletionPolicy = new BranchDeletionPolicy();
        BranchAwareMergePolicy mergePolicy =
            new BranchAwareMergePolicy(new org.apache.lucene.index.TieredMergePolicy());

        // Determine shared segments (those in base that this branch references)
        SegmentInfos branchInfos = SegmentInfos.readLatestCommit(branchDir);
        Set<String> sharedNames = new HashSet<>();
        for (SegmentCommitInfo sci : branchInfos) {
          // A segment is shared if its files exist in the base directory
          try {
            baseDir.fileLength(sci.info.name + ".cfs");
            sharedNames.add(sci.info.name);
          } catch (IOException e) {
            // Check individual files for non-compound segments
            try {
              baseDir.fileLength(sci.info.name + ".si");
              sharedNames.add(sci.info.name);
            } catch (IOException e2) {
              // Not in base, branch-specific
            }
          }
        }
        mergePolicy.setSharedSegmentNames(sharedNames);

        IndexWriterConfig config = new IndexWriterConfig(analyzer);
        config.setIndexDeletionPolicy(deletionPolicy);
        config.setMergePolicy(mergePolicy);
        config.setOpenMode(IndexWriterConfig.OpenMode.APPEND);

        IndexWriter writer;
        try {
          writer = new IndexWriter(branchDir, config);
        } catch (IOException e) {
          branchDir.close();
          throw e;
        }

        // Detect crypto-hash from existing commits
        boolean cryptoHash = false;
        try {
          Map<String, String> userData = branchInfos.getUserData();
          cryptoHash = "true".equals(userData.get(COMMIT_CRYPTO_HASH_KEY));
        } catch (Exception e) {
          // No user data or error reading, default to false
        }

        BranchIndexWriter biw =
            new BranchIndexWriter(
                writer, branchDir, deletionPolicy, mergePolicy, branchName, basePath, analyzer,
                false, cryptoHash);
        biw.initLastCommitId();
    biw.initLastContentHash();
        return biw;
      } catch (IOException e) {
        overlayDir.close();
        throw e;
      }
    } catch (IOException e) {
      baseDir.close();
      throw e;
    }
  }

  /** Convenience overload with StandardAnalyzer. */
  public static BranchIndexWriter open(Path basePath, String branchName) throws IOException {
    return open(basePath, branchName, new StandardAnalyzer());
  }

  /**
   * Discover existing branches and configure the merge policy to protect shared segments.
   *
   * <p>Scans basePath/branches/ for branch directories, reads their segments_N, and marks segments
   * that are referenced by any branch as shared (preventing merge of all-shared segments).
   */
  private void discoverAndProtectBranches() throws IOException {
    Path branchesDir = basePath.resolve("branches");
    if (!Files.isDirectory(branchesDir)) {
      return;
    }

    Set<String> allSharedNames = new HashSet<>();

    try (DirectoryStream<Path> stream = Files.newDirectoryStream(branchesDir)) {
      for (Path branchPath : stream) {
        if (!Files.isDirectory(branchPath)) {
          continue;
        }
        try {
          String bName = branchPath.getFileName().toString();
          try (Directory baseDir = MMapDirectory.open(basePath);
              Directory overlayDir = MMapDirectory.open(branchPath);
              BranchedDirectory branchDir = new BranchedDirectory(baseDir, overlayDir, bName)) {
            SegmentInfos branchInfos = SegmentInfos.readLatestCommit(branchDir);
            for (SegmentCommitInfo sci : branchInfos) {
              allSharedNames.add(sci.info.name);
            }
          }
        } catch (IOException e) {
          // Branch may be empty or corrupted, skip
        }
      }
    }

    if (!allSharedNames.isEmpty()) {
      mergePolicy.setSharedSegmentNames(allSharedNames);
    }
  }

  /**
   * Discover all branch names at the given base path.
   *
   * @param basePath the root path of the index
   * @return set of branch names (directory names under basePath/branches/)
   */
  public static Set<String> discoverBranches(Path basePath) throws IOException {
    Set<String> branches = new HashSet<>();
    Path branchesDir = basePath.resolve("branches");
    if (!Files.isDirectory(branchesDir)) {
      return branches;
    }
    try (DirectoryStream<Path> stream = Files.newDirectoryStream(branchesDir)) {
      for (Path branchPath : stream) {
        if (Files.isDirectory(branchPath)) {
          branches.add(branchPath.getFileName().toString());
        }
      }
    }
    return branches;
  }

  /**
   * Fork this branch into a new branch. The new branch shares all existing segments.
   *
   * <p>Cost: ~3-5ms (flush + copy manifest).
   *
   * @param newBranchName the name of the new branch
   * @return a new BranchIndexWriter for the forked branch
   */
  public synchronized BranchIndexWriter fork(String newBranchName) throws IOException {
    requireBasePath("fork()");
    checkBranchName(newBranchName);
    synchronized (forkLock(basePath)) {
      return forkLocked(newBranchName);
    }
  }

  private BranchIndexWriter forkLocked(String newBranchName) throws IOException {

    // REFUSE FIRST, BEFORE TOUCHING ANYTHING. Two things went wrong when this
    // check sat lower down. It came after the source's own flush-and-commit, so
    // a refused fork still left a "Fork point for X" commit on the source
    // forever — two failed attempts, two junk commit points. And it tested for a
    // `segments*` file in `branches/<name>`, which cannot see MAIN: main's
    // overlay IS basePath, so forking onto "main" was allowed and left a stale
    // shadow overlay that later reads resolved through, reporting 1 document
    // where the index had 5.
    //
    // Asking `discoverBranches` plus the main name answers by IDENTITY rather
    // than by a directory listing, so an emptied or lock-only directory does not
    // false-positive and main is included.
    if (MAIN_BRANCH_NAME.equals(newBranchName)
        || newBranchName.equals(branchName)
        || discoverBranches(basePath).contains(newBranchName)) {
      throw new IOException(
          "scriptum: branch "
              + newBranchName
              + " already exists; forking onto it would replace its history with this branch's");
    }

    // 1. Flush and commit current state
    writer.flush();
    String forkUuid = setCommitData("Fork point for " + newBranchName);
    writer.commit();
    lastCommitId = forkUuid;

    // 2. Read current SegmentInfos
    SegmentInfos currentInfos = SegmentInfos.readLatestCommit(directory);

    // 3. Create new overlay directory
    Path newOverlayPath = basePath.resolve("branches").resolve(newBranchName);

    Files.createDirectories(newOverlayPath);

    Directory baseDir = MMapDirectory.open(basePath);
    try {
      Directory overlayDir = MMapDirectory.open(newOverlayPath);
      try {
        BranchedDirectory newBranchDir = new BranchedDirectory(baseDir, overlayDir, newBranchName);
        // newBranchDir now owns baseDir and overlayDir

        // 4. Clone SegmentInfos and move the counter past every ordinal in use
        SegmentInfos cloned = currentInfos.clone();
        cloned.counter = Math.max(currentInfos.counter, nextFreeSegmentOrdinal(basePath));

        // 5. Write cloned SegmentInfos to new branch
        cloned.commit(newBranchDir);

        // 6. Track shared segments for merge policy (on both sides)
        Set<String> sharedNames = new HashSet<>();
        for (SegmentCommitInfo sci : currentInfos) {
          sharedNames.add(sci.info.name);
        }
        mergePolicy.setSharedSegmentNames(sharedNames);

        // 7. Create new writer on the fork
        BranchDeletionPolicy newDeletionPolicy = new BranchDeletionPolicy();
        BranchAwareMergePolicy newMergePolicy =
            new BranchAwareMergePolicy(new org.apache.lucene.index.TieredMergePolicy());
        newMergePolicy.setSharedSegmentNames(sharedNames);

        IndexWriterConfig newConfig = new IndexWriterConfig(analyzer);
        newConfig.setIndexDeletionPolicy(newDeletionPolicy);
        newConfig.setMergePolicy(newMergePolicy);
        newConfig.setOpenMode(IndexWriterConfig.OpenMode.APPEND);

        IndexWriter newWriter;
        try {
          newWriter = new IndexWriter(newBranchDir, newConfig);
        } catch (IOException e) {
          newBranchDir.close();
          throw e;
        }

        BranchIndexWriter forked =
            new BranchIndexWriter(
                newWriter, newBranchDir, newDeletionPolicy, newMergePolicy, newBranchName, basePath,
                analyzer, false, this.cryptoHash);
        forked.lastCommitId = this.lastCommitId;
        return forked;
      } catch (IOException e) {
        overlayDir.close();
        throw e;
      }
    } catch (IOException e) {
      baseDir.close();
      throw e;
    }
  }

  /**
   * Add a document to this branch.
   *
   * @param doc the document to add
   * @return the sequence number for this operation
   */
  public long addDocument(Iterable<? extends IndexableField> doc) throws IOException {
    return writer.addDocument(doc);
  }

  /**
   * Delete documents matching the given terms.
   *
   * @param terms the terms identifying documents to delete
   * @return the sequence number for this operation
   */
  public long deleteDocuments(Term... terms) throws IOException {
    return writer.deleteDocuments(terms);
  }

  /**
   * Delete documents matching the given queries.
   *
   * @param queries the queries identifying documents to delete
   * @return the sequence number for this operation
   */
  public long deleteDocuments(Query... queries) throws IOException {
    return writer.deleteDocuments(queries);
  }

  /**
   * Update a document identified by the given term.
   *
   * @param term the term identifying the document to update
   * @param doc the new document
   * @return the sequence number for this operation
   */
  public long updateDocument(Term term, Iterable<? extends IndexableField> doc) throws IOException {
    return writer.updateDocument(term, doc);
  }

  /**
   * Set a message for the next commit (stored in commit user-data).
   *
   * @param message the commit message
   */
  public void setCommitMessage(String message) {
    this.pendingCommitMessage = message;
  }

  /**
   * Set commit user-data (timestamp + message + branch + parents + custom metadata) on the writer.
   */
  private String setCommitData(String message) throws IOException {
    return setCommitData(message, null);
  }

  /**
   * Set commit user-data with optional custom metadata entries.
   *
   * <p>Custom metadata keys must NOT use the "scriptum." prefix (reserved for internal use).
   *
   * @param message optional commit message
   * @param customMetadata optional map of custom key-value pairs to store in commit user-data
   * @return the generated commit UUID
   */
  private String setCommitData(String message, Map<String, String> customMetadata)
      throws IOException {
    String uuid = UUID.randomUUID().toString();
    Map<String, String> userData = new LinkedHashMap<>();

    userData.put(COMMIT_UUID_KEY, uuid);
    userData.put(COMMIT_TIMESTAMP_KEY, Instant.now().toString());
    userData.put(COMMIT_BRANCH_KEY, branchName);
    if (cryptoHash) {
      userData.put(COMMIT_CRYPTO_HASH_KEY, "true");
    }
    if (message != null && !message.isEmpty()) {
      userData.put(COMMIT_MESSAGE_KEY, message);
    }
    StringBuilder parentIds = new StringBuilder();
    if (lastCommitId != null) {
      parentIds.append(lastCommitId);
    }
    if (pendingExtraParentIds != null) {
      if (parentIds.length() > 0) {
        parentIds.append(",");
      }
      parentIds.append(pendingExtraParentIds);
      pendingExtraParentIds = null;
    }
    if (parentIds.length() > 0) {
      userData.put(COMMIT_PARENT_IDS_KEY, parentIds.toString());
    }
    // Merge custom metadata (after internal keys, so internal keys take precedence)
    if (customMetadata != null) {
      for (Map.Entry<String, String> entry : customMetadata.entrySet()) {
        String key = entry.getKey();
        if (!key.startsWith("scriptum.")) {
          userData.put(key, entry.getValue());
        }
      }
    }
    writer.setLiveCommitData(userData.entrySet());
    return uuid;
  }

  /**
   * Commit all pending changes to this branch.
   *
   * @return the commit generation
   */
  public long commit() throws IOException {
    return commit(pendingCommitMessage, null);
  }

  /**
   * Commit with a message.
   *
   * @param message the commit message
   * @return the commit generation
   */
  public long commit(String message) throws IOException {
    return commit(message, null);
  }

  /**
   * Commit with a message and custom metadata.
   *
   * <p>Custom metadata entries are stored in the commit's user-data alongside internal fields.
   * Keys must NOT use the "scriptum." prefix (reserved for internal use). Values must be strings.
   *
   * <p>Example use case: storing a database transaction ID for secondary index synchronization.
   *
   * @param message the commit message (may be null)
   * @param customMetadata optional map of custom key-value pairs (may be null)
   * @return the commit generation
   */
  public long commit(String message, Map<String, String> customMetadata) throws IOException {
    if (cryptoHash) {
      return commitWithCryptoHash(message, customMetadata);
    } else {
      String uuid = setCommitData(message, customMetadata);
      pendingCommitMessage = null;
      long seqNo = writer.commit();
      lastCommitId = uuid;
      return lastCommitGeneration(seqNo);
    }
  }

  /**
   * Commit with crypto-hash: first commit normally, then hash segments and store metadata.
   *
   * @param message commit message
   * @param customMetadata optional custom metadata
   * @return commit generation
   */
  private long commitWithCryptoHash(String message, Map<String, String> customMetadata)
      throws IOException {
    // Save previous commit ID for parent chain lookup BEFORE overwriting
    String previousCommitId = lastCommitId;

    // Phase 1: Commit with Lucene's random UUID
    String luceneUuid = setCommitData(message, customMetadata);
    pendingCommitMessage = null;
    long seqNo = writer.commit();
    lastCommitId = luceneUuid;

    // Phase 2: Compute complete merkle root
    try {
      SegmentInfos infos = SegmentInfos.readLatestCommit(directory);

      // Step 1: Hash all segment files (leaf level of merkle tree)
      Map<String, Map<String, UUID>> segmentHashes = new HashMap<>();
      for (SegmentCommitInfo sci : infos) {
        Map<String, UUID> fileHashes = getSegmentFileHashes(sci);
        if (fileHashes != null) {
          segmentHashes.put(sci.info.name, fileHashes);
        }
      }

      // Step 2: Get parent's content-hash (not Lucene's random UUID!)
      UUID parentContentHash = loadParentContentHash(previousCommitId);

      // Step 3: Compute merkle root = hash(parent-hash + all-segment-hashes)
      UUID contentHash = ContentHash.computeCommitHash(parentContentHash, segmentHashes);

      // Step 4: Store for API access
      lastContentHash = contentHash.toString();

      // Step 5: Store the mapping and merkle tree
      storeContentHashMetadata(luceneUuid, contentHash, segmentHashes, parentContentHash);

    } catch (IOException e) {
      // Log error but don't fail the commit - the Lucene commit already succeeded
      System.err.println("Warning: Failed to store crypto-hash metadata: " + e.getMessage());
      lastContentHash = null;
    }

    return lastCommitGeneration(seqNo);
  }

  /**
   * Load the content-hash of the parent commit (for merkle chain).
   *
   * @param parentCommitId the Lucene UUID of the parent commit
   * @return parent's content-hash UUID, or null if no parent or parent didn't have crypto-hash
   */
  private UUID loadParentContentHash(String parentCommitId) throws IOException {
    if (parentCommitId == null) {
      return null; // Root commit, no parent
    }

    // Load previous commit's metadata
    Map<String, Object> parentMetadata = loadSegmentHashMetadata(parentCommitId);
    if (parentMetadata == null) {
      return null; // Parent didn't have crypto-hash enabled
    }

    // Get the content-hash (NOT the lucene-id!)
    String contentHashStr = (String) parentMetadata.get("content-hash");
    if (contentHashStr == null) {
      return null; // Old format without content-hash
    }

    return UUID.fromString(contentHashStr);
  }

  /** Flush pending changes without committing. */
  public void flush() throws IOException {
    writer.flush();
  }

  /**
   * Force merge all segments down to maxNumSegments.
   *
   * @param maxNumSegments target number of segments
   */
  public void forceMerge(int maxNumSegments) throws IOException {
    writer.forceMerge(maxNumSegments);
  }

  /**
   * Rewrite every segment that holds a deleted document, so that the next commit names no file with
   * the content of one.
   *
   * <p>A delete only marks a document: its stored fields and terms stay in the segment until a merge
   * happens to include it. Blocks until the merges are done. Costs a rewrite of each affected
   * segment, whatever its size, and nothing when no document is deleted. Earlier commits, and
   * branches that share a segment, keep the files they name.
   *
   * @return the number of deleted documents that are left, 0 unless others were deleted meanwhile
   */
  public int expungeDeletes() throws IOException {
    writer.forceMergeDeletes(true);
    IndexWriter.DocStats stats = writer.getDocStats();
    return stats.maxDoc - stats.numDocs;
  }

  /**
   * Open a reader on this branch for searching (NRT - sees uncommitted changes).
   *
   * @return a DirectoryReader on this branch
   */
  public DirectoryReader openReader() throws IOException {
    return DirectoryReader.open(writer);
  }

  /**
   * Open a reader that sees only committed changes.
   *
   * @return a DirectoryReader on this branch's committed state
   */
  public DirectoryReader openCommittedReader() throws IOException {
    return DirectoryReader.open(directory);
  }

  /**
   * Open a reader at a specific commit point (snapshot/time-travel).
   *
   * <p>Uses binary search on the sorted commit list for O(log n) lookup.
   *
   * @param generation the commit generation to open
   * @return a DirectoryReader at that commit point
   * @throws IOException if the generation is not found (may have been GC'd)
   */
  public DirectoryReader openReaderAt(long generation) throws IOException {
    IndexCommit commit = findCommitByGeneration(generation);
    if (commit == null) {
      throw new IOException(
          "Commit generation " + generation + " not found (may have been garbage collected)");
    }
    return DirectoryReader.open(commit);
  }

  /**
   * Check if a specific commit generation is still available (not GC'd).
   *
   * <p>Uses binary search for O(log n) lookup.
   *
   * @param generation the commit generation to check
   * @return true if the commit is still retained, false if it has been GC'd
   */
  public boolean isCommitAvailable(long generation) {
    return findCommitByGeneration(generation) != null;
  }

  /**
   * Binary search for a commit by generation in the sorted commit list.
   *
   * <p>The commit list from BranchDeletionPolicy is guaranteed to be sorted by generation
   * (ascending), so binary search is safe and gives O(log n) lookup.
   *
   * @param generation the commit generation to find
   * @return the IndexCommit, or null if not found
   */
  private IndexCommit findCommitByGeneration(long generation) {
    List<IndexCommit> commits = deletionPolicy.getAllCommits();
    int lo = 0, hi = commits.size() - 1;
    while (lo <= hi) {
      int mid = (lo + hi) >>> 1;
      long midGen = commits.get(mid).getGeneration();
      if (midGen < generation) {
        lo = mid + 1;
      } else if (midGen > generation) {
        hi = mid - 1;
      } else {
        return commits.get(mid);
      }
    }
    return null;
  }

  /**
   * List all available snapshots (commit points) for this branch.
   *
   * @return list of snapshot info maps (oldest to newest)
   */
  public List<Map<String, Object>> listSnapshots() throws IOException {
    List<Map<String, Object>> snapshots = new ArrayList<>();
    for (IndexCommit commit : deletionPolicy.getAllCommits()) {
      Map<String, Object> info = new LinkedHashMap<>();
      info.put("generation", commit.getGeneration());
      info.put("segmentCount", commit.getSegmentCount());

      Map<String, String> userData = commit.getUserData();
      if (userData.containsKey(COMMIT_UUID_KEY)) {
        info.put("snapshotId", userData.get(COMMIT_UUID_KEY));
      }
      if (userData.containsKey(COMMIT_TIMESTAMP_KEY)) {
        info.put("timestamp", userData.get(COMMIT_TIMESTAMP_KEY));
      }
      if (userData.containsKey(COMMIT_MESSAGE_KEY)) {
        info.put("message", userData.get(COMMIT_MESSAGE_KEY));
      }
      if (userData.containsKey(COMMIT_BRANCH_KEY)) {
        info.put("branch", userData.get(COMMIT_BRANCH_KEY));
      }
      if (userData.containsKey(COMMIT_PARENT_IDS_KEY)) {
        info.put("parentIds", userData.get(COMMIT_PARENT_IDS_KEY));
      }

      // Expose custom (non-scriptum.) metadata
      Map<String, String> customData = new LinkedHashMap<>();
      for (Map.Entry<String, String> entry : userData.entrySet()) {
        if (!entry.getKey().startsWith("scriptum.")) {
          customData.put(entry.getKey(), entry.getValue());
        }
      }
      if (!customData.isEmpty()) {
        info.put("customMetadata", customData);
      }

      snapshots.add(info);
    }
    return snapshots;
  }

  /**
   * Garbage collect old commit points and unreferenced segment files.
   *
   * <p>Only callable on the main branch (which owns the base directory).
   *
   * @param before delete commits with timestamps before this instant
   * @return number of commit points removed
   */
  /**
   * Refuse a path-only operation on a store-backed writer.
   *
   * <p>These reach through {@code basePath}, which is null for {@link #createOver}. They used to
   * dereference it and throw NullPointerException on {@code "this.basePath" is null} — a message
   * naming an implementation field rather than the mistake. {@link #hasBasePath()} existed for
   * exactly this and was never called.
   */
  private void requireBasePath(String operation) throws IOException {
    if (!hasBasePath()) {
      throw new IOException(
          operation
              + " is only available on a directory-backed index; this writer is backed by a store,"
              + " where branches are manifests rather than directories. Use the scriptum.konserve"
              + " equivalent.");
    }
  }

  /**
   * Drop old commit points from a STORE-BACKED index, so its manifest stops naming them.
   *
   * <p>This is what bounds a store-backed index. Nothing else prunes it: {@link
   * BranchDeletionPolicy} keeps every commit point, so the branch's file map is cumulative — 30
   * commits of 30 documents were measured naming 130 files, of which 30 were commit points — and
   * everything in it is legitimately reachable, so the store collector correctly reclaims nothing.
   *
   * <p>NO PROTECTED-FILE SCAN, and that is the whole reason this is simpler than {@link
   * #gc(Instant)}. There, deleting a commit point deletes real files another branch may share, so
   * it must first walk every branch directory. Here a deletion only removes a NAME from this
   * branch's manifest; whether the blob dies is decided afterwards by reachability across every
   * branch, which {@code scriptum.konserve/mark} already computes. So there is nothing to protect
   * at this layer.
   *
   * <p>Requires a commit to take effect, because {@link IndexDeletionPolicy#onCommit} is where
   * Lucene lets a policy delete — so one is issued here, but only when something will actually be
   * dropped, since the commit itself becomes a commit point.
   *
   * <p>The shrunken file map reaches the store at the NEXT commit, not this one: Lucene runs the
   * deletion policy during the checkpoint that follows {@code finishCommit}, by which time the
   * manifest for this commit has already been written.
   *
   * <p>The newest commit point always survives. Reading a dropped one is no longer possible by
   * generation; its state is reachable by snapshot address instead, which is what {@code
   * scriptum.konserve/snapshot-directory} opens.
   *
   * @param before drop commit points older than this, or null to use {@code commitIds}
   * @param commitIds drop exactly these {@code scriptum.uuid}s, or null to use {@code before}
   * @return the number of commit points dropped
   */
  public int retain(Instant before, Set<String> commitIds) throws IOException {
    if (hasBasePath()) {
      throw new IOException(
          "retain() is for store-backed indices; a directory-backed one shares files between"
              + " branches and must use gc(), which protects them.");
    }
    if (before == null && commitIds == null) {
      throw new IOException("retain() needs either a cutoff or a set of commit ids");
    }

    // DECIDE BEFORE COMMITTING, because committing is not free here: it creates
    // a commit point of its own. Arming the policy and committing unconditionally
    // meant a sweep that matched nothing still grew the index — and on the
    // yggdrasil coordinator path, where candidates come from a registry that
    // never contains scriptum's own bookkeeping commits, that growth was
    // monotonic: every cycle added commit points no later cycle could nominate.
    // The collector was making the index bigger.
    List<IndexCommit> commits = deletionPolicy.getAllCommits();
    String head = commits.isEmpty() ? null : lastUuid(commits.get(commits.size() - 1));
    int wouldDrop = 0;
    for (int i = 0; i < commits.size() - 1; i++) {
      IndexCommit c = commits.get(i);
      String uuid = lastUuid(c);
      if (uuid != null && uuid.equals(head)) {
        continue;
      }
      // Mirror the policy exactly: OR, so the precheck and the deletion agree
      // about what is selected. Diverging meant this said "something will go",
      // issued a commit, and the policy then dropped nothing.
      boolean byId = commitIds != null && commitIds.contains(uuid);
      boolean byAge = before != null && isOlderThan(c, before);
      if (byId || byAge) {
        wouldDrop++;
      }
    }
    if (wouldDrop == 0) {
      return 0;
    }

    Set<String> keep = head == null ? Collections.emptySet() : Collections.singleton(head);
    deletionPolicy.setGc(before, commitIds, keep);

    // onCommit is the only place Lucene lets a policy delete, so ask for one —
    // and it has to be a REAL one. IndexWriter.commit() returns early when
    // nothing changed, so a retain with no indexing in front of it armed the
    // policy and never consulted it. Writing commit data marks the SegmentInfos
    // changed, which is what makes the commit happen.
    //
    // NOTE FOR CALLERS: this commits whatever the writer has buffered, because
    // IndexWriter.commit() cannot do otherwise. Collection should not be the
    // thing that makes a caller's in-flight writes durable, so commit before
    // retaining if that matters to you.
    lastCommitId = setCommitData("scriptum-retain");
    writer.commit();
    int dropped = deletionPolicy.getLastGcDeleted();

    // PUBLISH THE SHRINK. Lucene drops the selected commit points during the
    // checkpoint that runs AFTER this commit's flip, so at this point the
    // removals exist only in the Directory's memory. Closing the writer does not
    // publish them either — IndexWriter.close skips a commit when nothing
    // Lucene-level changed, and dropping commit points is not such a change — so
    // retain-then-close published nothing and every dropped point came back on
    // reopen, while a coordinator that read the successful return as deletion had
    // already written those ids off.
    //
    // syncMetaData rather than a second commit: a commit would work but costs a
    // commit point, which is what made an earlier version of this grow the index
    // it exists to shrink.
    directory.syncMetaData();
    return dropped;
  }

  /** A commit's `scriptum.uuid`, or null. */
  private static String lastUuid(IndexCommit commit) throws IOException {
    return commit.getUserData().get(COMMIT_UUID_KEY);
  }

  private static boolean isOlderThan(IndexCommit commit, Instant cutoff) throws IOException {
    if (cutoff == null) {
      return false;
    }
    String ts = commit.getUserData().get(COMMIT_TIMESTAMP_KEY);
    return ts != null && Instant.parse(ts).isBefore(cutoff);
  }

  public int gc(Instant before) throws IOException {
    requireBasePath("gc()");
    if (!isMainBranch) {
      throw new IOException("gc() can only be called on the main branch writer");
    }

    Set<String> protectedCommitIds = new HashSet<>();
    Set<String> protectedFiles = collectBranchReferencedFiles(before, protectedCommitIds);
    deletionPolicy.setGcCutoff(before, protectedFiles);

    // Use crypto-hash commit path so GC commit gets proper metadata
    if (cryptoHash) {
      commitWithCryptoHash("GC pass", null);
    } else {
      String gcUuid = setCommitData("GC pass");
      writer.commit();
      lastCommitId = gcUuid;
    }

    // Collect surviving main branch commit IDs for hash metadata protection
    if (cryptoHash) {
      for (IndexCommit commit : deletionPolicy.getAllCommits()) {
        try {
          String uuid = commit.getUserData().get(COMMIT_UUID_KEY);
          if (uuid != null) {
            protectedCommitIds.add(uuid);
          }
        } catch (IOException e) {
          // Skip unreadable commits
        }
      }
      gcHashMetadataFiles(protectedCommitIds);
    }

    return deletionPolicy.getLastGcDeleted();
  }

  /**
   * Collect segment files and commit IDs referenced by branch commits within the grace window.
   *
   * @param before the cutoff timestamp
   * @param protectedCommitIds output set to populate with protected commit UUIDs
   * @return set of protected segment filenames
   */
  private Set<String> collectBranchReferencedFiles(Instant before, Set<String> protectedCommitIds)
      throws IOException {
    Set<String> protectedFiles = new HashSet<>();
    Path branchesDir = basePath.resolve("branches");
    if (!Files.isDirectory(branchesDir)) {
      return protectedFiles;
    }

    try (DirectoryStream<Path> stream = Files.newDirectoryStream(branchesDir)) {
      for (Path branchPath : stream) {
        if (!Files.isDirectory(branchPath)) {
          continue;
        }
        try {
          String bName = branchPath.getFileName().toString();
          try (Directory baseDir = MMapDirectory.open(basePath);
              Directory overlayDir = MMapDirectory.open(branchPath);
              BranchedDirectory branchDir = new BranchedDirectory(baseDir, overlayDir, bName)) {

            String[] overlayFiles = overlayDir.listAll();
            // The branch's HEAD, which is protected regardless of age. `before`
            // is a retention policy for HISTORY — on main, an old commit point
            // is a snapshot you may drop, and dropping it is the point of a
            // collection. On another branch the latest commit is not history,
            // it is that branch's current state, and ageing it out deletes the
            // base segments the branch is built from. A branch idle longer than
            // the grace window was contributing nothing to protectedFiles, so a
            // collection on main destroyed it: reproduced as CorruptIndexException
            // opening the fork, once main had merged away the shared segment and
            // stopped referencing it too.
            long headGen = SegmentInfos.getLastCommitGeneration(overlayFiles);
            for (String fileName : overlayFiles) {
              if (!fileName.startsWith("segments_")) {
                continue;
              }
              try {
                SegmentInfos infos = SegmentInfos.readCommit(branchDir, fileName);

                boolean protect = true;
                boolean isHead =
                    SegmentInfos.generationFromSegmentsFileName(fileName) == headGen;
                String tsStr = infos.getUserData().get(COMMIT_TIMESTAMP_KEY);
                if (tsStr != null && !isHead) {
                  try {
                    Instant commitTime = Instant.parse(tsStr);
                    protect = !commitTime.isBefore(before);
                  } catch (Exception e) {
                    // Unparseable timestamp = protect (conservative)
                  }
                }

                if (protect) {
                  for (SegmentCommitInfo sci : infos) {
                    protectedFiles.addAll(sci.files());
                  }
                  // Track commit UUID for hash metadata cleanup
                  String commitUuid = infos.getUserData().get(COMMIT_UUID_KEY);
                  if (commitUuid != null) {
                    protectedCommitIds.add(commitUuid);
                  }
                }
              } catch (IOException e) {
                // Corrupted commit point, skip
              }
            }
          }
        } catch (IOException e) {
          // Branch may be corrupted; be conservative, skip
        }
      }
    }

    return protectedFiles;
  }

  /**
   * Merge segments from a source branch into this branch (add-only merge).
   *
   * @param source the source branch to merge from
   */
  public void mergeFrom(BranchIndexWriter source) throws IOException {
    mergeFrom(source, true);
  }

  /**
   * Merge with control over whether the source is committed here.
   *
   * <p>{@code commitSource=false} is for a caller that has already committed the source and needs
   * its post-commit identity — a store-backed merge records the merged lineage as a parent, and
   * the address it records must be the one the merge actually reads. Committing the source here
   * would supersede it: {@link #commit(String)} always writes fresh commit data, so it is never a
   * no-op and always produces a new snapshot.
   */
  public void mergeFrom(BranchIndexWriter source, boolean commitSource) throws IOException {
    if (commitSource) {
      source.commit("Pre-merge snapshot");
    }
    commit("Pre-merge snapshot");
    try (DirectoryReader reader = DirectoryReader.open(source.directory)) {
      List<CodecReader> codecReaders = new ArrayList<>();
      for (LeafReaderContext ctx : reader.leaves()) {
        codecReaders.add((CodecReader) ctx.reader());
      }
      writer.addIndexes(codecReaders.toArray(new CodecReader[0]));
    }
    pendingExtraParentIds = source.lastCommitId;
    commit("Merged from " + source.branchName);
  }

  /** Returns the UUID of the last commit, or null if no commits yet. */
  public String getLastCommitId() {
    return lastCommitId;
  }

  /**
   * Get the content-hash (merkle root) of the last commit.
   *
   * @return content-hash UUID as string, or null if crypto-hash not enabled or no commits yet
   */
  public String getLastContentHash() {
    return lastContentHash;
  }


  /**
   * One past the highest segment ordinal in use anywhere under {@code basePath} — the base
   * directory and every branch overlay.
   *
   * <p>A forked branch writes into its own overlay, but {@link BranchedDirectory} composes that
   * overlay OVER the base, so a new segment whose name matches an inherited one shadows it and the
   * branch reads its own file where it meant to read the parent's. The counter therefore has to
   * clear every ordinal any branch has used, not merely the parent's.
   *
   * <p>This used to be {@code counter + 10000}, which is the same workaround OpenSearch applies on
   * primary failover ({@code SI_COUNTER_INCREMENT}). Their comment is candid about it — a constant
   * "decreases the chances of conflict", and the ideal is to "identify the counter from previous
   * primary" — and they had to raise theirs from 10 to 100000 when collisions kept happening.
   * Scriptum can do the sound thing instead, because the ordinals in use are all on disk and
   * enumerable.
   *
   * <p>Falls back to 0 for anything unparseable, so a stray file cannot break a fork; the caller
   * takes the max with the parent's own counter.
   */
  private static long nextFreeSegmentOrdinal(Path basePath) throws IOException {
    long max = -1;
    List<Path> dirs = new java.util.ArrayList<>();
    dirs.add(basePath);
    Path branchesDir = basePath.resolve("branches");
    if (Files.isDirectory(branchesDir)) {
      try (java.util.stream.Stream<Path> branches = Files.list(branchesDir)) {
        branches.filter(Files::isDirectory).forEach(dirs::add);
      }
    }
    for (Path dir : dirs) {
      if (!Files.isDirectory(dir)) {
        continue;
      }
      try (java.util.stream.Stream<Path> files = Files.list(dir)) {
        for (Path f : (Iterable<Path>) files::iterator) {
          long ordinal = segmentOrdinal(f.getFileName().toString());
          if (ordinal > max) {
            max = ordinal;
          }
        }
      }
    }
    return max + 1;
  }

  /**
   * The ordinal in a Lucene segment filename, or -1 if it is not one.
   *
   * <p>Segment files are named {@code _<ordinal>} with the ordinal in base 36, optionally followed
   * by {@code _<generation>} for per-segment generational files such as {@code _0_5.liv}, then an
   * extension. Only the leading ordinal matters here.
   */
  private static long segmentOrdinal(String fileName) {
    if (fileName.isEmpty() || fileName.charAt(0) != '_') {
      return -1;
    }
    int end = 1;
    while (end < fileName.length()
        && fileName.charAt(end) != '.'
        && fileName.charAt(end) != '_') {
      end++;
    }
    try {
      return Long.parseLong(fileName.substring(1, end), Character.MAX_RADIX);
    } catch (NumberFormatException e) {
      return -1;
    }
  }

  /** Returns the branch name. */
  public String getBranchName() {
    return branchName;
  }

  /**
   * Cap the size of a merged segment, in megabytes. See {@link
   * BranchAwareMergePolicy#setMaxMergedSegmentMB(double)} for why a remote store wants a much lower
   * value than Lucene's 5 GB default.
   */
  public void setMaxMergedSegmentMB(double mb) {
    mergePolicy.setMaxMergedSegmentMB(mb);
  }

  /** The current merged-segment cap in megabytes. */
  public double getMaxMergedSegmentMB() {
    return mergePolicy.getMaxMergedSegmentMB();
  }

  /**
   * Set the in-memory buffer a flush accumulates before writing a segment, in megabytes.
   *
   * <p>This bounds the size of segments created by a FLUSH, as distinct from a merge — so it sets
   * the floor of the blob-size distribution where the cap above sets the ceiling. Lucene's default
   * is 16 MB.
   *
   * <p>Live-settable: this reaches {@code IndexWriter.getConfig()}, which applies to the next flush.
   */
  public void setRAMBufferSizeMB(double mb) {
    writer.getConfig().setRAMBufferSizeMB(mb);
  }

  /** The current flush buffer size in megabytes. */
  public double getRAMBufferSizeMB() {
    return writer.getConfig().getRAMBufferSizeMB();
  }

  /** Returns the underlying Directory. */
  public Directory getDirectory() {
    return directory;
  }

  /** Returns the underlying IndexWriter. */
  public IndexWriter getIndexWriter() {
    return writer;
  }

  /** Returns the base path of the index. */
  public Path getBasePath() {
    return basePath;
  }

  /** Returns the number of documents in this branch (including deletions). */
  public int maxDoc() {
    return writer.getDocStats().maxDoc;
  }

  /** Returns the number of documents in this branch (excluding deletions). */
  public int numDocs() {
    return writer.getDocStats().numDocs;
  }

  /** Returns true if the writer is open. */
  public boolean isOpen() {
    return writer.isOpen();
  }

  /** Returns true if this is the main (trunk) branch. */
  public boolean isMainBranch() {
    return isMainBranch;
  }

  /** Returns the deletion policy for this writer. */
  public BranchDeletionPolicy getDeletionPolicy() {
    return deletionPolicy;
  }

  // ============================================================================
  // Crypto-hash Support
  // ============================================================================

  /**
   * Get or compute hashes for all files in a segment.
   *
   * <p>Uses cache to avoid rehashing shared segments from parent commits.
   */
  private Map<String, UUID> getSegmentFileHashes(SegmentCommitInfo sci) throws IOException {
    if (!cryptoHash) {
      return null;
    }

    String segmentName = sci.info.name;

    return segmentHashCache.computeIfAbsent(
        segmentName,
        k -> {
          try {
            // Check if we have this in parent commit
            Map<String, UUID> parentHash = lookupParentSegmentHash(segmentName);
            if (parentHash != null) {
              return parentHash; // Reuse from parent (immutable segment)
            }

            // New segment - compute hash
            Map<String, Path> filePaths = new LinkedHashMap<>();
            for (String fileName : sci.files()) {
              // For main branch, files are in basePath directly
              // For other branches, check branch overlay first, then basePath
              Path filePath;
              if (isMainBranch) {
                filePath = basePath.resolve(fileName);
              } else {
                filePath = basePath.resolve("branches").resolve(branchName).resolve(fileName);
                if (!Files.exists(filePath)) {
                  // Try base directory for shared segments
                  filePath = basePath.resolve(fileName);
                }
              }

              if (Files.exists(filePath)) {
                filePaths.put(fileName, filePath);
              }
            }

            return ContentHash.hashSegmentFiles(filePaths);
          } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
        });
  }

  /**
   * Look up segment hashes from parent commit.
   *
   * @return cached hashes if segment exists in parent, null otherwise
   */
  private Map<String, UUID> lookupParentSegmentHash(String segmentName) {
    if (lastCommitId == null) {
      return null;
    }

    try {
      Map<String, Object> metadata = loadSegmentHashMetadata(lastCommitId);
      if (metadata == null) {
        return null;
      }

      @SuppressWarnings("unchecked")
      Map<String, Map<String, UUID>> parentHashes =
          (Map<String, Map<String, UUID>>) metadata.get("segments");
      if (parentHashes == null) {
        return null;
      }

      return parentHashes.get(segmentName);
    } catch (IOException e) {
      return null;
    }
  }

  /**
   * Store content-hash metadata including merkle root and segment hashes.
   *
   * @param luceneUuid Lucene's random commit UUID
   * @param contentHash The merkle root hash (content-addressable)
   * @param segmentHashes Map of segment name -> file hashes
   * @param parentContentHash Parent commit's content-hash (or null for root)
   */
  private void storeContentHashMetadata(
      String luceneUuid,
      UUID contentHash,
      Map<String, Map<String, UUID>> segmentHashes,
      UUID parentContentHash)
      throws IOException {
    Path hashDir = basePath.resolve(HASH_METADATA_DIR);
    Files.createDirectories(hashDir);

    Path hashFile = hashDir.resolve(luceneUuid + ".json");

    // Build complete metadata JSON
    Map<String, Object> metadata = new LinkedHashMap<>();
    metadata.put("lucene-id", luceneUuid);
    metadata.put("content-hash", contentHash.toString());
    metadata.put("parent-content-hash", parentContentHash != null ? parentContentHash.toString() : null);
    metadata.put("timestamp", Instant.now().toString());
    metadata.put("segments", segmentHashes);

    String json = encodeMetadataJson(metadata);
    Files.writeString(hashFile, json, StandardCharsets.UTF_8);
  }

  /**
   * Load content-hash metadata from external file.
   *
   * @return metadata map with keys: lucene-id, content-hash, parent-content-hash, timestamp, segments
   */
  private Map<String, Object> loadSegmentHashMetadata(String commitUuid) throws IOException {
    Path hashFile = basePath.resolve(HASH_METADATA_DIR).resolve(commitUuid + ".json");

    if (!Files.exists(hashFile)) {
      return null;
    }

    String json = Files.readString(hashFile, StandardCharsets.UTF_8);
    return decodeMetadataJson(json);
  }

  /**
   * Encode complete metadata to JSON using Jackson.
   *
   * <p>Converts UUID values to strings for JSON serialization.
   */
  private String encodeMetadataJson(Map<String, Object> metadata) throws IOException {
    // Convert UUID values to strings for JSON
    Map<String, Object> jsonMap = new LinkedHashMap<>();
    jsonMap.put("lucene-id", metadata.get("lucene-id"));
    jsonMap.put("content-hash", String.valueOf(metadata.get("content-hash")));

    Object parentHash = metadata.get("parent-content-hash");
    jsonMap.put("parent-content-hash", parentHash != null ? parentHash.toString() : null);

    jsonMap.put("timestamp", String.valueOf(metadata.get("timestamp")));

    // Convert segment hashes: Map<String, Map<String, UUID>> -> Map<String, Map<String, String>>
    @SuppressWarnings("unchecked")
    Map<String, Map<String, UUID>> segments =
        (Map<String, Map<String, UUID>>) metadata.get("segments");
    Map<String, Map<String, String>> segStrings = new LinkedHashMap<>();
    if (segments != null) {
      for (Map.Entry<String, Map<String, UUID>> segEntry : segments.entrySet()) {
        Map<String, String> fileStrings = new LinkedHashMap<>();
        for (Map.Entry<String, UUID> fileEntry : segEntry.getValue().entrySet()) {
          fileStrings.put(fileEntry.getKey(), fileEntry.getValue().toString());
        }
        segStrings.put(segEntry.getKey(), fileStrings);
      }
    }
    jsonMap.put("segments", segStrings);

    return JSON.writerWithDefaultPrettyPrinter().writeValueAsString(jsonMap);
  }

  /**
   * Decode complete metadata from JSON using Jackson.
   *
   * <p>Converts string values back to UUIDs for segment hashes.
   */
  private Map<String, Object> decodeMetadataJson(String json) throws IOException {
    Map<String, Object> raw =
        JSON.readValue(json, new TypeReference<Map<String, Object>>() {});

    Map<String, Object> result = new HashMap<>();

    if (raw.containsKey("lucene-id")) result.put("lucene-id", raw.get("lucene-id"));
    if (raw.containsKey("content-hash")) result.put("content-hash", raw.get("content-hash"));
    if (raw.containsKey("timestamp")) result.put("timestamp", raw.get("timestamp"));

    Object parentHash = raw.get("parent-content-hash");
    if (parentHash != null) {
      result.put("parent-content-hash", parentHash.toString());
    }

    // Convert segments: Map<String, Map<String, String>> -> Map<String, Map<String, UUID>>
    @SuppressWarnings("unchecked")
    Map<String, Map<String, String>> segStrings =
        (Map<String, Map<String, String>>) raw.get("segments");
    if (segStrings != null) {
      Map<String, Map<String, UUID>> segments = new HashMap<>();
      for (Map.Entry<String, Map<String, String>> segEntry : segStrings.entrySet()) {
        Map<String, UUID> fileHashes = new HashMap<>();
        for (Map.Entry<String, String> fileEntry : segEntry.getValue().entrySet()) {
          fileHashes.put(fileEntry.getKey(), UUID.fromString(fileEntry.getValue()));
        }
        segments.put(segEntry.getKey(), fileHashes);
      }
      result.put("segments", segments);
    }

    return result;
  }

  /**
   * Cleanup old hash metadata files during GC.
   *
   * @param protectedCommitIds Set of commit UUIDs to protect from deletion
   */
  private void gcHashMetadataFiles(Set<String> protectedCommitIds) throws IOException {
    if (!cryptoHash) {
      return;
    }

    Path hashDir = basePath.resolve(HASH_METADATA_DIR);
    if (!Files.exists(hashDir)) {
      return;
    }

    try (DirectoryStream<Path> stream = Files.newDirectoryStream(hashDir, "*.json")) {
      for (Path hashFile : stream) {
        String fileName = hashFile.getFileName().toString();
        // Extract UUID from filename: 550e8400-....json
        String commitId = fileName.substring(0, fileName.length() - 5);

        if (!protectedCommitIds.contains(commitId)) {
          Files.delete(hashFile);
        }
      }
    }
  }

  /**
   * Verify the integrity of a commit by recomputing its merkle hash.
   *
   * @param generation The commit generation to verify (-1 for current HEAD)
   * @return Map with verification results: {valid: boolean, commitId: String, errors: List<String>}
   * @throws IOException if commit cannot be read or crypto-hash is not enabled
   */
  public Map<String, Object> verifyCommit(long generation) throws IOException {
    if (!cryptoHash) {
      throw new IllegalStateException("Crypto-hash is not enabled for this index");
    }

    Map<String, Object> result = new HashMap<>();
    List<String> errors = new ArrayList<>();

    // Get the commit to verify
    SegmentInfos infos;
    if (generation < 0) {
      infos = SegmentInfos.readLatestCommit(directory);
    } else {
      List<IndexCommit> commits = DirectoryReader.listCommits(directory);
      IndexCommit commit = commits.stream()
          .filter(c -> c.getGeneration() == generation)
          .findFirst()
          .orElseThrow(() -> new IOException("Commit generation " + generation + " not found"));
      infos = SegmentInfos.readCommit(directory, commit.getSegmentsFileName());
    }

    Map<String, String> userData = infos.getUserData();
    String commitUuid = userData.get(COMMIT_UUID_KEY);
    result.put("commitId", commitUuid);

    // Load stored metadata
    Map<String, Object> metadata = loadSegmentHashMetadata(commitUuid);
    if (metadata == null) {
      errors.add("Hash metadata file not found for commit " + commitUuid);
      result.put("valid", false);
      result.put("errors", errors);
      return result;
    }

    @SuppressWarnings("unchecked")
    Map<String, Map<String, UUID>> storedHashes =
        (Map<String, Map<String, UUID>>) metadata.get("segments");
    if (storedHashes == null) {
      storedHashes = new HashMap<>();
    }

    // Recompute segment hashes
    Map<String, Map<String, UUID>> computedHashes = new HashMap<>();

    for (SegmentCommitInfo sci : infos) {
      String segName = sci.info.name;
      Map<String, Path> filePaths = new LinkedHashMap<>();

      for (String fileName : sci.files()) {
        // For main branch, files are in basePath directly
        // For other branches, check branch overlay first, then basePath
        Path filePath;
        if (isMainBranch) {
          filePath = basePath.resolve(fileName);
        } else {
          filePath = basePath.resolve("branches").resolve(branchName).resolve(fileName);
          if (!Files.exists(filePath)) {
            // Try base directory for shared segments
            filePath = basePath.resolve(fileName);
          }
        }

        if (Files.exists(filePath)) {
          filePaths.put(fileName, filePath);
        } else {
          errors.add("Segment file not found: " + fileName);
        }
      }

      if (!filePaths.isEmpty()) {
        try {
          Map<String, UUID> fileHashes = ContentHash.hashSegmentFiles(filePaths);
          computedHashes.put(segName, fileHashes);
        } catch (IOException e) {
          errors.add("Failed to hash segment " + segName + ": " + e.getMessage());
        }
      }
    }

    // Compare stored vs computed hashes
    for (Map.Entry<String, Map<String, UUID>> entry : storedHashes.entrySet()) {
      String segName = entry.getKey();
      Map<String, UUID> storedSegHashes = entry.getValue();
      Map<String, UUID> computedSegHashes = computedHashes.get(segName);

      if (computedSegHashes == null) {
        errors.add("Segment " + segName + " missing in current commit");
        continue;
      }

      for (Map.Entry<String, UUID> fileEntry : storedSegHashes.entrySet()) {
        String fileName = fileEntry.getKey();
        UUID storedHash = fileEntry.getValue();
        UUID computedHash = computedSegHashes.get(fileName);

        if (computedHash == null) {
          errors.add("File " + fileName + " in segment " + segName + " is missing");
        } else if (!storedHash.equals(computedHash)) {
          errors.add(
              "Hash mismatch for "
                  + fileName
                  + " in segment "
                  + segName
                  + ": expected "
                  + storedHash
                  + ", got "
                  + computedHash);
        }
      }
    }

    // RECOMPUTE THE ROOT AND COMPARE IT. Checking stored-against-computed
    // segment hashes alone is weaker than it looks, and the comparison above
    // iterates the STORED map: delete an entry from it and nothing notices, and
    // editing the recorded `content-hash` was likewise invisible — a merkle
    // claim that verified everything except the merkle root.
    //
    // Recomputing hash(parent-hash + every segment hash we just computed) and
    // comparing it to the recorded root closes both: a removed entry changes the
    // root, and so does an edited root.
    String recordedRoot = (String) metadata.get("content-hash");
    if (recordedRoot != null) {
      String parentStr = (String) metadata.get("parent-content-hash");
      UUID parentHash = parentStr == null ? null : UUID.fromString(parentStr);
      UUID recomputed = ContentHash.computeCommitHash(parentHash, computedHashes);
      if (!recordedRoot.equals(recomputed.toString())) {
        errors.add(
            "Merkle root mismatch: recorded " + recordedRoot + ", recomputed " + recomputed);
      }
      result.put("content-hash", recordedRoot);
      result.put("recomputed-content-hash", recomputed.toString());
    }

    result.put("valid", errors.isEmpty());
    result.put("errors", errors);
    return result;
  }

  @Override
  public void close() throws IOException {
    // try/finally: the Directory must be released even when the writer's
    // commit-on-close fails. Without it, a failing close left the Directory open
    // AND — for a store-backed one — the gc-guard's in-flight sequence never
    // closed, pinning every later collection at that instant for the life of the
    // process. That is exactly what the guard exists to prevent.
    try {
      // GIVE THE CLOSE-COMMIT AN IDENTITY. `commitOnClose` defaults true, so
      // close() flushes and commits whatever is buffered — but nothing set commit
      // data on that path, so the new commit point inherited the PREVIOUS one's
      // `scriptum.uuid`, timestamp, message and parents verbatim. Two different
      // index states then answered to one snapshot-id: `as-of` returned the older
      // of them, `history` listed the id twice, and the commit graph collapsed two
      // states into one node.
      //
      // Only when there is something to commit — `setCommitData` marks the
      // SegmentInfos changed, so doing it unconditionally would manufacture a
      // commit point on every close.
      if (writer.hasUncommittedChanges()) {
        lastCommitId = setCommitData("Closed " + branchName);
      }
      writer.close();
    } finally {
      directory.close();
    }
  }

  /**
   * Abandon every uncommitted change and close this writer without publishing a commit.
   *
   * <p>This is intentionally distinct from {@link #close()}, because Lucene's commit-on-close is
   * enabled and Scriptum relies on it for the ordinary lifecycle. A transaction or private index
   * generation needs the opposite guarantee: failure must not make buffered documents visible.
   *
   * <p>The supplied Directory is still Scriptum's responsibility. {@code IndexWriter.rollback()}
   * closes the writer but not that Directory, so release it in {@code finally}; for a
   * konserve-backed Directory this also releases any in-flight GC guard without flipping the
   * branch manifest.
   */
  public void rollback() throws IOException {
    try {
      writer.rollback();
    } finally {
      directory.close();
    }
  }

  @Override
  public String toString() {
    return "BranchIndexWriter("
        + branchName
        + ", docs="
        + numDocs()
        + ", base="
        + basePath
        + ")";
  }
}
