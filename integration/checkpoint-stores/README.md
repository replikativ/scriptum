# Scriptum checkpoint ownership on Konserve LMDB and JDBC

Use JDK 25 and Clojure CLI. Run either backend independently from this directory.

* `bash run.sh lmdb` requires native LMDB installed.
* `bash run.sh h2` uses a local H2 database with synchronous writes. The generic Konserve JDBC store uses a separate local Lucene workspace.

Use a disposable local filesystem supporting directory sync and file locks. The test creates its own temporary directory. The probes inherit Scriptum’s Konserve dependency.

Three separate JVMs exercise the same public checkpoint API on either backend. The first writes A, edits it twice to obtain B and C, retains C independently and creates a sibling from A. It releases the direct holds and pauses inside another private write. The second process must be refused while the first is still alive. The writer then exits abruptly. The third process rejects a mismatched store ID, opens with the right identity and checks that the interrupted reservation is gone. Collection must retain A, B and C and remove the sibling. Releasing the hold on C allows reclamation of B and C. A remains readable.

The test covers process termination with a known local owner and a surviving workspace. It does not simulate power loss, multiple hosts or a damaged disk. The seed is immutable. No publication is attempted. The LMDB profile uses 0.1.26. Creation requires an absent path, including when an existing directory is empty. Run `bash worlds.sh lmdb` for the refusal and two-handoff checks. Konserve LMDB 0.1.19 buffers a binary value in memory during upload. Large Lucene segments need a separate memory and throughput evaluation.
