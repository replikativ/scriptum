# Private Scriptum worlds

Use an exclusively managed Scriptum checkpoint owner and an opt-in
`scriptum.yggdrasil.checkpoints` system on Yggdrasil 0.5.74. Keep the
ordinary adapter and existing format 3 stores unchanged. The new system
can use a dedicated format 4 index created by Scriptum 0.1.37. It has
one immutable canonical seed. The host must preserve the existing owner
contract, including the local workspace, exclusive access across machines
and absence of delayed writes from earlier owners.

## Authority and identity

Persist the enrollment, store configuration and an independent random
authority UUID before dispatch. One host controls that authority and
serializes handoff across process death. Use one live provider per owner.
The physical checkpoint identity includes the store incarnation and seed
scope. Authority is a cleanup responsibility, never a second physical
identity. The UUID is a correlation identifier, not an access credential.
Keep native handles and store credentials out of portable descriptors.

The host persists each session identity before giving it work and uses
fresh, never-reused root names. Spindel generates names from a fresh
process session and a counter. Only release names issued by the host,
after use has ended. A definite collision grants no cleanup rights, even
between two requests from the same authority. A live name can never
be replaced. Without the never-reuse rule a name-only release cannot
distinguish two lifetimes. The store need not keep tombstones forever.

## Durable state machine

Under the owner monitor each transition replaces one Konserve inventory
record. Each managed root stores the authority UUID, operation, exact base
and native attempt UUID together with its status and snapshot. The
durable reservation itself is the write intent. There is no second
ledger to update after a native write returns.

| Operation | Before | After | Failure or lost acknowledgment |
|---|---|---|---|
| Reserve edit | absent, base protected | writing at base | Reopen drains the workspace before dropping the reservation. |
| Finish edit | writing | held at sealed child, same claim | Reopen keeps a held child even when no caller received its ID. |
| Retain | absent, version protected | held at version with new attempt | Recover the claim with the same host authority. |
| Release | matching host claim for never-reused names, or native attempt UUID | absent | Retry is harmless. Reject foreign or unclaimed native roots. |
| Collect | no incomplete attempts | every held ancestor and segment remains | Check reachability under exclusive ownership before sweeping. |

An edit callback executes at most once per invocation. A callback failure
cannot impersonate a reservation collision. Do not replay its side effects
after an uncertain return. Native roots without claims keep their existing
semantics. Validate claims before cleanup. A read, retain or edit may
address a protected ancestor. An unrelated released sibling is unavailable.
The owner closes the scoped reader when its callback returns. A saved
descriptor confers no retention.

### Repeated reads of a review basis

During exclusive ownership, `with-snapshot` remembers the last indirect
ancestor it found and the exact set of held tips, including the seed.
A repeat read at the same tips checks the requested snapshot metadata and
blob presence again. It skips checking unrelated records on the way to
that ancestor. This relies on immutable history remaining stable under
the owner. Damage elsewhere may first be observed on a later traversal.

The owner drops this evidence before a write or administrative operation,
on failure and on close. It holds no reader or additional retention claim.
An inclusion query, a new hold, an edit, recovery and collection always
perform their own checks. The first indirect read still walks all held
histories. A direct read of a held tip needs no ancestry check.

## Recovering a review

1. Record the session before use. Persist the full approved checkpoint
   cut, including the review basis, before allowing dependent actions.
   Application decisions and permissions belong to the host.
2. After confirming the prior process has stopped, reopen the original
   owner and rebind the saved authority. Inspect its claims. A name prefix,
   a snapshot address or an unclaimed native root cannot authorize deletion.
3. Register the store again and use Spindel's private restoration operation
   with the saved begin and review basis. Check the physical identity and
   lineage, reject an unrelated basis, and acquire new protection before
   releasing any old session. Reconcile missing application decisions
   separately. Leave uncertain work protected.
4. Persist the replacement review before retiring the old one. Only then
   remove settled sessions and collect. A crash between handoff and release
   may leave both sets of holds. Repetition must preserve the result.

The ancestry predicate supports private restoration. All canonical moves
are refused. No distributed transaction, coordinated external sweep, or
power-loss guarantee is implied. The executable model covers authority,
attempt matching, restart and handover. Integration tests must check actual
payloads, the three-reader preparation callback and cleanup on failures.

## Collection compatibility

Use `scriptum.checkpoints/collect!` under the exclusive owner. The private
adapter does not participate in coordinated sweeps. The older
`scriptum.yggdrasil` adapter interprets sweep arguments as deletion
candidates under Yggdrasil 0.2.14. Scriptum refuses direct sweeps under the
retention protocol, including 0.4.65 which predates the coordinated guard
in 0.5.74. Unknown protocol declarations disable legacy collection.

The owner holds its lock through the end of a sweep even when the
waiting thread is interrupted. Konserve 0.9.428 and 0.9.429 can otherwise
return while a deletion is still pending. Scriptum permits only one
outstanding individual delete at a time and waits before propagating
interruption. Native batch operations remain available. A reported failure
can follow partial deletion of unprotected data. Retry collection after
revalidating the inventory.
