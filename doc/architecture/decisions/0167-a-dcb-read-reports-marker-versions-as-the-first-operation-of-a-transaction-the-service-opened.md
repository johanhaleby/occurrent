# 167. A DCB read reports marker versions as the first operation of a transaction the service opened

Date: 2026-11-06

## Status

Accepted. Amends [ADR 148](0148-dcb-snapshots-resume-from-marker-versions-not-positions.md), which hasn't shipped in a
release, so its section on the read before the executor's transaction points here.

## Context

[ADR 148](0148-dcb-snapshots-resume-from-marker-versions-not-positions.md) lets a DCB read report marker versions, and a
snapshot decider saves at them. A Mongo store reports none when the read runs in a transaction. The Spring store checks
`isActualTransactionActive()`, the native store checks the `ClientSession` bound on the thread, and the reactor store
checks the transaction context of the subscriber. Inside one, a read after saved versions throws
`DcbSnapshotInvalidException`, and a read without a base reports no versions.

The store refuses because it can't tell what ran in the transaction before the read. A read in a transaction sees that
transaction's own uncommitted writes. Versions that count an increment the transaction later aborts are handed out
again to other events, and a snapshot saved at them skips those events. ADR 148 shows that sequence for a caller's
transaction that aborts after the decider saved. The `@Snapshot` view saves at the versions of its read with no append
of its own, and a read in the dispatch transaction of a synchronous subscription would count the events that
transaction just appended.

So a `GenericDcbApplicationService` with synchronous subscriptions reads and decides before its executor's transaction
when the command asks for marker versions, which a snapshot decider's always does. That has three costs a plain command
no longer pays:

- A write the domain function makes before it throws stays stored, since no transaction holds it.
- A transient failure of the read doesn't get the executor's retry.
- On an executor that opens no transaction, a handler that fails doesn't undo the append.

A transaction the service's executor just opened has had nothing run in it when the service reads. That is the case
this decision handles. A transaction the caller owns stays a known limitation, tracked in
[#1307](https://github.com/johanhaleby/occurrent/issues/1307).

## Decision

### The service tells the store

`DcbReadOptions` gets two more components, and both imply that the read asks for versions.

- `confirmsAppendBeforeSaving`, set with `confirmingAppendBeforeSaving()`. The caller saves no snapshot at the versions
  this read reports, and saves at an append's versions only after `DcbAppendConfirmation` confirms that append. A
  snapshot decider does that, as ADR 148 describes. The `@Snapshot` view saves at the versions of its read, so it
  doesn't set this.
- `firstOperationOfTransaction`, set with `asFirstOperationOfTransaction()`. The caller opened the transaction the
  read runs in and nothing has run in that transaction yet. It implies `confirmsAppendBeforeSaving`, since the safety
  argument below rests on the confirmation too.

When `firstOperationOfTransaction` is set and the store finds a transaction active, the store reads the marker
documents, the consistency token, the position counter and the events in that transaction, and reports versions from
them. It doesn't open a session of its own and doesn't commit anything, and the transaction commits with the options
the executor uses. `SpringMongoEventStore` and `ReactorMongoEventStore` do that on every deployment, `mongos` included.
`MongoEventStore` does it on a replica set.

Through `mongos`, `MongoEventStore` reads with the option in the read-only snapshot transaction of its own that ADR 148
describes, on a second session, and reports versions from that. Nothing has run in the executor's transaction yet, so
that read misses none of its writes. The append still runs in the executor's transaction.

Without the option, a read in a transaction reports no versions as today.

Each store refuses a DCB read for a decision in a transaction that can't read at one point in time, with an
`IllegalStateException`. That transaction needs primary read preference and `snapshot` read concern, plus majority
write concern through `mongos`. The refusal holds with or without `firstOperationOfTransaction`, and on a session
`MongoEventStore` reads beside the transaction too. `NativeMongoTransactionExecutor` and the transaction managers of
the Spring Boot starters open their transactions with those options by default.

The blocking and the reactive `GenericDcbApplicationService` read and decide in the executor for every command, as in
0.34.0. With synchronous subscriptions they set `firstOperationOfTransaction` on a read that asks for versions when
`inTransactionTellingIfOpened` says the attempt opened its transaction, and `confirmsAppendBeforeSaving` alone when it
says the executor started the synchronization the attempt runs in. The read is the first thing the action does, and an
executor's conflict retry runs the action again in a new transaction, so the read is the first operation of each
attempt. A command whose executor joins a transaction the caller owns reads without `firstOperationOfTransaction` and
gets no versions, as today. An executor on `PROPAGATION_REQUIRES_NEW` in the caller's transaction opens one of its
own, so its read gets it.

Nothing else sets either component. The `@Snapshot` view, the catch-up, the re-read of the written block and the read
inside `appendedVersions` don't.

### A Spring scope with synchronization and no transaction

A Spring executor on `PROPAGATION_SUPPORTS`, `PROPAGATION_NOT_SUPPORTED` or `PROPAGATION_NEVER` with no transaction of
the caller's opens no transaction, so the service doesn't set `firstOperationOfTransaction` there. Its
`TransactionTemplate` makes transaction synchronization active, though. The Spring MongoDB stores set
`SessionSynchronization.ALWAYS`, so a read through their template there binds a session with a transaction to the
synchronization. An append in the same synchronization joins it, and the synchronization commits or rolls it back
when the executor returns. A plain command has read that way since 0.34.0, so a failing handler undoes its append.

`SpringMongoEventStore` binds a snapshot transaction to the synchronization for a read when synchronization is
active, no transaction is, no session is bound for the store's database factory yet, and the read sets
`confirmsAppendBeforeSaving` or asks for no versions. `bindSnapshotToSynchronization` binds the session through
`MongoDatabaseUtils`. Before the session's first command it restarts the session's transaction with primary read
preference, `snapshot` read concern and majority write concern, unless Spring's options already read at one point in
time as the refusal above defines it. That happens on every deployment, a sharded cluster included. The read is the first
operation of that transaction, and it reports versions from it. An append in the scope joins the transaction, so a
failing handler undoes the append.

An executor that opened a transaction is a different case. A transaction is active there, so the store doesn't bind
a snapshot transaction, and the service marks the read `firstOperationOfTransaction` in the executor's transaction.

`ReactorMongoEventStore` binds no session in this scope. A read with `confirmsAppendBeforeSaving` there reads in a
transaction of its own and reports versions, and the store refuses a direct append while synchronization is active
and no transaction is.

When a session is already bound, for example by an earlier read in the same scope, a DCB read through the template
runs in that session, with or without `confirmsAppendBeforeSaving`. Unless it is marked `firstOperationOfTransaction`,
it reports no versions there, and a read after saved versions is refused, as inside a transaction. Until [#1681](https://github.com/johanhaleby/occurrent/pull/1681) a read
without the mark in a bound session the store hadn't written in ran in a transaction of its own, on a newer snapshot
than the session's, and an append that joined the session could then fail its condition where the real cause was a
write conflict ([#1466](https://github.com/johanhaleby/occurrent/issues/1466)).

The read and an append that joins the session now use the same snapshot. When another writer appends on the same tag
between them, the append's check finds the markers the read saw, and its increment of the shared marker fails with a
MongoDB write conflict that has the `TransientTransactionError` label. A token that is older than the matching append,
for example one from a read before the scope, still fails the condition with `DcbAppendConditionNotFulfilledException`.

With no session bound yet, a read that asks for versions without `confirmsAppendBeforeSaving` takes ADR 148's path in
that scope and binds nothing. That covers the `@Snapshot` view and a read of the caller's in a method on
`PROPAGATION_SUPPORTS`. Their versions come from a read-only transaction committed at majority, and they may save at
them. Where such a read gets no versions instead, for example after its own transaction fails, it reads on a session
of its own and binds nothing either. Versions from the bound snapshot transaction come from a transaction that hasn't
committed when the read returns.

In a scope of the caller's with no transaction, an executor that opens none takes part in that scope's
synchronization and doesn't start it, so the service doesn't mark the read. A session the read bound there would
stay bound until the caller's scope ends, after `execute` has returned.

On `SpringMongoEventStore` with no session bound for the store's database factory, a decider there reads in a
transaction of the store's own, as ADR 148 describes. Its append runs in a transaction of the store's own too, which the
store retries on a conflict, and doesn't join the caller's scope. With a session bound there, the decider reads in that
session and gets no versions, and its append joins that session.

`ReactorMongoEventStore` refuses the decider's append there, as it refuses any direct append while synchronization is
active and no transaction is.

The Spring stores retry a write only in a transaction they own. A session bound for their database factory counts as
one they don't, so a write in it that conflicts fails at once instead of being retried in the transaction the
conflict aborted.

### Why the versions are safe to save

1. **No write of the transaction is counted.** The read is the transaction's first operation, so its snapshot holds no
   increment the transaction itself made. What it reports comes from other transactions only.
2. **The read is one point in time.** The store reads in a transaction at `snapshot` read concern with primary read
   preference, plus majority write concern through `mongos`, and refuses any other transaction. MongoDB reads every
   operation of such a transaction from one snapshot, so the marker documents, the token, the counter and the events
   describe the same state.
3. **The decider saves only at an append's versions, after confirming the append at majority.** It saves at the
   versions the append reported, which come from a read inside the append's transaction after the append's own writes.
   ADR 148 already accepts that, because the decider reads its append back at read concern majority outside any session
   before it saves, and skips the save when the append isn't there. A read in the same transaction, before the append,
   adds no state the append's own read of its versions didn't already have.
4. **A snapshot that wasn't majority-committed can't be saved.** On a replica set the store accepts the executor's
   transaction at any write concern, and MongoDB promises a majority-committed snapshot only to a transaction that
   commits at majority. So its snapshot may hold a write that a failover rolls back. The append commits later in the same
   transaction. MongoDB aborts a transaction that is open when its primary steps down, so the snapshot and the commit
   come from one primary's oplog, and the commit's entry is after the snapshot's point. When the confirmation finds the
   append at majority, every entry up to its commit is majority-committed, the snapshot's point included. When it
   doesn't, nothing is saved.
5. **What the safety needs is no DCB write of this transaction before the read.** The read being the first operation
   gives that, and so does an executor that does no work of its own in the transaction before the action. The positions
   of a DCB write are reserved outside the transaction, so a read after such a write sees a counter below them, misses
   its events and counts its marker increments. An executor that reports opening a transaction it joined is caught, since the
   append in that transaction isn't committed when `execute` returns, so the confirmation doesn't find it and the
   decider skips the save. An executor that opens the transaction, appends to the boundary before the action and
   commits before `execute` returns is not caught, and the snapshot skips that append's events. The Spring executors
   and `NativeMongoTransactionExecutor` run nothing before the action.

Through `mongos`, `SpringMongoEventStore` and `ReactorMongoEventStore` read in the executor's transaction, which
commits at majority there. Points 1 to 3 hold as on a replica set. Point 4 isn't needed, since MongoDB promises a
majority-committed snapshot to a transaction that commits at majority.

Through `mongos`, `MongoEventStore` reads in its own read-only transaction at `snapshot`, committed at majority, so
ADR 148's argument covers there what points 2 and 4 cover on a replica set. Point 3 doesn't hold there, since the read
and the append run in different transactions. An event committed between them moves a query marker, and there the
append's condition refuses when any query marker moved since the read (ADR 149), so the append fails and nothing is saved.

Point 2 rests on MongoDB's promise for `snapshot` read concern in a transaction, and point 4 on MongoDB aborting open
transactions on a stepdown, which its documentation says for `rs.stepDown`, and replicating the oplog in order. Neither
is tested here. Point 3 is the argument ADR 148 already relies on.

### The read before the executor goes

With the store reporting versions in a transaction the service opened, nothing needs the read before the executor.
`allowsReadBeforeTransaction()` on `TransactionExecutor` and `ReactiveTransactionExecutor`, which isn't in 0.34.0, is
removed with its overrides in `noTransaction()`, `NativeMongoTransactionExecutor`, `SpringTransactionExecutor` and
`SpringReactiveTransactionExecutor`. The catch in the blocking service's action keeps its role from ADR 148 for a
transaction the executor joined.

### Tests

- `DcbReadOptionsTest` covers what sets each component, that `firstOperationOfTransaction` implies
  `confirmsAppendBeforeSaving`, that the withers keep them, and that each is refused without what it needs.
- The marker-version test of the native, the Spring and the reactor MongoDB store gets a read with
  `firstOperationOfTransaction` as the first operation of a transaction the test opens. It reports versions, and a read
  after them returns only the newer events.
- Each of those stores gets a test that this read runs in the transaction. The test appends in a transaction it opens
  and then reads with the option, and the versions count the append's marker increment, which a read on a session of
  the store's own doesn't see. That breaks the option's contract on purpose.
- The sharded-cluster test of each of those stores gets a read with `firstOperationOfTransaction` in a transaction the
  test opens. It reports versions, and an append in the transaction rolls back with it. In `MongoEventStore` the read's
  snapshot transaction runs on a session other than the transaction's. In the Spring stores every `snapshot` read runs
  on the session of the test's transaction. The Spring stores' sharded-cluster tests also cover a read with
  `confirmsAppendBeforeSaving` in the scope with synchronization and no transaction. In `SpringMongoEventStore` it
  binds a session and reads in the snapshot transaction Spring rolls back, and an append after it is gone when the
  scope throws. In `ReactorMongoEventStore` it binds nothing and reports versions, and a direct append after it is
  refused.
- `SpringMongoEventStore` gets tests for the scope with synchronization and no transaction. A read with
  `confirmsAppendBeforeSaving` reports versions, and an append after it in the scope is gone when the scope throws. A
  read without it reports versions too, and the append stays. A second read with it, after an append in the scope, reports
  no versions, and an append with its token succeeds.
- `ReactorMongoEventStore` gets a test that a read with `confirmsAppendBeforeSaving` in that scope registers no
  synchronization, and one that a transaction with required propagation inside the scope can read and append.
- `SnapshotDcbDeciderInCallerTransactionTest` and its reactive twin keep the caller's transaction cases. Their case where
  the executor owns the transaction asserts the snapshot is saved with the read in the transaction.
- One test per gap over a Spring MongoDB store, for a snapshot decider. On the blocking stack a write of the domain
  function rolls back. On both stacks a transient read failure gets the executor's retry and the snapshot is saved, and
  a failing handler on `PROPAGATION_NOT_SUPPORTED` undoes the append. The reactive service's domain function is
  synchronous, so the first gap has no reactive test.

## Consequences

- A snapshot decider on a service with synchronous subscriptions reads and decides in the executor's transaction, as a
  plain command does. It still saves snapshots when the executor opened that transaction, and on a Spring executor that
  opens none outside a scope of the caller's.
- In a scope of the caller's with no transaction, on an executor that opens none, with no session bound, a snapshot
  decider on `SpringMongoEventStore` reads in a transaction of the store's own and its append doesn't join the caller's
  scope. With a session bound there, it reads in that session and gets no versions, and its append joins that session.
  On `ReactorMongoEventStore` the decider's append in that scope is refused.
- Through `mongos`, `MongoEventStore` runs such a read in a read-only transaction of its own beside the executor's
  transaction, so a command whose read the service marks uses a second session there. The Spring stores run it in the
  executor's transaction.
- Where the read runs in the executor's transaction, its versions come from that transaction, not from a read-only
  transaction committed at majority. The bound `markerVersionsCommitTimeout` doesn't apply to it. Whether the save is safe now rests on the
  confirmation, as the save after an append always did.
- In a caller's transaction nothing changes, and #1307 stays open.
- `DcbReadOptions` has two public components a caller of the store can set wrongly. The javadoc states their contract.
  The confirmation catches a decider's read in a transaction it only joined, and not one in a transaction that committed a DCB write before the read, or a caller that saves at the versions without a
  confirmation.
- `allowsReadBeforeTransaction()` is gone before it shipped, and the paragraphs of ADR 148 and the changelog about the
  read before the executor are replaced.
