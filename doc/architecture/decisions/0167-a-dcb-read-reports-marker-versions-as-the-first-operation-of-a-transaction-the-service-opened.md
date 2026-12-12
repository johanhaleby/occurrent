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

When `firstOperationOfTransaction` is set and the store finds a transaction active on a replica set, the store reads
the marker documents, the consistency token, the position counter and the events in that transaction, and reports
versions from them. It doesn't open a session of its own and doesn't commit anything, and the transaction commits with
the options the executor uses. Without it, a read in a transaction reports no versions as today. Anywhere but a replica
set, `mongos` for example, the safety argument below for a read in the transaction doesn't hold, since it rests on how
a replica set reads a transaction. There the store reads with it in the read-only snapshot transaction of its own that
ADR 148 describes, on a second session, and reports versions from that. Nothing has run in the executor's transaction
yet, so that read misses none of its writes. The append still runs in the executor's transaction.

The blocking and the reactive `GenericDcbApplicationService` read and decide in the executor for every command, as in
0.34.0. With synchronous subscriptions they set `firstOperationOfTransaction` on a read that asks for versions when
`inTransactionTellingIfOpened` says the attempt opened its transaction, and `confirmsAppendBeforeSaving` alone when it
says the executor started the synchronization the attempt runs in. The read is the first thing the action does, and an
executor's conflict retry runs the action again in a new transaction, so the read is the first operation of each
attempt. A command whose executor joins a transaction the caller owns reads without `firstOperationOfTransaction` and
gets no versions, as today, and over a MongoDB store the service refuses it before the read, as the next section says. An executor on `PROPAGATION_REQUIRES_NEW` in the caller's transaction opens one of its
own, so its read gets it.

Nothing else sets either component. The `@Snapshot` view, the catch-up, the re-read of the written block and the read
inside `appendedVersions` don't.

### A Spring scope with synchronization and no transaction

A Spring executor on `PROPAGATION_SUPPORTS`, `PROPAGATION_NOT_SUPPORTED` or `PROPAGATION_NEVER` with no transaction of
the caller's opens no transaction, so the service doesn't set `firstOperationOfTransaction` there. Its
`TransactionTemplate` makes transaction synchronization active, though. The Spring MongoDB stores set
`SessionSynchronization.ALWAYS`, so a command through their template there binds a session with a transaction at the
session's default options. That transaction has no read concern `snapshot`, so a DCB read can't run in it, and it stays
bound until the synchronization ends.

The stores pass the session they checked directly to the driver for the commands in the transaction. This keeps
a DCB append and the caller's transactional `read`, `exists` and `count` on that session even if the template uses
`NEVER`. The reactive store checks the transaction when you subscribe. If the transaction is on another
resource and the store has no session bound yet, an append binds one as the template does on `ALWAYS`.

An override of `find` on the template doesn't see the query. The store runs the template's read listeners, converter
and after-conversion callbacks on the documents the driver returns. That lets an application upcast an event
without querying it again outside the transaction.

The stores keep the factory's client because it owns the transaction. At startup they check that `prepareCollection`
keeps the events, counter and markers on the same deployment under the same names. If a second client supplies
a collection, the stores compare its catalog entry with the factory's. The same names can occur on independent
replica sets, and a second client can also point to the same replica set.

A DCB append calls the driver's `insertMany` directly. An override of `insert`, a `BeforeSaveCallback` or a mapping
event listener such as an `AbstractMongoEventListener` doesn't see that insert.
The append computes the markers it increments from the types and tags of its events before it writes them. A callback
that changed a tag or a type would store an event that matches a boundary whose marker the append never advanced, so a
conditional append with a token read before it would pass the check. A callback that dropped a document would leave
the markers advanced for an event that was never stored. In 0.34.0 a DCB append went through `insert` on the store's
template, so its callbacks and listeners ran. A stream write still runs them.

An earlier version of this decision refused a template on `NEVER` by reading its private `sessionSynchronization`
field. A Spring class proxy of the template has that field `null` while its target is on `NEVER`, so the refusal let
such a template through and its writes ran outside the transaction.

Another earlier version ran those commands through the store's own template when the database it hands its commands
had the class of the one the factory binds to the checked session, so the template's entity callbacks applied to a
DCB append. A template on a factory that `withSession` already bound to another session hands out a database of the
same class, so the store ran its commands in that other session, and they stayed when the checked transaction rolled
back. That version also refused a synchronous dispatch over a template on `NEVER`, which the current version doesn't.

An earlier version of this decision had the Spring stores bind that session transaction on purpose, for a read with
`confirmsAppendBeforeSaving`, so the decider's append joined it and a failing handler undid the append. That was the
only thing undoing the append there, and the transaction it rested on can't hold a DCB read. It's replaced by the two
rules below.

#### The service refuses a synchronous dispatch it can't roll back

With synchronous subscriptions, the blocking and the reactive `GenericDcbApplicationService` over a MongoDB store
throw `IllegalStateException` before the read, unless the executor opened the transaction the attempt runs in. The
store also checks that a transaction is in force on its own database factory, that it isn't the one that was in force
there before the executor ran, and that it reads from the primary with read concern `snapshot`, and with write concern
`majority` through a `mongos`. The service asks the store for that earlier transaction before it calls the executor,
so an executor whose transaction manager is on another database factory, called in a transaction the caller opened
on the store's factory, is refused. Nothing is read, reserved or written when it refuses. The default retry strategy retries only `DcbAppendConditionNotFulfilledException`, so it doesn't run
the command again.

That refuses `noTransaction()`, a Spring executor on the three propagations above, an executor that joins a
transaction the caller opened, and a `NativeMongoTransactionExecutor` called with a `ClientSession` already bound. On
the blocking service a refusal in a transaction the executor joined takes the same path as a failure of the domain
function there, so it doesn't mark the caller's transaction rollback-only. On the reactive service the refusal reaches
the caller as an error and the caller's transaction can still commit, so a caller that handles the error and commits
stores nothing from the command. The check runs inside the service's retry, so a retry strategy that retries every
exception, such as `Retry.max(3)` on the reactive service, runs the service again after a refusal. Each attempt is refused
before the read, the domain function never runs, and the caller gets the refusal after the last attempt, on the
reactive service as the cause of a `RetryExhaustedException`.

The service asks the store through `DcbSynchronousDispatchTransaction`, one public interface in each DCB API module,
next to `DcbAppendConfirmation`. The native, the Spring and the reactor MongoDB stores implement it, with the check in
`DcbTokenProvenance`. `InMemoryEventStore` implements it and accepts every scope, as before. The service asks the store
object it was given, and with synchronous subscriptions it throws `IllegalStateException` before the read when that
object doesn't implement the interface. A decorator of a MongoDB store, for metrics or tracing, implements it and
forwards both methods to the store it wraps. One that doesn't is refused, where an earlier version of this decision let
it append and dispatch in any scope. `BlockingEventStoreOverReactive` in the reactor TCK forwards both methods to the
reactive store it wraps.

The Spring stores bind their own commands to that transaction themselves, as described above, whatever session
synchronization their template is set to. A synchronous handler's writes join the transaction only through a template
that follows it. A `MongoTemplate` or `ReactiveMongoTemplate` does on Spring's default, `ON_ACTUAL_TRANSACTION`, and on
`ALWAYS`. On `NEVER` a handler's write runs in no session and stays when the append rolls back. The service can't see
which template a handler writes through, so it doesn't refuse that.

#### The store binds nothing in a scope without a transaction

With synchronization active, no transaction and no session bound for the store's database factory, the Spring stores
run a DCB read, `exists` and `count` on a session of their own, and bind nothing. That holds with or without
`confirmsAppendBeforeSaving`, and a read that asks for versions reads them in a read-only transaction of its own, as
ADR 148 describes. The confirmation of an append reads with no session, as before.

When a session is already bound for the store's database factory, a read with
`confirmsAppendBeforeSaving` reads through the template in that session and reports no versions, or is refused after
saved versions, as inside a transaction. So does a read without it once a Spring store on the same database factory has
written in that session, which the store records against the bound session. A read on a session of its own wouldn't
see those writes, and an append checked against its token could fail its condition on them. A read without the mark in
a bound session the store hasn't written in reads in a transaction of its own, as ADR 148 describes. An append that
then joins the session checks its condition at the session's snapshot, which is older than the read's when another
writer committed in between. The condition then fails, where a read in the session would have led to a write conflict
instead. That rests on nothing else writing event or marker documents through the template in that session.

The Spring stores retry a write only in a transaction they own. A session bound for their database factory counts as
one they don't, so a write in it that conflicts fails at once instead of being retried in the transaction the
conflict aborted.

### Why the versions are safe to save

1. **No write of the transaction is counted.** The read is the transaction's first operation, so its snapshot holds no
   increment the transaction itself made. What it reports comes from other transactions only.
2. **The read is one point in time.** On a replica set WiredTiger reads every operation of a transaction from one
   snapshot, taken at its first operation, so the marker documents, the token, the counter and the events describe the
   same state. The store's own read-only transaction reads at `snapshot`, where MongoDB promises that. At `local`, which
   the executor's transaction can use, the documentation says only that reads might come from one snapshot. If an event
   newer than the markers did reach the read, it matches the criteria and so shares a query marker with it. The append
   increments every query marker, so its write conflicts with that event's increment and the attempt aborts.
3. **The decider saves only at an append's versions, after confirming the append at majority.** It saves at the
   versions the append reported, which come from a read inside the append's transaction after the append's own writes.
   ADR 148 already accepts that, because the decider reads its append back at read concern majority outside any session
   before it saves, and skips the save when the append isn't there. A read in the same transaction, before the append,
   adds no state the append's own read of its versions didn't already have.
4. **A snapshot that wasn't majority-committed can't be saved.** The executor's transaction can read at read concern
   `local`, so its snapshot may hold a write that a failover rolls back. The append commits later in the same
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

Anywhere but a replica set the read runs in the store's own read-only transaction at `snapshot`, committed at majority,
so ADR 148's argument covers there what points 2 and 4 cover on a replica set. Point 3 doesn't hold there, since the
read and the append run in different transactions. An event committed between them moves a query marker, and there the
append's condition refuses when any query marker moved since the read (ADR 149), so the append fails and nothing is saved.

Point 2 rests on how WiredTiger reads a transaction, and on the write conflict when that fails, and point 4 on MongoDB
aborting open transactions on a stepdown, which its documentation says for `rs.stepDown`, and replicating the oplog in
order. Neither is tested here. Point 3 is the argument ADR 148 already relies on.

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
  test opens. It reports versions, an append in the transaction rolls back with it, and the read's snapshot transaction
  runs on a session other than the transaction's. The Spring stores' sharded-cluster tests also cover a read with
  `confirmsAppendBeforeSaving` in the scope with synchronization and no transaction. It reports versions and binds
  nothing, and an append after it stays when the scope throws, since the append ran in the store's own transaction.
- Each Spring store gets tests for the scope with synchronization and no transaction. A read with
  `confirmsAppendBeforeSaving` reports versions with nothing bound to the synchronization after it, and an append after it
  in the scope stays when the scope throws. A read without it reports versions too, and the append commits on its own.
  A read without versions, `exists` and `count` bind nothing either. Once a plain template command has bound a session
  in the scope, a second read with the mark, after an append in that session, reports no versions, and an append with
  its token succeeds.
- `SnapshotDcbDeciderInCallerTransactionTest` and its reactive twin cover the caller's scopes. An executor that joins or
  suspends the caller's transaction, or one on `PROPAGATION_SUPPORTS`, `PROPAGATION_NOT_SUPPORTED` or
  `PROPAGATION_NEVER` in a caller's scope without a transaction, is refused before the read, and the caller's
  transaction commits after it handles the refusal. An executor that opens a transaction of its own stores the event and
  saves the snapshot with the read in that transaction.
- The refusal has tests on both stacks. `MongoBackedFailureAfterWriteTest` and
  `ReactiveGenericDcbApplicationServiceSynchronousSubscriptionsTest` refuse an executor that opens no transaction, and
  `NativeMongoTransactionExecutorTest` refuses a session the caller bound. The executor tests over a Spring MongoDB store
  refuse `PROPAGATION_NOT_SUPPORTED`, an executor that joins a caller's scope without a transaction and, on the reactive
  stack, an executor that joins a transaction the caller opened under `Retry.max(3)`. Each asserts that the domain
  function didn't run and that the boundary is empty. In a caller's scope without a transaction, an executor that opens the
  transaction decides again after a concurrent append and stores both events once.
- An executor whose transaction manager is on a second database factory, called in a transaction of the store's manager
  that the caller opened, is refused on both Spring stacks. `FailureAfterWriteOverNativeMongoEventStoreTest` refuses an
  executor that reports a transaction it opened on another resource while the caller's session is bound. In these the
  handler throws if it runs, but neither it nor the domain function runs, the caller catches the refusal and commits,
  and the boundary stays empty. On a template set back to `SessionSynchronization.NEVER`, a handler that throws runs
  once on both Spring stacks and the append rolls back with it.
- `SpringMongoEventStoreDcbTransactionIdentityTest` and its reactive twin run a read and a conditional append on a
  `NEVER` template in a caller's transaction that rolls back, and on a class proxy of the template whose target is on
  `NEVER`. The read sees the transaction's own event and nothing survives the rollback. The reactive test also builds
  both append overloads on `ALWAYS` and subscribes them on `NEVER`.
- The same two classes build a store on a template over a factory that `withSession` bound to a session A, set to
  `NEVER`, with a transaction manager on that factory whose transaction runs in a session B. A read, a conditional and
  an unconditional append in that transaction leave no event and no marker increment after it rolls back. A
  `BeforeSaveCallback`, and on the reactive store a `ReactiveBeforeSaveCallback`, that adds a field doesn't add it to the
  event an unconditional or a conditional DCB append stores, and does add it to the event a stream write stores. An
  `AbstractMongoEventListener` that adds a field in `onBeforeSave` gives the same result. On the reactive store an append of two
  events through a callback that completes empty stores both and reports two.
- `SnapshotDcbDeciderApplicationServiceTest` and `ReactiveSnapshotDcbDeciderCriteriaTest` each have a control over
  `InMemoryEventStore`, where a synchronous subscription gets the event with no transaction.
- `SynchronousSubscriptionsOverAStoreThatDoesNotForwardTheTransactionCheckTest` and its reactive twin wrap a Spring
  MongoDB store in a decorator that doesn't implement `DcbSynchronousDispatchTransaction`. The service refuses before
  the decorator sees a read, and the boundary stays empty. In
  `SynchronousSubscriptionsOverAStoreThatForwardsTheTransactionCheckTest` and its reactive twin the decorator forwards
  both methods, a handler throws, and the append rolls back with it.
- `SpringMongoEventStoreDcbTransactionIdentityTest` and its reactive twin refuse a read on a template over a factory
  that `withSession` bound to a session with a transaction started outside Spring. With no transaction on that session
  the read succeeds, and a conditional append with its token outside a transaction succeeds.
- One test per gap over a Spring MongoDB store, for a snapshot decider. On the blocking stack a write of the domain
  function rolls back. On both stacks a transient read failure gets the executor's retry and the command succeeds. The
  reactive service's domain function is synchronous, so the first gap has no reactive test.

## Consequences

- A snapshot decider on a service with synchronous subscriptions reads and decides in the executor's transaction, as a
  plain command does. It saves snapshots when the executor opened that transaction.
- Over a MongoDB store, a service with synchronous subscriptions on `noTransaction()`, on a Spring executor that opens
  no transaction, or on an executor that joins the caller's transaction fails before it reads, where 0.34.0 appended
  and dispatched. So does one whose transaction can't hold a DCB read. The upgrade guide says what to configure.
- In a Spring scope with synchronization and no transaction, a DCB read, `exists` and `count` on a Spring store leave no
  session transaction bound to that scope.
- On a sharded cluster such a read runs in a read-only transaction of the store's own beside the executor's
  transaction, so a command whose read the service marks uses a second session there.
- On a replica set the versions of such a read come from the executor's transaction, not from a read-only transaction committed at
  majority. The bound `markerVersionsCommitTimeout` doesn't apply to it. Whether the save is safe now rests on the
  confirmation, as the save after an append always did.
- Without synchronous subscriptions nothing changes in a caller's transaction, and #1307 stays open.
- `DcbReadOptions` has two public components a caller of the store can set wrongly. The javadoc states their contract.
  The confirmation catches a decider's read in a transaction it only joined, and not one in a transaction that committed a DCB write before the read, or a caller that saves at the versions without a
  confirmation.
- `allowsReadBeforeTransaction()` is gone before it shipped, and the paragraphs of ADR 148 and the changelog about the
  read before the executor are replaced.
