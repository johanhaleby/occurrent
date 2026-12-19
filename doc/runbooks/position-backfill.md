# Runbook: backfilling `position` onto an existing MongoDB event store

## Who this is for

Anyone upgrading an existing Occurrent MongoDB event store deployment to a version where stream position is on.
Stream position is optional but on by default, and this only matters for a deployment that already has events in
its collection. A store with no events, or a brand-new deployment, needs no backfill.

A collection that was backfilled by Occurrent 0.34.0 or earlier needs a check of its own, described in
[A collection backfilled before 0.35.0](#a-collection-backfilled-before-0350).

## Read this before you start

**If this application ever called `EventStoreOperations.updateEvent` while running Occurrent 0.33.0 or earlier, read
[the `updateEvent` repair runbook](update-event-repair.md) first.** That defect could drop an event's position
entirely, and an event with no position is exactly what the backfill below looks for.

The backfill cannot tell those two apart. An event written before position existed and an event whose position
`updateEvent` dropped both have no `position` field, so the backfill positions the second one too.

The position it hands out comes from a block it reserves as it goes, so it sits above everything assigned before that
block and bears no relation to where the event belongs. The event is read as having happened around whenever the
backfill reached it, and nothing afterwards distinguishes it from an event that was positioned correctly.

The repair runbook has the queries for the damage that can be detected. For the events nothing can detect, it tells
you to decide from your own records which ones predate position. That is also where your store's own startup messages
point when they warn about events without a position.

Do this before step 1 below, not after step 3. By step 3 the positions are assigned.

## Why this is needed

`position` is a global, monotonically increasing integer on every event. It replaces the wall-clock/`$natural`
based catch-up reconciliation with a range-based one that is immune to clock skew, and it lets stream and DCB
consumers reconcile on one ordering axis. Events written before position existed have no `position` field. Until
they are backfilled, they are invisible to position-ordered reads and to position-based catch-up.

The backfill tool performs step 3 below. It lives at `eventstore/migration/position-backfill` (artifact
`org.occurrent:occurrent-eventstore-mongodb-position-backfill`) and reuses the store's own position document mapper
and counter contract, so the schema it writes is exactly what a live store writes. The other steps (create the index,
stop the application, verify, deploy) are things you do around the tool, not things the tool does.

## The rule: the application stays stopped until step 4 passes

Stop every instance of the application before the backfill, and start the version that writes position only after
step 4 passes. Both the code that reads by position and the code that writes events have to be stopped.

While an event has no `position`, every read by position skips it. A consumer that runs in that state can also
checkpoint above the events the backfill has not written yet. The backfill reserves a block of positions, a live write
then takes the next position, and the consumer saves its checkpoint at that live position before the backfill has
written the block. It resumes above the block and never reads those events, even after step 4 passes.

These read by position:

- Every catch-up subscription model on a store that writes position: `CatchupSubscriptionModel`,
  `ReactorCatchupSubscriptionModel`, `StreamCatchupSubscriptionModel`, `ReactorStreamCatchupSubscriptionModel`, and the
  DCB catch-up models they use when the store has the DCB capability. The stream models replay by position as soon as
  the store writes position, not when the backfill is done.
- Every DCB projection, such as `DcbProjectionRunner`, which replays through a catch-up capable subscription model.
- Every DCB command handler, such as `GenericDcbApplicationService`. It reads history by position before it decides, so
  it decides on history without the unpositioned events.

A write made by the version that writes position, before the backfill is done, can put its stream out of order. The backfill takes its positions from
the same counter as the store, so an event written while the backfill runs gets a lower position than older events of
its stream that the backfill reaches later. A replay by position then delivers version 2 of that stream before
version 1.

`run()` puts such a stream back in order before it returns, see step 3. Keep the writers stopped anyway, so the check
in step 4 runs over a collection that nothing changes while it runs.

A store with the DCB capability enforces part of this at startup. It refuses to start while an event has no
`position`. A STREAM-only store only warns, so nothing enforces the rule there and the operator has to.

`requireBackfilledPosition(false)` starts a DCB store over unpositioned events anyway. Use it only if you have checked
that nothing in the list above runs until step 4 passes. If something does run, it skips those events, a DCB command
decides on history that lacks them, and a consumer that ran has to be rebuilt, see
[When a consumer has to be rebuilt](#when-a-consumer-has-to-be-rebuilt).

## The safe upgrade sequence

Do these steps in order. Running anything before step 4 passes can leave events invisible to position-ordered reads,
a consumer checkpointed past them, or a stream out of order until `run()` finishes. It does not lose or corrupt any
event data.

### 1. Create the position index

Before you start the version that writes position, create an index on the `position` field of the event collection.
On MongoDB Atlas (or any replica set), build this as a rolling index so it does not block writes:

```javascript
db.events.createIndex({ position: 1 }, { background: true })
```

Do this first so the backfill's own scans and the new version's queries have the index available from the start.

### 2. Stop the application

Stop every instance of the application that reads or writes this collection, whichever Occurrent version it runs.
Nothing may read or write the collection again until step 4 passes.

### 3. Run the backfill

This is the step that cannot be undone. If you skipped "Read this before you start" and this application ever called
`updateEvent` on Occurrent 0.33.0 or earlier, go back to it now.

Run the throttled, resumable, idempotent backfill against the same collection:

```java
PositionBackfill backfill = new PositionBackfill(mongoClient, "my-database", "events", PositionBackfillOptions.defaults());
PositionBackfillResult result = backfill.run();
```

Properties of this step:

- **Ordering.** Events get their positions in `_id` order. That can differ from stream version order, since the
  MongoDB driver generates `_id` on the client, so two instances that write consecutive versions of one stream within
  the same second can give version 2 the smaller `_id`.
- **Stream order.** After the last batch, every stream whose positions don't ascend by stream version gets its own
  positions back, sorted, in version order, in one transaction per stream. The counter and the set of positions in use
  stay the same. The same transaction records the stream in the collection `<events>_position_backfill_reordered_streams`
  (`events_position_backfill_reordered_streams` for a collection named `events`), so a run that ends right after a
  repair still leaves the stream in the record, see [The record of reordered streams](#the-record-of-reordered-streams).
  `PositionBackfillResult.streamsReordered()` counts the streams in that collection. Events with DCB tags are never
  reordered, because DCB orders them by position.
- **Needs a `MongoClient`.** The transaction for each stream is opened with the client given to the constructor. A
  `PositionBackfill` built from a `MongoDatabase` has no client, so `run()` throws an `IllegalStateException` when a
  stream needs to be put back in order. The positions assigned by then stay, and running it again with a client
  finishes the job.
- **Throttled.** Configure `PositionBackfillOptions.batchSize()` and `throttleMillis()` to control write-capacity
  impact. Larger batches finish faster but hold write locks longer per iteration. A `throttleMillis` sleep between
  batches leaves headroom for production traffic.
- **Resumable.** A checkpoint document records the last processed `_id`. If the process is killed or crashes
  mid-run, starting it again resumes from that checkpoint instead of rescanning from the beginning.
- **Idempotent.** Only events missing `position` get one (`exists(position: false)`), and a stream already in order
  is left as it is, so re-running after a partial or a complete run is always safe. A completed run reports zero
  events positioned on a repeat call, and the same `streamsReordered()` as before, since the record keeps every stream
  until you drop it.

`run()` also seeds the position counter first, so the separate `seedCounter()` call is not needed. For very large
collections, run this as a long-lived job (a Kubernetes Job, a one-off ECS task, or similar) rather than a local
script, since it may run for hours depending on collection size and the chosen throttle.

### 4. Verify full coverage and stream order

Confirm no un-positioned events remain:

```javascript
db.events.countDocuments({ position: { $exists: false } })
```

This should return `0`. Then confirm every stream is in order:

```java
StreamOrderCheck check = backfill.checkStreamOrder();
```

`check.streamsOutOfOrder()` should be `0` as well. It only reads, and it logs a WARN with the stream id of every stream
whose positions don't ascend by stream version. `check.streamsReordered()` is the number of streams in the record of
reordered streams. Whether a consumer has to be rebuilt is decided by
[When a consumer has to be rebuilt](#when-a-consumer-has-to-be-rebuilt), not by these counts.

### 5. Deploy the new version and start it

Deploy the version that writes position and start it. Every event has a `position` now, so a store left on the
default keeps stream position on by itself, and `EventStoreConfig.Builder.withStreamPosition()` is not needed.
Everything the [rule](#the-rule-the-application-stays-stopped-until-step-4-passes) lists can run. If you set
`requireBackfilledPosition(false)`, remove it, so the store checks the collection again at startup.

If [When a consumer has to be rebuilt](#when-a-consumer-has-to-be-rebuilt) lists a consumer, do steps 1 and 2 of
[Rebuilding the consumers](#rebuilding-the-consumers) before you start the application. Starting it is step 3 for a
consumer that starts with it. Then do steps 4 and 5.

## A collection backfilled before 0.35.0

The backfill in Occurrent 0.30.0 to 0.34.0 gave positions in `_id` order and never put a stream back in order.
The runbook of those releases also deployed the position-writing version before the backfill, while the application
kept writing. Either can have left a stream whose positions don't ascend by stream version, and a replay by position
delivers that stream's events out of order.

To find out, run `checkStreamOrder()` from the 0.35.0 tool against the collection. It only reads, so the application
can keep running while it does. `streamsOutOfOrder()` is the number of streams whose positions still don't ascend by
stream version, and `streamsReordered()` is the number of streams in the record of reordered streams.

1. Stop the application, as in step 2.
2. If `streamsOutOfOrder()` is more than `0`, run `run()` from the 0.35.0 tool, built with a `MongoClient` as in
   step 3. It positions nothing new, puts every out-of-order stream back in order and records each one in the record
   of reordered streams. If it stops partway, run it again. A stream it repaired before it stopped stays in the
   record.
3. Run `checkStreamOrder()` again and confirm `streamsOutOfOrder()` is `0`.
4. Do steps 1 and 2 of [Rebuilding the consumers](#rebuilding-the-consumers) for every consumer that
   [When a consumer has to be rebuilt](#when-a-consumer-has-to-be-rebuilt) lists. This applies whatever the counts
   say. A consumer that read by position while the earlier backfill ran can need a rebuild with both counts at `0`.
5. Start the application. For a consumer that starts with it, this is step 3 of the rebuild.
6. Do steps 4 and 5 of the rebuild. The record is dropped only there, after every listed consumer has replayed.

If this stops after step 2, run `checkStreamOrder()` again and go on from step 2 when `streamsOutOfOrder()` is more
than `0`, or from step 3 when it is `0`. The record still lists every stream a run repaired. If it stops anywhere in
steps 4 to 6, go on from the rebuild step it stopped in, as
[Rebuilding the consumers](#rebuilding-the-consumers) describes.

## The record of reordered streams

`run()` records every stream it puts back in order in the collection named after the event collection with
`_position_backfill_reordered_streams` appended, which `PositionBackfill.reorderedStreamsCollectionName("events")`
returns. It writes the record in the same transaction as the new positions, so the record holds every stream whose
positions changed, also when the process died right after a repair. The collection only exists once a stream has
been repaired.

List the stream ids with:

```javascript
db.events_position_backfill_reordered_streams.find({}, { _id: 1 })
```

Each document has the stream id as `_id`, `firstReorderedAt` and `lastReorderedAt`, the times of the first and the
latest repair, and `repairs`, the number of repairs. A stream repaired twice keeps one document with `repairs` at `2`.
The positions each event ended up at are on the events themselves. A later run that finds the stream in order leaves
its document as it is.

Keep the collection until step 4 of [Rebuilding the consumers](#rebuilding-the-consumers) has passed for every
consumer it lists, then drop it in step 5:

```javascript
db.events_position_backfill_reordered_streams.drop()
```

Nothing in Occurrent reads it, so dropping it changes nothing but what `streamsReordered()` reports.

## When a consumer has to be rebuilt

A consumer here is anything in the list under
[the rule](#the-rule-the-application-stays-stopped-until-step-4-passes). The counts from `checkStreamOrder()` don't
decide it on their own. `streamsOutOfOrder()` says whether positions still need repairing, and `streamsReordered()`
says how many streams the record of reordered streams holds.

Rebuild a consumer in each of these cases:

1. It read by position before the collection's backfill was verified, whatever the counts say. That includes a
   consumer that ran while a backfill of Occurrent 0.30.0 to 0.34.0 ran, since those runbooks deployed the
   position-writing version first. It can have checkpointed above a block of positions the backfill wrote later. The
   stream of such a block need not be out of order, so it can be missing from the record, and both counts can be `0`.
2. It read by position, before the repair, a stream that the record of reordered streams lists. It got that stream's
   events in the wrong order, or it checkpointed above an event that the repair moved below its checkpoint. This
   holds also when `streamsOutOfOrder()` is `0`, which is what a `run()` that committed its last repair and then
   stopped leaves.

Checked against each recovery case:

- A fresh upgrade that followed the safe upgrade sequence. Nothing read by position before step 4 passed, so no
  consumer is rebuilt, even when the record lists streams.
- A consumer that read early, with an empty record. Case 1.
- A repair that stopped right after its last commit, so `streamsOutOfOrder()` is `0` and the record lists streams.
  Case 2, for the consumers that ran before the repair and read a listed stream.
- A completed repair. Case 2, for the same consumers.
- A consumer that both read early and read a listed stream. Both cases apply, and one rebuild covers them.

The consumers that read stream events by position are the catch-up subscriptions on `CatchupSubscriptionModel`,
`ReactorCatchupSubscriptionModel`, `StreamCatchupSubscriptionModel` or `ReactorStreamCatchupSubscriptionModel`, and any
read model of your own that you built from a query sorted by position. Case 2 covers those whose filter or query
matches events of a listed stream. DCB projections and DCB command handlers read only events with DCB tags, which the
repair never moves, so case 2 never applies to them. Case 1 applies to a DCB projection like any other consumer. A DCB
command handler keeps no checkpoint and so has nothing to rebuild, but a decision it made in that time was made on
history without the unpositioned events.

## Rebuilding the consumers

Do these steps in order. What the next step needs stays in the database or in the list from step 1, so a stop at any
step loses nothing, and you go on from the step that stopped.

1. **List the consumers.** Case 2 comes from the record of reordered streams. Case 1 is not in the database, since
   nothing records which consumer read by position too early. Write those consumers down where the list outlives the
   work, such as the ticket for the upgrade, before step 2 changes anything.
2. **Reset each listed consumer.** Delete its checkpoint and its read model. Resetting a consumer twice does no harm,
   so if this step stops partway, reset the listed consumers again.
3. **Replay each listed consumer.** Start it so it replays the whole history from position 0. A consumer that starts
   with the application replays when the application starts. If the replay stops or fails, start the consumer again.
   It goes on from the checkpoint it saved during the replay, and the record still lists the streams of case 2.
4. **Check that each replay has finished.** Read the highest position in the collection:

   ```javascript
   db.events.find({ position: { $exists: true } }, { position: 1 }).sort({ position: -1 }).limit(1)
   ```

   A replay has finished when the consumer has handled the event at that position. For a catch-up subscription, the
   checkpoint it stores is at or above that position. For a read model of your own, the read model shows that event. Until every listed consumer passes,
   go back to step 3 for the ones that don't.
5. **Drop the record of reordered streams**, as [The record of reordered streams](#the-record-of-reordered-streams)
   shows. Drop it only after step 4 has passed for every listed consumer. Before that, the record is the only list of
   the case 2 streams. A later `run()` finds those streams in order and records nothing, so both counts would read
   `0`.

## Resume-token transition for live subscriptions

A subscription that was running against this store before the upgrade holds a persisted resume token in the legacy
time-based form (`TimeBasedCheckpoint`). After the flip to position-based catch-up, the model is now in
position mode, but that stored token is still time-based.

Both token forms are self-describing, so position-mode catch-up detects a legacy time-based token on resume and
performs a one-time handoff rather than trying to interpret it as a position. The recommended and default handling
is to re-resolve the subscription to the current global position (equivalently, the model's default starting point)
instead of trusting the stale time-based value. This means a subscription resuming for the first time after the
flip effectively restarts its catch-up window from the point of the flip, not from where the time-based token left
off.

Two practical implications:

- If a subscription's projection must not reprocess events it already saw, take a stable snapshot of subscription
  state before deploying the new version, so a re-run from the flip point can be reconciled against that snapshot
  if needed.
- If small amounts of reprocessing are acceptable (idempotent projections, deduplicated side effects), no extra
  action is needed beyond the sequence above.

## Rollback considerations

The backfill sets `position` where it is missing and moves positions only between the events of a stream it puts back
in order. It never touches any other field, and the counter seed only increases the counter, never decreases it.
Rolling back to a version
that does not write or read position leaves the backfilled events intact and harmless. A later re-upgrade does not
need to repeat the backfill for events it already covered, since the tool is idempotent and reports zero
newly positioned events for anything already done.
