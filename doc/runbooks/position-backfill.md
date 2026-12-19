# Runbook: backfilling `position` onto an existing MongoDB event store

## Who this is for

Anyone upgrading an existing Occurrent MongoDB event store deployment to a version where stream position is on.
Stream position is optional but on by default, and this only matters for a deployment that already has events in
its collection. A store with no events, or a brand-new deployment, needs no backfill.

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

Do this before step 1 below, not after step 4. By step 4 the positions are assigned.

## Why this is needed

`position` is a global, monotonically increasing integer on every event. It replaces the wall-clock/`$natural`
based catch-up reconciliation with a range-based one that is immune to clock skew, and it lets stream and DCB
consumers reconcile on one ordering axis. Events written before position existed have no `position` field. Until
they are backfilled, they are invisible to position-ordered reads and to position-based catch-up.

The backfill tool performs the seed and backfill steps below (steps 2 and 4). It lives at
`eventstore/migration/position-backfill` (artifact `org.occurrent:occurrent-eventstore-mongodb-position-backfill`) and reuses
the store's own position document mapper and counter contract, so the schema it writes is exactly what a live store
writes. The other steps (create the index, deploy, verify) are things you do around the tool, not things the tool
does.

## The rule: nothing reads by position until step 5 returns 0

While an event has no `position`, every read by position skips it. A consumer that runs in that state can also
checkpoint above the events the backfill has not written yet. The backfill reserves a block of positions, a live write
then takes the next position, and the consumer saves its checkpoint at that live position before the backfill has
written the block. It resumes above the block and never reads those events, even after step 5 returns `0`.

So until step 5 returns `0`, nothing that reads by position may run. That is:

- Every catch-up subscription model on a store that writes position: `CatchupSubscriptionModel`,
  `ReactorCatchupSubscriptionModel`, `StreamCatchupSubscriptionModel`, `ReactorStreamCatchupSubscriptionModel`, and the
  DCB catch-up models they use when the store has the DCB capability. The stream models replay by position as soon as
  the store writes position, not when the backfill is done.
- Every DCB projection, such as `DcbProjectionRunner`, which replays through a catch-up capable subscription model.
- Every DCB command handler, such as `GenericDcbApplicationService`. It reads history by position before it decides, so
  it decides on history without the unpositioned events.

If the application runs any of these, run the backfill with the application stopped. Stop it, create the index (step 1),
backfill (step 4), verify (step 5), then start it. The seed (step 2) is not needed offline, because `run()` seeds the
counter itself and nothing writes in between. Nothing is lost, the application is just unavailable during the backfill.

A store with the DCB capability enforces this at startup. It refuses to start while an event has no `position`, so for
a DCB store the offline procedure is the only one. A STREAM-only store only warns, so nothing enforces the rule there
and the operator has to.

`requireBackfilledPosition(false)` starts a DCB store over unpositioned events anyway. Use it only if you have checked
that nothing in the list above runs until step 5 returns `0`. If something does run, it skips those events, a DCB
command decides on history that lacks them, and a consumer that ran has to be rebuilt. Delete its checkpoint and its
read model, then start it so it replays the whole history from position 0.

## The safe upgrade sequence

Do these steps in order. Deploying before the index exists, or running anything the rule above lists before step 5
returns `0`, can leave events invisible to position-ordered reads and a consumer checkpointed past them. It does not
lose or corrupt any event data.

### 1. Create the position index

Before deploying the new version, create an index on the `position` field of the event collection. On MongoDB
Atlas (or any replica set), build this as a rolling index so it does not block writes:

```javascript
db.events.createIndex({ position: 1 }, { background: true })
```

Do this first so the new version's queries and the backfill's own scans have the index available from the start.

### 2. Seed the position counter

Seed the counter document above the current historical event count, using an accurate count (not an estimated one,
which can undercount and let a live write collide with a position the backfill has not assigned yet) plus a slack
margin. The backfill tool's `seedCounter()` step does this:

```java
MongoDatabase database = mongoClient.getDatabase("my-database");
PositionBackfill backfill = new PositionBackfill(database, "events", PositionBackfillOptions.defaults());
long seededTo = backfill.seedCounter();
```

This step is idempotent: if the counter already sits at or above the target, it is left untouched. Run it once
before deploying the new version.

The seed does not put live writes above the backfilled events. The backfill reserves each batch of positions from the
same counter the live store uses (`PositionBackfill.reservePositions`), so a batch gets positions above every live write
made before the batch was reserved. A live write made after the reservation and before the batch is written gets a
higher position than events that are positioned later. That is why the
[rule](#the-rule-nothing-reads-by-position-until-step-5-returns-0) applies.

### 3. Deploy the new version with stream position enabled explicitly

Deploy before the backfill only if nothing in [the rule](#the-rule-nothing-reads-by-position-until-step-5-returns-0)
runs in the application. Otherwise skip to the offline variant below this step.

Deploy the version that writes position, and enable stream position explicitly on the store
(`EventStoreConfig.Builder.withStreamPosition()` or `occurrent.event-store.stream.position=true`). Explicit is
required on an existing store. A store left on the default turns stream position off at startup when it finds a
collection that still has events without a `position`, so it does not build the position index over the whole
collection on an unplanned upgrade. Enabling it explicitly is how you say the upgrade is planned. From this point:

- New stream events get a `position` on write.
- The startup guard points at this runbook for as long as un-positioned events remain in the collection. A
  STREAM-only store logs a WARN, or fails if `requireBackfilledPosition(true)` is set. A store with the DCB capability
  fails by default, because a position-ordered read and a replay from position 0 skip those events. Do not set
  `requireBackfilledPosition(false)` to get past that failure unless the
  [rule](#the-rule-nothing-reads-by-position-until-step-5-returns-0) holds.

**Offline variant.** Stop the application, run steps 1, 4 and 5, then deploy with stream position left on its default.
Once every event has a `position` the default store keeps position on by itself, so the explicit setting is not needed
in that case. This is the procedure for a DCB store, and for any application that runs something the rule lists.


### 4. Run the backfill

This is the step that cannot be undone. If you skipped "Read this before you start" and this application ever called
`updateEvent` on Occurrent 0.33.0 or earlier, go back to it now.

Run the throttled, resumable, idempotent backfill against the same collection:

```java
PositionBackfillResult result = backfill.run();
```

Properties of this step:

- **Ordering.** Events are processed in `_id` order, not by the time field. `_id` is the collection's primary key
  and is always indexed, so no extra index is needed, and the result carries no clock-skew assumption. History is
  immutable, so any stable order is sufficient for replay. `_id` order does not need to match original insertion
  order exactly.
- **Throttled.** Configure `PositionBackfillOptions.batchSize()` and `throttleMillis()` to control write-capacity
  impact. Larger batches finish faster but hold write locks longer per iteration. A `throttleMillis` sleep between
  batches leaves headroom for production traffic.
- **Resumable.** A checkpoint document records the last processed `_id`. If the process is killed or crashes
  mid-run, starting it again resumes from that checkpoint instead of rescanning from the beginning.
- **Idempotent.** Only events missing `position` are touched (`exists(position: false)`), so re-running after a
  partial or a complete run is always safe and a completed run reports zero events positioned on a repeat call.

For very large collections, run this as a long-lived job (a Kubernetes Job, a one-off ECS task, or similar) rather
than a local script, since it may run for hours depending on collection size and the chosen throttle.

### 5. Verify full coverage

Confirm no un-positioned events remain:

```javascript
db.events.countDocuments({ position: { $exists: false } })
```

This should return `0`. The store's own startup guard performs the same check on every restart, so restarting an
instance after the backfill completes is also a verification step: no WARN means no un-positioned events remain.

### 6. Position-based reads are now safe

Once step 5 confirms zero un-positioned events, everything the
[rule](#the-rule-nothing-reads-by-position-until-step-5-returns-0) lists can run. Start the application, or restart it
without `requireBackfilledPosition(false)` if you set it, so the store checks the collection again at startup.
A consumer that ran before step 5 has to be rebuilt as the rule describes.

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

Backfilling `position` is additive: it only ever sets a field that did not exist, it never removes or rewrites any
other field, and the counter seed step only increases the counter, never decreases it. Rolling back to a version
that does not write or read position leaves the backfilled events intact and harmless. A later re-upgrade does not
need to repeat the backfill for events it already covered, since the tool is idempotent and simply reports zero
newly positioned events for anything already done.
