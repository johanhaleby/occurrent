# Position backfill

Adds the global `position` field to events that were written before `position` existed, so an existing MongoDB
event store can turn stream position on without losing sight of its old events.

Maven coordinates: `org.occurrent:occurrent-eventstore-mongodb-position-backfill`.

Upgrading to 0.30.0? Start with the [upgrade guide](../../../doc/migration/upgrading-to-0.30.0.md) and the [operational runbook](../../../doc/runbooks/position-backfill.md), which place this tool in the full upgrade sequence (create the index, stop the application, backfill, verify, deploy).

**If this application ever called `EventStoreOperations.updateEvent` while running Occurrent 0.33.0 or earlier, read
[the `updateEvent` repair runbook](../../../doc/runbooks/update-event-repair.md) before you run this tool.** That
defect could drop an event's position entirely, and an event with no position is exactly what this tool looks for. It
cannot tell such an event apart from one written before position existed, so it gives it a position it never had,
above everything the store had already assigned, and nothing undoes that.

## The problem

Occurrent gives every event a global, always-increasing `position`. Position is what lets catch-up
subscriptions replay history in a fixed order that does not depend on wall-clock time, and it lets stream and DCB
consumers order events on one shared axis.

Events written by an older version have no `position` field. Until you add it, those events are invisible to
position-ordered reads and to position-based catch-up.

You only need this tool if you have an existing store that already contains events. A brand-new or empty
deployment gets `position` on every event from the start and needs no backfill.

## What this tool does

The tool does three things. All of them connect straight to MongoDB and all of them are safe to run more than once.

- **Backfill** (`run()`). Seeds the shared position counter above the current event count plus a slack margin, then
  sets `position` on every event that does not have one, walking the collection in `_id` order in batches. It reuses
  the store's own counter and position mapper, so a backfilled event looks exactly like one a running store writes.
- **Put streams back in order** (the end of `run()`). `_id` order is not always stream version order, and an event
  written after the position-writing deploy gets a lower position than older events of its stream that the backfill
  reaches later. So `run()` ends by giving every stream whose positions don't ascend by stream version its own
  positions back, sorted, in version order, in one transaction per stream. The counter and the set of positions in
  use stay the same. The same transaction records the stream in the `<events>_position_backfill_reordered_streams`
  collection, one document per stream with the times of its first and latest repair and a repair count, so the
  record survives a run that dies right after a repair. Events with DCB tags are never reordered, because DCB orders them by position.
- **Check stream order** (`checkStreamOrder()`). Logs a WARN for every stream whose positions don't ascend by stream
  version, without changing anything. It returns a `StreamOrderCheck` with how many streams are out of order and how
  many the record of reordered streams holds.

`seedCounter()` runs the seed on its own. `run()` calls it first, so you don't need it in the sequence below.

`run()` is:

- **Idempotent.** It only gives a position to events that are missing one, and it leaves a stream that is already in
  order as it is, so running it twice is safe. A second run positions nothing and reorders nothing, and the record
  of reordered streams keeps what the first run wrote.
- **Resumable.** It records the last processed `_id` in a checkpoint document (`_id: "positionBackfill"` in the
  `<events>_position_backfill_checkpoint` collection). If the process is killed, running it again continues from
  where it stopped. On successful completion the checkpoint document is removed, so a finished backfill leaves no
  state behind.
- **Throttled.** You can make it sleep between batches so it does not compete with production traffic.

Everything the tool does is the calls above. The steps in the next section around them are things you do, not things
the tool does.

## The upgrade sequence

Enabling position on an existing store is a deliberate, ordered process. Steps marked **[you]** are manual and
mandatory. Steps marked **[tool]** are calls into the Java program described above (see "How to run" below).

1. **[you] Create the `position` index** as a rolling or background index, before the store runs with position on,
   so startup does not build it over the whole collection.

   ```javascript
   db.events.createIndex({ position: 1 }, { background: true })
   ```

   On MongoDB Atlas (or any replica set) this builds as a rolling index that does not block writes. Replace
   `events` with your event collection name.

2. **[you] Stop the application**, every instance of it, whichever Occurrent version it runs. Nothing reads or writes
   the collection again until step 4 passes.

3. **[tool] Run the backfill** to position every old event and put every stream back in stream version order.

   ```java
   PositionBackfill backfill = new PositionBackfill(mongoClient, "my-database", "events", PositionBackfillOptions.defaults());
   backfill.run();
   ```

4. **[you] Check that every event has a position and every stream is in order.**

   ```javascript
   db.events.countDocuments({ position: { $exists: false } })
   ```

   ```java
   StreamOrderCheck check = backfill.checkStreamOrder();
   ```

   The count and `check.streamsOutOfOrder()` should both be `0`. `check.streamsReordered()` is the number of streams
   in the record of reordered streams.

5. **[you] Deploy the new version and start it.** Every event has a position now, so the store keeps stream position
   on by itself and you don't need `EventStoreConfig.Builder.withStreamPosition()`. If
   [When a consumer has to be rebuilt](../../../doc/runbooks/position-backfill.md#when-a-consumer-has-to-be-rebuilt)
   in the runbook lists a consumer, rebuild it as
   [Rebuilding the consumers](../../../doc/runbooks/position-backfill.md#rebuilding-the-consumers) describes. That
   section says which of its steps come before the start and which after. The counts in step 4 don't decide whether a
   consumer is listed.

**The rule is that the application stays stopped until step 4 passes.** A consumer that reads by position while
events are unpositioned can checkpoint above events the backfill has not written yet, and never read them. That covers
catch-up subscriptions on a store that writes position, DCB projections and every DCB command handler. A write made by
the version that writes position, before the backfill is done, can get a lower position than older events of its
stream, so a replay by position delivers its stream out of order until `run()` puts it back. A DCB store refuses to
start while events are unpositioned. The
[runbook](../../../doc/runbooks/position-backfill.md#the-rule-the-application-stays-stopped-until-step-4-passes) has
the details.

A collection backfilled by Occurrent 0.34.0 or earlier can already have streams out of order. Run `checkStreamOrder()`
to find out. `streamsOutOfOrder()` is the number of streams whose positions still don't ascend by stream version, and
more than `0` means stopping the application and running `run()`. `streamsReordered()` is the number of streams in the
record of reordered streams.
[The runbook's repair steps](../../../doc/runbooks/position-backfill.md#a-collection-backfilled-before-0350) have the
whole sequence,
[When a consumer has to be rebuilt](../../../doc/runbooks/position-backfill.md#when-a-consumer-has-to-be-rebuilt) says
which consumers to rebuild whatever the counts are,
[Rebuilding the consumers](../../../doc/runbooks/position-backfill.md#rebuilding-the-consumers) says how, and
[The record of reordered streams](../../../doc/runbooks/position-backfill.md#the-record-of-reordered-streams) says how
to read the collection. Drop it only after every listed consumer has finished its replay.

## How to run the module

Step 3 and the order check in step 4 are calls into this module. You can run them from your own code, and `run()` also
as a standalone command.

### From Java

Use the constructor to control batching and throttling. Call `run()` for step 3 and `checkStreamOrder()` for step 4:

```java
try (MongoClient mongoClient = MongoClients.create("mongodb://localhost:27017")) {
    PositionBackfillOptions options = PositionBackfillOptions.defaults()
            .withBatchSize(1000)
            .withThrottleMillis(200);

    PositionBackfill backfill = new PositionBackfill(mongoClient, "my-database", "events", options);
    backfill.run();
    StreamOrderCheck check = backfill.checkStreamOrder();
}
```

Pass the `MongoClient`, since `run()` opens a transaction with it for every stream it puts back in order. A
`PositionBackfill` built from a `MongoDatabase` has no client, so its `run()` throws an `IllegalStateException` when a
stream is out of order.

### As a standalone command

Build the runnable jar:

```bash
mvn -pl eventstore/migration/position-backfill -am package -DskipTests
```

That produces `eventstore-mongodb-position-backfill-<version>-cli.jar` in the module's `target/` directory, a single
jar with all dependencies bundled. Run it with `<mongoUri> <database> <collection>`:

```bash
java -jar eventstore/migration/position-backfill/target/eventstore-mongodb-position-backfill-<version>-cli.jar \
  "mongodb://localhost:27017" my-database events
```

The command runs `run()` with the default options, which seeds the counter, backfills and puts every stream back in
order in one go. For the order check in step 4, call `checkStreamOrder()` from Java as shown above. For a large
collection, run this as a long-lived job (a Kubernetes Job or a one-off ECS task) rather than a script on your laptop.

## Options

`PositionBackfillOptions.defaults()` is a good starting point. You can adjust:

| Option | Default | What it does |
| --- | --- | --- |
| `batchSize` | 500 | How many events to position per batch. Larger batches finish faster but hold write locks longer each iteration. |
| `throttleMillis` | 0 | How long to sleep between batches. Raise this to leave more room for production traffic. `0` means no pause. |
| `counterSeedSlack` | 10000 | Extra room reserved above the event count when seeding the counter, to absorb events written between the count and the deploy. |

## More detail

For the full operational picture, including how live subscriptions resume after the switch to position-based
catch-up and how rollback behaves, see the runbook at
[`doc/runbooks/position-backfill.md`](../../../doc/runbooks/position-backfill.md).
