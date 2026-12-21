# Runbook: repairing events damaged by `updateEvent` before 0.34.0

## Who this is for

You run an existing MongoDB event store, you are upgrading to 0.34.0 from 0.33.0 or earlier, and your application
called `EventStoreOperations.updateEvent` at some point while running one of those versions.

If you never called `updateEvent`, skip the event repair. If you need to restore a missing or damaged counter,
follow [Position counter repair](#position-counter-repair) even if no events need repair.

If you are not sure, step 1's first query is indexed and answers in a second whether any event kept a damaged
position. A `0` there rules out that one kind of damage and nothing else, so run the rest of step 1 before you
conclude anything. Its second query is a collection scan, and even two zero results leave the cases in "The damage
this cannot find".

## Why this is needed

Up to and including 0.33.0, `updateEvent` rebuilt the stored document through the stream-only mapper, which writes
`position` through the general CloudEvent extension writer. That writer has no `Long` overload, so `position` came
back as a string instead of a number, and the indexed `dcbTags` array was dropped. Version 0.34.0 fixes the write
path. It does not repair events that were already damaged.

MongoDB compares values within a type, so a string `position` matches neither end of a numeric range. A damaged
event is therefore missing from:

- DCB reads, `exists` and `count`.
- Position-ordered stream reads, forwards and backwards. This affects a store with stream position on even if it
  never used DCB.
- Position-based catch-up, so a projection rebuilt from history can silently be missing events.
- The conflict query behind a conditional append, so an append that should have been refused is accepted instead.

None of it raises an error. The event is just not there.

## The repair sequence

Steps marked **[you]** are manual. Steps marked **[tool]** are calls into the
`occurrent-eventstore-mongodb-update-event-repair` module.

Before the first repair write, pause consumers of the affected streams. Wait for in-flight work to finish and
for any resulting checkpoints to be saved. Include consumers outside the writer application and across all instances.
If you can't identify the affected streams before the repair, pause consumers of the whole collection.

Keep normal delivery paused through position verification in step 6 and consumer recovery in step 7. The same
rule applies if you start with a hand fix or a counter repair in step 5.

### 1. [you] Find out whether you are affected

```javascript
db.events.countDocuments({ position: { $type: "string" } })
```

Replace `events` with your event collection name. This uses the `position` index and is cheap even on a large
collection.

`0` here does not quite settle it on its own. An event whose position was dropped entirely also counts as damaged
and has no `position` field, so also run:

```javascript
db.events.countDocuments({ dcbtags: { $exists: true }, dcbTags: { $exists: false } })
```

That second query is a collection scan, so run it during a quiet period on a large collection. If both return `0`,
the collection holds none of the damage these two queries look for. If an update or hand edit may have touched
any events, follow [the restart rule](#the-restart-rule) before restarting writers even when both counts are `0`.

An update function that returned a replacement event built from scratch, without the `dcbtags` extension, left a
document that matches neither query and that looks like an ordinary stream event. If you ran one of those over
DCB events, see [the damage this cannot find](#the-damage-this-cannot-find).

From 0.34.0 a store that writes position also runs the first of these itself when it starts, and logs a warning
naming this runbook when it finds something. It runs only the first, because that is the one that costs nothing, so
a silent startup rules out a damaged position rather than every kind of damage. Run the second query yourself. By
default a store that writes no position runs neither query, so run both yourself there unless you turn on the
setting below.

Set `EventStoreConfig.Builder.requireRepairedEvents(true)` if you would rather the store refused to start than kept
accepting conditional appends against a damaged event. It is off by default.

With the setting on, the store checks event positions, tag fields and the counter at startup, including the damage
both queries above find. A startup that finds no damaged event reads the whole collection. The checks run even on a
store that turned position off over unpositioned history.

The store can still refuse after a repair run if the tool could not fix an event. Fix the event by hand or follow
step 5 if you decide to leave it alone.

### 2. [tool] Take a report

The report writes nothing, so it is safe against a live store. It returns two counts, how many events the repair
would touch and, separately, how many have DCB tags and no position at all.

It sizes a repair rather than predicting its outcome. A position another event already holds, one that is not a
number or is not positive, and a tag encoding that cannot be read all look like ordinary damage from the outside, so
step 4 finds them and this step does not. A low `eventsWithLostPosition` here is not a promise that step 5 will have
nothing in it.

```java
MongoDatabase database = mongoClient.getDatabase("my-database");
UpdateEventRepair repair = new UpdateEventRepair(database, "events", UpdateEventRepairOptions.defaults());
UpdateEventRepairReport report = repair.report();
```

Or from the command line, where `report` is the default:

```bash
java -jar occurrent-eventstore-mongodb-update-event-repair-<version>-cli.jar \
  "mongodb://localhost:27017" my-database events report
```

`eventsWithLostPosition` is the number worth pausing on. Those events cannot get their position back, and step 5
covers what to do about them.

### 3. [you] Take a backup

The repair writes to your event collection. Take whatever backup you would take before any other write to it. This
is ordinary caution rather than a specific known risk, and the tool has no undo.

### 4. [tool] Run the repair

Before calling `run()` or using the `repair` command, confirm that affected consumers are paused and drained.
The tool can convert a wrong string position to a number and report success. A consumer that handled the event at
40 and checkpointed at 50 could read it again if the tool makes it visible at 60.

Upgrade every writer to 0.34.0 or later before running it, or stop the writers. The repair walks `_id` order once.
A writer on 0.33.0 or earlier can damage an event after the repair has passed it. If you leave upgraded writers
running for this first pass, make sure they can't restart affected consumers.

For events the run can restore, keep the CloudEvent ID and source and the pre-repair position, including strings
and missing values. The tool reports a range, so compare this record with the positions verified in step 6 to
identify individual events for step 7.

```java
UpdateEventRepairOptions options = UpdateEventRepairOptions.defaults()
        .withBatchSize(1000)
        .withThrottleMillis(200);
UpdateEventRepairResult result = new UpdateEventRepair(database, "events", options).run();
```

Or:

```bash
java -jar occurrent-eventstore-mongodb-update-event-repair-<version>-cli.jar \
  "mongodb://localhost:27017" my-database events repair
```

The repair sets no write concern, so its writes get the one your connection string and server give them. On a
primary-secondary-arbiter set that can be `w: 1`, and a failover can then roll back a repaired event to its damaged
form. Add `w=majority` to the connection string you give the tool, and read the result at majority in step 6.

Raise `throttleMillis` if the repair competes with other work on the database. Run one instance at a time, since
two concurrent runs share one checkpoint document and would resume from the wrong place.

Both the report and the repair read the whole collection, because finding an event whose tag array does not hold
its tags cannot use an index. Neither is expensive in writes, but on a large store give them a quiet period.

If the process is killed part way, run it again. It resumes from a checkpoint document, the events it already
repaired stay repaired, and it only touches events that still look damaged. Keep affected consumers paused through
every retry and rerun.

The run retries the errors the MongoDB driver retries a read or a write on, as MongoDB's retryable reads and
retryable writes specifications define them, with a backoff that grows to 2 seconds and no limit on attempts. That is
a lost connection, a cleared connection pool, an error labelled `RetryableWriteError`, a command or write concern
error with one of the codes those specifications list, and a failure to authenticate that one of those caused. A
primary stepping down and a server shutting down are two of the listed codes. Each retry is logged at WARN with the
error that caused it. Any other error ends the run at once, a user without the privileges the run needs for instance,
and so does finding no server before the driver's server selection timeout runs out. Fix the cause and run it again,
and it resumes from the checkpoint.

### 5. [you] Deal with what could not be repaired

`result.eventsWithLostPosition()` is the number of events left with DCB tags and no position at all. It is asked of
the collection when the run finishes rather than tallied as the run goes, so it still counts an event whose tag array
an earlier run rebuilt. Rebuilding that array is what stops an event looking damaged, so without this number a
finished run could report a clean collection while a position was still gone.

`result.unrecoverableEventCount()` is the number of events this run could not fully repair, carried across a resume
by the checkpoint. It is not the whole of what needs you, and a `0` is not proof that nothing does, so read it
together with the count above rather than on its own. A run that never had to resume reports this exactly. One that
resumed past a kill can report a number higher than the events you actually find, since a batch the kill caught
before it finished can be counted again once the run picks it back up. If the same batch is interrupted more than
once, the same still-unrepairable event is counted again each time, so treat this count as an upper bound rather
than an exact one whenever a run needed resuming, and more so the more times it did.
`result.unrecoverableEvents()` names the findings by `_id`, and every one is also logged, so a truncated list is not
a lost report. The reasons below are independent, so one event can produce two findings and still count once.

If you leave an event as it is and turn off `requireRepairedEvents`, complete [the restart rule](#the-restart-rule)
before starting writers.

If you restore a position for any of the findings below, follow [the hand-fix instructions](#remaining-event-repairs)
and keep the correction record for step 7.

**`POSITION_LOST`.** The event's position was never stored, so there is nothing to restore it from. The tool does
not assign a new one, because a position invented in `_id` order would look right and be wrong, and any consumer
holding a checkpoint from before the damage would then disagree with the store. The event's tag array is repaired,
but the event stays outside position-ordered reads and DCB reads. If you know from your own records what the position
was, set it by hand, within the limits described below. Otherwise treat the event as lost from the position axis and
decide whether your projections need rebuilding from a different source. A store with `requireRepairedEvents` on
refuses to start while such an event is left, so turn the setting off once you have accepted the loss.

**`POSITION_ALREADY_TAKEN`.** Two events claim one position and the unique index refuses the second. Nothing in
either document says which one is entitled to it. Look at both events and decide, then set the loser's position by
hand or accept that it stays outside position-ordered reads. If you accept it, the loser's position stays a string,
and a store with `requireRepairedEvents` on refuses to start while it is there, so turn the setting off once you have
accepted the loss.

**`POSITION_NOT_A_NUMBER`.** The position is not a whole number, a string that does not parse as one or a stored
fraction, NaN, array or number above the largest `long`. No known Occurrent path produces this, so it points at
damage from somewhere else, a position set by hand for instance.
Worth investigating before you do anything to it. The event's tag array is repaired even so, since it does not
depend on the position, unless the position is an array. MongoDB refuses to index two arrays in one document under
the `dcbTags` and `position` index, so set the position by hand first and run the repair again.

**`POSITION_NOT_POSITIVE`.** The stored position is zero or negative, which no store assigns. Positions start above
zero and every position query reads `position > 0`, so writing the value back would count as a repair and leave the
event just as invisible. An update function that set `position` itself produces this, which makes the original
value gone rather than misread, so treat it the way you treat `POSITION_LOST`. A slip in a position you set by hand
produces it too, and then you set the position again. The tag array is repaired even so.

**`POSITION_ABOVE_COUNTER`.** The stored position is above the counter the repair read. DCB reads and reads in
position order skip events above the counter, and a later append reaching that number would collide with the event.
If the counter was lost or lowered, the event may still have its original position.

Check the event's position against your records and follow [Position counter repair](#position-counter-repair).
If your records show the event's position is wrong, treat it as `POSITION_LOST`. The tool still repairs the tag
array where it can. It reports `POSITION_ABOVE_COUNTER` only when it can read a positive counter to compare against.

**`UNREADABLE`.** The tool could not read the event well enough to repair it, which means its tag fields were
edited outside Occurrent. That is a `dcbtags` that is not a string or does not decode, an empty line for instance,
or a `dcbTags` array on an event with no `dcbtags`. The run continues past it, so one such event does not hold up
the rest. DCB reads miss the event or find it under the wrong tags, and a store with `requireRepairedEvents` on
refuses to start. The repair rebuilds the array once `dcbtags` holds the event's tags again, so write them back as
one string, the tags joined with a newline in any order, and run the repair again. It builds the tag array from
them, and rewrites `dcbtags` without any whitespace you left around a tag.

```javascript
db.events.updateOne({ _id: ObjectId("<_id>") }, { $set: { dcbtags: "<first tag>\n<second tag>" } }, { writeConcern: { w: "majority" } })
```

For a `dcbTags` array on an event with no `dcbtags`, the tool writes neither field, since nothing says whether the
array is stray or `dcbtags` was lost. If the event was written by a DCB append, write its tags back the same way. If
it never was, remove the array:

```javascript
db.events.updateOne({ _id: ObjectId("<_id>") }, { $unset: { dcbTags: "" } }, { writeConcern: { w: "majority" } })
```

If you cannot tell what the tags were, the tool has nothing to rebuild the tag array from, so turn
`requireRepairedEvents` off rather than guess.

#### Position counter repair

`MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` check the
counter at startup if they write positions or if `requireRepairedEvents` is on. They read the highest numeric
position and then the counter on the primary, once at majority read concern and once at local read concern.
At each read concern the counter must be an int32 or int64 at or above zero and cover that position. The lookup
excludes strings and arrays so a malformed field cannot hide a valid position.

The local counter must also be at least the counter read at majority. This check still applies if you deleted
the highest positioned events or if no positioned events remain.

A store can start, read and replay its events with a valid counter at `Long.MAX_VALUE`. If a batch needs more
positions than remain, the store throws `IllegalStateException` before it changes the counter or writes an event.

A counter at `Long.MAX_VALUE - 1` has room for one more event. A batch of two fails and the last position remains
available for a later append.

A missing counter document counts as zero at startup. A new collection can start with no counter, and a collection
with positive positions cannot. After a lowered counter reaches a majority, it can pass startup if it still covers
every surviving event. The next append can then reuse a position a consumer already read past.

A DCB read can return the counter as `lastSequencePosition` even if an append reserved that position and failed.
Deleting events preserves the counter value, so the highest surviving position can be below both the old
counter and a consumer's checkpoint.

##### The minimum safe counter value

Stop every writer before the first position repair in this step. Before you collect checkpoints or make a repair
write, confirm that consumers of affected streams are paused and drained, including those outside the application.
Keep the writers stopped through the hand fixes and every repeat of the repair.

Establish and record a trusted minimum `<n>` before changing the counter. Use the largest of the bounds you
establish for these three values:

1. The highest numeric position in the event collection, including any position you restored by hand.
   Use an event position for `<n>` only if your records explain why that event has that position. If they
   don't, keep the writers stopped and decide how to recover before changing the counter.
2. Every position any consumer recorded for this store, including `lastSequencePosition`. Check where each
   consumer keeps its position, including checkpoint stores outside the event database and records for consumers
   that are offline.
3. Every value the counter ever held, including reservations for failed appends and positions of deleted events.
   Read the current counter on the primary at local and majority read concern. Include those values and any
   earlier copies, such as the one left behind by a rename.
   For a double or `Decimal128`, round up the higher of the stored value and the value read through a double.

After the position repairs in this pass, run the following query on the primary and repeat it with
`readConcern("local")`. Check the higher result against your records before using it for `<n>`.
Both reads include string positions you've restored as numbers and skip positions still stored as strings.

```javascript
db.events.find({ $expr: { $isNumber: "$position" } }, { position: 1 }).sort({ position: -1 }).limit(1).readConcern("majority")
```

If a numeric position exceeds the largest int64, follow [the hand-fix instructions](#remaining-event-repairs) to
record the correction and restore the original value before proceeding.

The counter is the `position` field of the document with `_id: "dcb"`. Look for it in your event collection's
companion collection, `events_position` when the event collection is called `events`.

For a missing or lowered counter, look for the original counter in the source database or restore a pre-loss
backup to an isolated database and read the counter there. Check from deployment and reservation records that
the recovered value bounds the full history, including later reservations through the time you stopped the
writers and values that were rolled back. If it only covers part of that history, you need trusted records that
bound the rest as well.

If a consumer's checkpoint history is unavailable, check how it records positions. For a consumer that only
records this store's `lastSequencePosition`, a proven upper bound for the counter also bounds what it could
have recorded.

An empty result for the event query or the absence of a local checkpoint tells you nothing about the old bounds.
Use `0` only if you know this store has never assigned a position, held a higher counter or had a position
recorded by a consumer.

**If trusted evidence is missing for any bound, keep the writers stopped.** Recover records that establish the
missing bound before converting, replacing or seeding the counter. If the highest surviving event is at 110
and a consumer recorded 15,000, a counter at 110 can pass startup while the consumer skips new events through
position 15,000.

If `<n>` is `Long.MAX_VALUE`, the counter is exhausted and no append can fit. Restoring it lets you read and
replay the collection. Lowering it can reuse positions, so this repair cannot make the collection writable again.

##### Counter write and read-back

Once you have a trusted `<n>`, convert a double or `Decimal128` counter to an int64, then raise the counter to at
least `<n>`. Use `w: "majority"` for both writes so a primary stepping down before replication cannot leave you
relying on a raise that the next primary rolls back.

```javascript
db.events_position.updateOne({ _id: "dcb", $expr: { $in: [{ $type: "$position" }, ["double", "decimal"]] } }, [{ $set: { position: { $toLong: { $ceil: { $max: ["$position", { $toDouble: "$position" }] } } } } }], { writeConcern: { w: "majority" } })
db.events_position.updateOne({ _id: "dcb" }, { $max: { position: NumberLong("<n>") } }, { upsert: true, writeConcern: { w: "majority" } })
```

The conversion uses the same rounding rule as `<n>` and fails if the result won't fit in an int64. It checks
the type of the whole `position` field, so it skips arrays.

`upsert` creates a missing document and `$max` preserves a higher numeric value. Keep the quotes in `NumberLong("<n>")`
because JavaScript can round an unquoted integer above 2^53 before `NumberLong` reads it.

If the counter still has a type the store refuses, use `$set: { position: NumberLong("<n>") }` in place of
`$max`, with the same trusted `<n>`, majority write concern and writers stopped.

If you use `PositionBackfill.seedCounter()` from `occurrent-eventstore-mongodb-position-backfill` after establishing
`<n>`, set `w=majority` in the tool's connection string. The method raises the counter to the event count plus
`counterSeedSlack`, 10,000 by default, if the counter is lower. It can fail on a nonnumeric counter.

After any of these writes, read the counter at majority. The read confirms the stored value and its type.
The evidence you gathered before the write is what establishes `<n>`.

```javascript
db.events_position.find({ _id: "dcb" }).readConcern("majority")
```

If the write returned a network or write concern error, read it back the same way because the write may have
succeeded. If the counter has the wrong type, follow the conversion or `$set` instructions and read it back again.
If the counter is missing or its integer value is below `<n>`, run the manual raise and read it back again.

Keep the writers stopped until the read-back shows an int32 or int64 at or above `<n>` and every other check in
[the restart rule](#the-restart-rule) passes.

#### Remaining event repairs

**A position that is still a string keeps `requireRepairedEvents` refusing.** That is every `POSITION_ALREADY_TAKEN`
event, and a `POSITION_NOT_A_NUMBER`, `POSITION_NOT_POSITIVE` or `POSITION_ABOVE_COUNTER` event whose position was
stored as a string. The first query in step 6 finds them. Deciding to live without the position changes nothing
while the string is there.

Before setting a position by hand, record the CloudEvent ID and source, the previous position as stored, and the
position your trusted records say to restore. If the event had no stored position, record that too. Keep this
record for step 7 and keep affected consumers paused until they complete that step.

```javascript
db.events.updateOne({ _id: ObjectId("<_id>") }, { $set: { position: NumberLong("<position>") } }, { writeConcern: { w: "majority" } })
```

Do this with the writers stopped and affected consumers paused and drained. Include the restored position when
you recheck `<n>` before the next counter write. Write this and the other hand fixes in this step at `w: "majority"`
so a failover cannot undo a fix that step 6 verified.

Without such a record, leave the string in place and turn `requireRepairedEvents` off once you have accepted the
loss. Removing the string does not help. A DCB event without a position is a `POSITION_LOST` event, which keeps the
store refusing all the same. An event without `dcbtags` and without a position looks like history written before
position existed, which is [damage this cannot find](#the-damage-this-cannot-find), and the position backfill would
give it a position it never had. If it is the oldest event, a store without DCB whose position is only on by default
also turns position off for the whole collection at its next startup.

When you set a position by hand, use the original position from your records. It has to be above zero, and the
unique `position` index refuses a value another event holds. Include the restored position when you recheck
`<n>` before changing the counter.

A store with `requireRepairedEvents` on refuses to start if a position is at or below zero. A store that writes
positions or has `requireRepairedEvents` on also refuses if a numeric position exceeds the counter. Check both
limits after the fix and run the third query again after the counter write. Read at majority as in step 6.

```javascript
db.events.find({ position: { $lte: 0 } })
db.events_position.findOne({ _id: "dcb" })
db.events.find({ position: { $gt: NumberLong("<counter>") } })
```

The first query should find nothing. The second returns the counter document. Fill in its `position` in the
third query, which should also find nothing.

**Write down the range this run reported before you do anything else.** The finished-run log line names it,
`Repaired positions ranged from X to Y`, or says `No position was repaired` when the run has nothing to report. A
resumed run can print a range here even though it repaired nothing itself, a batch a kill caught before this run
picked it back up put that range in the checkpoint before this run started, so do not read this line as proof the
run in front of you did the repairing. Step 7 says more about that. `result.minRepairedPosition()` and
`result.maxRepairedPosition()` hold the same two numbers, or both `null`. A run that finishes deletes its
checkpoint, so any further run starts with no range and reports only the positions it repaired itself. Step 7 needs
the range of every run you ran.

Keep every correction record for step 7. A later run may report the restored position if the event also needed its
tag array rebuilt. The run reports a range, so consult your correction records for the event ID and previous position.

**Then run the repair once more.** A `POSITION_ALREADY_TAKEN` event with DCB tags still has no tag array, because the
rejected update covered both fields together. Setting its position by hand makes it visible to position queries but not
to DCB reads, and it silences the startup warning, which then tells you nothing. Removing its position does not bring it
back to DCB reads either. `requireRepairedEvents` still refuses until the tag array is back. A second run rebuilds the
tag array. Keep the writers stopped for this run as well, and recheck `<n>` after it before changing the counter.
A plain stream event has no tag array to rebuild, so the run does nothing for it and the position you recorded
above is the only record of the fix.

The repair checks positions against the positive counter it reads during that run. After a raise, a rerun can
finish a string position conversion or a tag array rebuild that the earlier counter blocked.

The majority read-back confirms the counter write. The rerun checks whether the stored position is at or below
the counter it reads. Use your records to establish the original position before the write.

If you raise the counter higher than needed, the next append reserves positions above the raised value and
skips the numbers in between.

Keep the writers stopped and affected consumers paused through every pass.

1. Run the repair and write down its range, as above.
2. Recheck `<n>` against [the same evidence](#the-minimum-safe-counter-value), including records for positions
   restored since the last pass and any higher counter value you read back earlier. With a trusted `<n>`, raise
   the counter and read it back at majority.
3. Look at the unrecoverable events that run reported. If any is `POSITION_ABOVE_COUNTER` and its position is now at or
   below the counter you read back, or you have restored a position by hand since that run, go back to step 1 and run the
   repair again. Keep every run's range.
4. Stop when a run reports no `POSITION_ABOVE_COUNTER` event at or below the counter you last read back. That makes
   the loop stable and does not let the writers start. Go on to step 6.

A `POSITION_ABOVE_COUNTER` event whose position is still a string can stay above the final counter if you
decided to leave it, as step 5 describes.
If step 6 finds damage, follow [the restart rule](#the-restart-rule) before repeating this loop.

### 6. [you] Verify

Read at majority, so that nothing you see can be rolled back by a failover after you have trusted it. Run this first
in the shell, or put `readConcernLevel=majority` in the connection string:

```javascript
db.getMongo().setReadConcern("majority")
```

If the repair or a hand fix was written at `w: 1`, a failover can roll it back. Use a majority read to verify the
repair and complete [the restart checks](#the-restart-rule) before starting writers.

```javascript
const validPosition = { $cond: [{ $isNumber: "$position" }, { $and: [
  { $gt: ["$position", 0] },
  { $lte: ["$position", NumberLong("9223372036854775807")] },
  { $eq: ["$position", { $trunc: "$position" }] }] }, false] }
const stripped = "\u0009\u000A\u000B\u000C\u000D\u001C\u001D\u001E\u001F\u0020\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2008\u2009\u200A\u2028\u2029\u205F\u3000"
const lines = { $cond: [{ $eq: [{ $type: "$dcbtags" }, "string"] },
  { $cond: [{ $eq: ["$dcbtags", ""] }, [], { $split: ["$dcbtags", "\n"] }] }, []] }
const validTags = { $cond: [{ $and: [{ $eq: [{ $type: "$dcbtags" }, "string"] }, { $isArray: "$dcbTags" }] }, { $and: [
  { $allElementsTrue: [{ $map: { input: lines, as: "line", in: { $and: [
    { $ne: ["$$line", ""] },
    { $eq: ["$$line", { $trim: { input: "$$line", chars: stripped } }] }] } } }] },
  { $setEquals: ["$dcbTags", lines] }] }, false] }
db.events.countDocuments({ position: { $exists: true }, $expr: { $not: [validPosition] } })
db.events.countDocuments({ dcbtags: { $exists: true }, position: null })
db.events.countDocuments({ dcbtags: { $exists: true }, $expr: { $not: [validTags] } })
db.events.countDocuments({ dcbtags: { $exists: false }, dcbTags: { $exists: true } })
db.events.find({ $expr: validPosition }, { position: 1 }).sort({ position: -1 }).limit(1)
db.events_position.findOne({ _id: "dcb", $expr: { $in: [{ $type: "$position" }, ["int", "long"]] } })
```

`validPosition` holds for a positive integer that fits in a `long`, the only kind of position a store assigns.
`validTags` holds when every line of `dcbtags` is a tag with nothing around it that Java's `String.strip` removes,
and the tag array holds the same tags as those lines, in any order, and none when `dcbtags` is empty, which is what
every append writes. `stripped` lists the characters `String.strip` removes, since the default set of `$trim` differs
from it, a no-break space for one. The four counts should be `0`, except for the events step 5 left alone
deliberately. The first counts a `position` that is anything else, a string, `null`, `NaN`, an array or a fraction
included. The second counts a DCB event whose position is gone, whether the field is missing or holds `null`. The
third counts a DCB event whose tag array is missing, is not an array or holds other tags, and one whose `dcbtags` has
an empty line or whitespace around a tag. The fourth counts a tag array on an event without `dcbtags`, which DCB
reads return under tags the event does not have. The first
count can also find a plain stream event whose `position` holds `null`, which the repair neither reports nor fixes,
since nothing in the document says what it was. To set the position from your records, follow
[the hand-fix instructions](#remaining-event-repairs). If you accepted the loss, turn `requireRepairedEvents` off.

Run the last two queries in order. The `find` returns the highest position that matches `validPosition`, if
there is one. That position must be at or below the counter that `findOne` returns.

The `$type` expression in `findOne` checks the whole `position` field, so it skips doubles and arrays even if an
array contains an int32 or an int64. If it returns `null`, the counter document is missing or its `position` has
the wrong type.

After the restart checks, confirm that the startup warning is gone. If startup also resumes affected consumers,
complete step 7 first.

A position still stored as a string, which every `POSITION_ALREADY_TAKEN` event you accepted has, brings that warning
back on every start of a store that writes position.

A store that writes no position, one built with `withoutStreamPosition()` or one that turned position off over
unpositioned history, runs the damage check only while `requireRepairedEvents` is on. With the setting off it logs
no warning, so a quiet start there does not show that the damage is gone.

A store with `requireRepairedEvents` on refuses to start if it finds an event or a counter it cannot use. If you
decide to live with an event you left alone, follow step 5 before turning the setting off. If you fix the event by
hand, stop the writers, pause and drain affected consumers, and follow [the hand-fix instructions](#remaining-event-repairs).
Then apply the restart rule again from the top.

#### The restart rule

Keep affected consumers paused during these checks. The writers can restart only when the counter has room for
appends and all five checks pass.

1. You established `<n>` from trusted evidence as described in [The minimum safe counter value](#the-minimum-safe-counter-value).
2. The repair loop in step 5 is stable. Its last run reported no `POSITION_ABOVE_COUNTER` event at or below the counter
   you last read back, and you have restored no position by hand since that run.
3. The `findOne` above returns the counter at majority, with an int32 or int64 `position` at or above `<n>`.
4. On a majority read, the four counts are `0` apart from the events you accepted in step 5, and the `find`
   returns no position above the counter.
5. For every event an update or hand edit may have touched, use trusted records to establish its original
   position and verify that it matches what you read at majority. Check every such event, including positions
   below the maximum returned by the `find`. If the records show that an event had no position, verify that it
   still has none.

If you cannot identify all the events an update or hand edit may have touched, or if even one of their positions
cannot be established from trusted records, keep the writers stopped and affected consumers paused while you decide
how to recover.

If you find a mismatch, keep the writers stopped and affected consumers paused. If your records give you a position
to restore, record the CloudEvent ID and source, the previous position, and the restored position before following
the hand-fix instructions in step 5. Repeat the restart checks after the fix.

Once the checks pass, complete [step 7](#7-you-consumer-recovery-after-a-position-repair) before resuming affected
consumers. Check whether each corrected event changes the order in which the consumer applied events, even if the
restored position is above its checkpoint. Repair any state that depends on that order and account for effects that
already happened.

If starting the writers also starts affected consumers, complete step 7 before starting the application.

The four counts can be above `0` for events you accepted in step 5. Those include events with a position left
as a string and plain stream events whose `position` holds `null`. The counter still has to cover every
position that matches `validPosition`, and the records check still applies to every event an update or hand
edit may have touched.

If the repair or hand fixes were written at `w: 1`, a failover can roll back a restored position or a rebuilt tag
array after the tool reported success. The counter read-back and the `find` can both pass because the counter is
a different document and the `find` reads only valid numeric positions.

The four counts check for this damage. A position-based or DCB consumer can skip events if the damage is still
there when it starts.

If a check finds damage you did not accept, or a failover happened since the last run, keep the writers stopped
and affected consumers paused. Go back to step 1 of the loop in step 5 and run step 6 again from its first query.
Keep every run's range and every correction record.

<a name="7-you-recover-consumers-that-read-past-a-repaired-position"></a>

### 7. [you] Consumer recovery after a position repair

Keep normal delivery paused while you recover each affected consumer. Consumers still have their saved checkpoints
after the repair. A position-ordered stream read or position-based catch-up resumes strictly after the checkpoint, so it
skips repaired events at or below it and can redeliver a corrected event that moved above it.

#### Corrected events

Keep a record of every position correction with the CloudEvent ID and source, its previous position, and its
restored position. Use the restored positions you verified against trusted records in step 6. Keep the record for
each correction if you corrected the same event more than once.

For each affected consumer, look up each corrected event by ID and source in its processing records. Check whether
the consumer handled it, where it applied it, and which events it applied before or after it. The position it saw can
differ from the value you found before the repair. Compare the sequence with the corrected order, including
corrections whose restored positions are above the checkpoint.

Suppose a projection applied a status update at 40, applied another at 45, and checkpointed at 70. If the first
update belongs at 60, the status should come from that update. Catch-up from 70 skips both updates, so the projection
keeps the status from 45 until you repair its state.

If the move changes the order and the consumer's state depends on it, restore state from before the earlier of
the previous and restored positions and replay in corrected order, or reconcile the state against that same
corrected history. Include any earlier position where the consumer actually applied the event. For several
corrections, start before the earliest affected position. If the old position or applied order is uncertain, use
a starting point you can verify is before any affected work, rebuilding from the beginning if needed.

When rebuilding state, apply each event in corrected order even if its external effect already happened.
Use durable deduplication by CloudEvent ID and source or a written reconciliation plan to prevent repeated
effects such as emails or payments. Let pending effects run.

If the records can't establish which effects happened, keep the consumer paused until you resolve that.
Leave the safeguards in place for redelivery after resume.

#### Repaired events a consumer may have missed

`result.minRepairedPosition()` and `result.maxRepairedPosition()`, the same two numbers the finished-run log line
prints, bound the position of every event that one run repaired and could read a position for.

Use the range from every repair run. A finished run deletes its repair checkpoint, so the next run starts with an
empty range. Each finished run logs either `Repaired positions ranged from X to Y` or `No position was repaired`.

Suppose the first run repairs positions 100 to 5000. You restore a DCB event to 7000 by hand, and the second run
reports 7000 to 7000 after rebuilding its tag array. If you use only the second range, you miss consumers that
skipped events in the first range and checkpointed below 7000.

A run that was killed and resumed reports a range that still covers everything it repaired, and can also name a
position it turns out not to have. The checkpoint records the batch it is about to touch, widened to every position
that batch might write, before touching it, not only the batch it just finished, so every position the run actually
repairs sits inside one checkpointed range or another, whichever batch a kill happens to catch. If a kill falls
between the two writes, that wider value is what a resume starts from, so a range from a run that had to resume can
be wider than what it actually repaired, one bound by a position an operator's own hand-set fix collided with, say.
The wider direction is the safe one. It can send you to check a consumer that turns out fine, never the other way
around. Resume it and read its result the way you would any other run's.

A position in one of those ranges can be one the repair restored, or one that was already correct on an event only its
tag array needed rebuilding for, which is what a run after a hand-set fix on an event with DCB tags can look like.

Both numbers are `null` when a run touched nothing with a readable position, whether because it found nothing to
repair or because every event it touched had a position step 5 left you to deal with by hand.

Treat each restored position in your correction records as a range of its own, even if a run also reported it.
If every run reported `null` and you have no correction records, there are no ranges to query.

Read the checkpoint left after you drained each consumer. If it is at or above the lowest position across the ranges,
the consumer may have missed an event and needs the replay or reconciliation below. If it is below every range,
position-based catch-up can read those events after recovery. Complete the corrected-event checks in either case.

Decide between replaying and reconciling before starting recovery. Replay delivers every event from the restart
point onward, so the safeguards for effects already performed must cover that whole part of the history.

If you can replay without repeating effects that already happened, restore state and checkpoint to a point below
the lowest position it may have missed, or rebuild it from the beginning. Use an earlier point if the corrected-event
checks require it. Replay in corrected order with normal delivery still paused.

If you can't prevent replay from repeating effects, use the reconciliation below to identify the events the
consumer actually missed.

Read each range directly, one query per range rather than one query spanning all of them, so you do not read the
stretch between two of them that nothing touched. A position you set by hand is a range with the same number at both
ends.

Cap these queries at the consumer's current checkpoint to find events that ordinary catch-up would skip. If a
corrected event is above that limit, check it by ID and source as described under [Corrected events](#corrected-events).

```javascript
db.events.find({ position: { $gte: NumberLong("<minRepairedPosition>"),
                             $lte: NumberLong("<maxRepairedPosition, or the checkpoint if that is lower>") } })
         .sort({ position: 1 })
```

These queries return candidates rather than only repaired events. A range is a floor and a ceiling, so it also returns
every event sitting between the two that the run left alone because nothing was wrong with it.

The ranges can overlap, so combine the results by event ID and source and sort them by position before feeding
any events into the consumer.

If the missed events can be applied without changing the order the state depends on, feed each missed event into
the consumer once, by hand or with a targeted script, and leave the checkpoint where it is. If inserting a missed
event changes the order the state depends on, rebuild from before that event or reconcile the state against the
corrected order as described above.

Before resuming, verify that the recovered state matches the checkpoint you will resume from and that any work
still owed will be delivered. If you advance the checkpoint during recovery, account for every event through
that position. Keep the consumer paused if you can't verify its state or account for its work.

The quotes in `NumberLong("...")` matter once a store's position passes 2^53, since JavaScript holds an unquoted
number as a double, and a comparison against a `position` that large silently rounds.

## The damage this cannot find

Two kinds of damage are invisible to both the tool and the queries above, and both come from an update function
that returned a replacement event built from scratch.

If it dropped the `dcbtags` extension, the stored document no longer looks like a DCB event. Nothing distinguishes
it from an ordinary stream event, so nothing counts it and nothing repairs it. If the extension was replaced rather
than dropped, the tool rebuilds the tag array from the replacement tags, because that is all the document has left.

If the event was a plain stream event and the replacement dropped its `position`, the document has neither a
`position` nor `dcbtags`, so it looks exactly like history written before position existed. This case reaches a store
that never used DCB. Your store warns about it as an un-backfilled event, and running the position backfill on it
assigns a position it never had, which nothing undoes. Every backfill message points at this runbook for that reason.
If you called `updateEvent` on 0.33.0 or earlier and you also have events without a position, decide from your own
records which is which before you backfill.

If you know you ran an update function that built replacement events from scratch over DCB events, compare against
an external record of what those events should be. The store cannot tell you.

## The repairs this cannot verify

A position the tool restores is the value the document holds, not one it can check. The old write-back kept whatever
position the update function returned, so a function that set `position` itself left that number behind as a string
like any other. Three of those still get caught. A value another event already holds is refused by the unique index,
one that is zero or negative is reported as `POSITION_NOT_POSITIVE`, and one above the store's counter is reported as
`POSITION_ABOVE_COUNTER`. What is left is a positive value inside the assigned range that happens to be free, in a gap
in the sequence for instance, and nothing distinguishes it from the event's own. The tool converts it to a number,
counts a repair and reports nothing, because nothing in the store records what the position was.

The queries in step 6 can all pass with that wrong position. Keep affected consumers paused while you compare the
positions with trusted records and recover the consumers. [The restart rule](#the-restart-rule).

## Rollback considerations

There is nothing to roll back in the tool itself. Once you have verified the repair, 0.33.0 can read the repaired
events. Complete [consumer recovery](#7-you-consumer-recovery-after-a-position-repair) before resuming affected
consumers after a downgrade.

A replica set failover is a different rollback, and the counter raise in step 5 is the write it can hurt. See that step
for why the writers are stopped, and see [the restart rule](#the-restart-rule) for what has to pass before they
start.

Rolling back to 0.33.0 does bring back the defect. Calling `updateEvent` there damages events again, including ones
you just repaired.
