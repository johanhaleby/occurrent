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

Before the first repair write, stop every writer and consumer of the affected store, including those in other
applications. Wait for in-flight writes and consumer work to finish and for any resulting checkpoints to be saved.

Keep them stopped through automated runs, retries, hand fixes and counter repairs. Restart them only after
[position verification](#6-you-verify) and [consumer recovery](#7-you-consumer-recovery-after-a-position-repair).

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
any events, follow [the restart rule](#the-restart-rule) even when both counts are `0`.

An update function that returned a replacement event built from scratch, without the `dcbtags` extension, left a
document that matches neither query and that looks like an ordinary stream event. If you ran one of those over
DCB events, see [the damage this cannot find](#the-damage-this-cannot-find).

A store that writes positions checks the [position counter](#position-counter-repair) at startup. With the
default settings, if the counter check passes and the store finds a position stored as a string, it logs a
warning that points to this runbook. Run the tag query yourself to check for missing tag arrays.

Set `EventStoreConfig.Builder.requireRepairedEvents(true)` if you would rather the store refused to start than kept
accepting conditional appends against a damaged event. It is off by default.

With the setting on, the store checks event positions, tag fields and the counter at startup, including the damage
both queries above find. A startup that finds no damaged event reads the whole collection. The checks run even on a
store that turned position off over unpositioned history.

On a store that writes no positions with the setting off, run both queries yourself.

The store can still refuse after a repair run if the tool could not fix an event. Step 5 covers the remaining fixes.

### 2. [tool] Take a report

You can run the read-only report while the store is online. It returns two counts, how many events the repair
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
  "mongodb://localhost:27017/?w=majority" my-database events report
```

`eventsWithLostPosition` is the number worth pausing on. Those events cannot get their position back, and step 5
covers what to do about them.

### 3. [you] Take a backup

The repair writes to your event collection. Take whatever backup you would take before any other write to it. This
is ordinary caution rather than a specific known risk, and the tool has no undo.

### 4. [tool] Run the repair

Before calling `run()` or using the `repair` command, confirm that every writer and consumer of the affected store
is stopped and that in-flight work has finished.

For events the run can restore, keep the CloudEvent ID and source and the pre-repair position, including strings
and missing values. The tool reports a range, so compare this record with the positions verified in step 6 to
identify individual events for step 7.

Use majority write concern for the repair. A failover can roll back a repair written at `w: 1`.

```java
UpdateEventRepairOptions options = UpdateEventRepairOptions.defaults()
        .withBatchSize(1000)
        .withThrottleMillis(200);
UpdateEventRepairResult result = new UpdateEventRepair(database.withWriteConcern(WriteConcern.MAJORITY), "events", options).run();
```

From the command line, use `repair`.

```bash
java -jar occurrent-eventstore-mongodb-update-event-repair-<version>-cli.jar \
  "mongodb://localhost:27017/?w=majority" my-database events repair
```

Run one instance of the repair at a time. Two concurrent runs share a checkpoint, so the first to finish can
delete it while the other is still running.

Allow time for a collection scan. Finding an event whose tag array does not hold its tags cannot use an index.

If the process is interrupted, keep the store's writers and consumers stopped and run the tool again.
It resumes from its checkpoint.

The run retries the errors the MongoDB driver retries a read or a write on, as MongoDB's retryable reads and
retryable writes specifications define them, with a backoff that grows to 2 seconds and no limit on attempts. That is
a lost connection, a cleared connection pool, an error labelled `RetryableWriteError`, a command or write concern
error with one of the codes those specifications list, and a failure to authenticate that one of those caused. A
primary stepping down and a server shutting down are two of the listed codes. Each retry is logged at WARN with the
error that caused it. Any other error ends the run at once, a user without the privileges the run needs for instance,
and so does finding no server before the driver's server selection timeout runs out. Fix the cause and run it again,
and it resumes from the checkpoint.

### 5. [you] Deal with what could not be repaired

Keep writers and consumers stopped while you make these fixes and rerun the repair.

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
hand or accept that it stays outside position-ordered reads. If you leave the string, follow
[the restart rule](#the-restart-rule) before starting with `requireRepairedEvents` off.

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

`MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` check the counter at startup if they
write positions or if `requireRepairedEvents` is on. On the primary, they read the positions and then the
counter, once at majority read concern and once at local read concern.

At each read concern the counter must be a nonnegative BSON int32 or int64 and at least as high as every position
visible to that read. The store compares an integer string by its value, so `"10"` is above `"9"`, and skips
array fields. A store that writes positions checks the counter even when `requireRepairedEvents` is off.

The local counter must also be at least the counter read at majority. This check still applies if you deleted
the highest positioned events or if no positioned events remain.

A store can start, read and replay its events with a valid counter at `Long.MAX_VALUE`. If a batch needs more
positions than remain, the store throws `IllegalStateException` before it changes the counter or writes an event.

A counter at `Long.MAX_VALUE - 1` has room for one more event. A batch of two fails and the last position remains
available for a later append.

A missing counter document counts as zero at startup. A new collection can start with no counter. A single event
with position `"1"` is enough to make startup fail with no counter.

After a lowered counter reaches a majority, it can pass startup if it still covers every surviving event.
The next append can then reuse a position a consumer already read past.

A DCB read can return the counter as `lastSequencePosition` even if an append reserved that position and failed.
Deleting events preserves the counter value, so the highest surviving position can be below both the old
counter and a consumer's checkpoint.

##### The minimum safe counter value

Before collecting checkpoints or changing the counter, confirm that every writer and consumer of the affected
store is stopped and that in-flight work has finished.

Establish and record a trusted minimum `<n>` before changing the counter. Use the largest of the bounds you
establish for these three values:

1. The highest position in the event collection, including positions stored as integer strings and any position
   you restored by hand.
   Use an event position for `<n>` only if your records explain why that event has that position. If they
   don't, decide how to recover before changing the counter.
2. Every position any consumer recorded for this store, including `lastSequencePosition`. Check where each
   consumer keeps its position, including checkpoint stores outside the event database and records for consumers
   that are offline.
3. Every value the counter ever held, including reservations for failed appends and positions of deleted events.
   Read the current counter on the primary at local and majority read concern. Include those values and any
   earlier copies, such as the one left behind by a rename.
   For a double or `Decimal128`, round up the higher of the stored value and the value read through a double.

After the position repairs in this pass, run these queries on the primary. Repeat both with
`readConcern("local")`. The first returns the highest BSON numeric position. The second lists positions
still stored as strings.

```javascript
db.events.find({ $expr: { $isNumber: "$position" } }, { position: 1 }).sort({ position: -1 }).limit(1).readConcern("majority")
db.events.find({ $expr: { $eq: [{ $type: "$position" }, "string"] } }, { position: 1 }).readConcern("majority")
```

Compare integer strings by their exact integer values. Find the highest position across both queries and both
read concerns, and check it against your records before using it for `<n>`.

If a position exceeds the largest int64, follow [the hand-fix instructions](#remaining-event-repairs) to record
the correction and restore the original value before proceeding.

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

Empty results for the event queries or the absence of a local checkpoint tell you nothing about the old bounds.
Use `0` only if you know this store has never assigned a position, held a higher counter or had a position
recorded by a consumer.

**If trusted evidence is missing for any bound, keep writers and consumers stopped.** Recover records that establish
the missing bound before converting, replacing or seeding the counter. If the highest surviving event is at 110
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
`$max`, with the same trusted `<n>` and majority write concern.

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

#### Remaining event repairs

**A position that is still a string keeps `requireRepairedEvents` refusing.** That is every `POSITION_ALREADY_TAKEN`
event, and a `POSITION_NOT_A_NUMBER`, `POSITION_NOT_POSITIVE` or `POSITION_ABOVE_COUNTER` event whose position was
stored as a string. The first query in step 6 finds them. Deciding to live without the position changes nothing
while the string is there.

Before setting a position by hand, record the CloudEvent ID and source, the previous position as stored, and the
position your trusted records say to restore. If the event had no stored position, record that too. Keep this
record for step 7.

```javascript
db.events.updateOne({ _id: ObjectId("<_id>") }, { $set: { position: NumberLong("<position>") } }, { writeConcern: { w: "majority" } })
```

Write this and the other hand fixes in this step at `w: "majority"`. Include the restored position when you
recheck `<n>` before the next counter write.

If you leave a string after accepting the loss of that event from position-ordered reads, turn
`requireRepairedEvents` off only after you meet [the restart rule](#the-restart-rule). A store that writes positions
still refuses startup if the string holds an integer above the counter.

Keep the stored position as evidence. A DCB event with its position removed counts as `POSITION_LOST`. An event
without `dcbtags` and without a position looks like history written before position existed, and the backfill
would give it a position it never had. If it is the oldest event, a store without DCB whose position is on by
default also turns position off for the whole collection at startup.
[Damage the repair cannot find](#the-damage-this-cannot-find).

When you set a position by hand, use the original position from your records. It has to be above zero, and the
unique `position` index refuses a value another event holds. Include the restored position when you recheck
`<n>` before changing the counter.

A store with `requireRepairedEvents` on refuses to start if a position is at or below zero. After a hand fix,
check for nonpositive BSON numeric positions at majority. The query should return no events.

```javascript
db.events.find({ position: { $lte: 0 } }).readConcern("majority")
```

After the counter write, [verify the counter and positions at both read concerns](#counter-verification).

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
tag array. Recheck `<n>` after the run before changing the counter.
A plain stream event has no tag array to rebuild, so the run does nothing for it and the position you recorded
above is the only record of the fix.

The repair checks positions against the positive counter it reads during that run. After a raise, a rerun can
finish a string position conversion or a tag array rebuild that the earlier counter blocked.

The majority read-back confirms the counter write. The rerun checks whether the stored position is at or below
the counter it reads. Use your records to establish the original position before the write.

If you raise the counter higher than needed, the next append reserves positions above the raised value and
skips the numbers in between.

1. Run the repair and write down its range, as above.
2. Recheck `<n>` against [the same evidence](#the-minimum-safe-counter-value), including records for positions
   restored since the last pass and any higher counter value you read back earlier. With a trusted `<n>`, raise
   the counter and read it back at majority.
3. Look at the unrecoverable events that run reported. If any is `POSITION_ABOVE_COUNTER` and its position is now at or
   below the counter you read back, or you have restored a position by hand since that run, go back to step 1 and run the
   repair again. Keep every run's range.
4. When a run reports no `POSITION_ABOVE_COUNTER` event at or below the counter you last read back, go on to step 6.

A `POSITION_ABOVE_COUNTER` event whose position is still a string must also be covered by the final counter.
If the counter cannot cover it, keep writers and consumers stopped until you can restore the position
from trusted records.
If step 6 finds damage, follow [the restart rule](#the-restart-rule) before repeating this loop.

### 6. [you] Verify

Read at majority, so that nothing you see can be rolled back by a failover after you have trusted it. Run this first
in the shell, or put `readConcernLevel=majority` in the connection string:

```javascript
db.getMongo().setReadConcern("majority")
```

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
[the hand-fix instructions](#remaining-event-repairs). If you accepted the loss, follow
[the restart rule](#the-restart-rule) before starting with `requireRepairedEvents` off.

#### Counter verification

On the primary, repeat [the two position queries](#the-minimum-safe-counter-value) at majority and local read
concern. At each read concern, run the counter query after the position queries.

```javascript
db.events_position.find({ _id: "dcb", $expr: { $in: [{ $type: "$position" }, ["int", "long"]] } }).readConcern("majority")
```

The `$type` expression checks the whole `position` field, so it skips doubles and arrays even if an
array contains an int32 or an int64. If the query returns no document, the counter is missing or its `position` has
the wrong type.

At each read concern, check that the counter is at least `<n>` and at least as high as every position visible
to that read, including the integer values of any strings. Check that the local counter is at least the majority
counter.

#### The restart rule

Keep every writer and consumer stopped. Complete these five checks before you recover consumers in step 7.

1. You established `<n>` from trusted evidence as described in [The minimum safe counter value](#the-minimum-safe-counter-value).
2. The repair loop in step 5 is stable. Its last run reported no `POSITION_ABOVE_COUNTER` event at or below the counter
   you last read back, and you have restored no position by hand since that run.
3. [Counter verification](#counter-verification) passes for both majority and local reads.
4. On a majority read, the four counts are `0` apart from the events you accepted in step 5.
5. For every event an update or hand edit may have touched, use trusted records to establish its original position.
   Verify that it matches what you read at majority, including positions below the highest one found during
   counter verification. If the records show an event had no position, verify that it still has none.

If you cannot identify all the events an update or hand edit may have touched, or if even one of their positions
cannot be established from trusted records, keep writers and consumers stopped while you decide how to recover.

If you find a mismatch and your records give you a position to restore, follow the hand-fix instructions in step 5.
Repeat the restart checks after the fix.

Restart writers and consumers only after these checks pass and [consumer recovery](#7-you-consumer-recovery-after-a-position-repair)
is complete. Restart writers on 0.34.0 or later so `updateEvent` preserves repaired positions and tags. If the
counter is at `Long.MAX_VALUE`, keep writers stopped.

The four counts can be above `0` for events you accepted in step 5, including plain stream events whose
`position` holds `null` and events whose position is still a string. Counter verification and the records
check still apply.

If the repair or hand fixes were written at `w: 1`, a failover can roll back a restored position or a rebuilt tag
array after the tool reported success. Counter verification can still pass if the counter covers the
old position.

The four counts check for this damage. A position-based or DCB consumer can skip events if the damage is still
there when it starts.

If a check finds damage you did not accept, or a failover happened since the last run, go back to step 1 of the
loop in step 5 and run step 6 again from its first query.
Keep every run's range and every correction record.

<a name="7-you-recover-consumers-that-read-past-a-repaired-position"></a>

### 7. [you] Consumer recovery after a position repair

Recover consumers offline with writers and normal delivery stopped. A position-ordered stream read or position-based
catch-up resumes after its saved checkpoint, so it skips repaired events at or below it and can redeliver a corrected
event that moved above it.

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

If the records can't establish which effects happened, resolve that before completing recovery.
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
Use the full reported range for recovery, including any extra positions from the checkpoint.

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
checks require it. Replay in corrected order with normal delivery stopped.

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

Finish recovery by verifying that each recovered state matches its resume checkpoint and that any work still owed
will be delivered. If you advance a checkpoint during recovery, account for every event through that position.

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

The queries in step 6 can all pass with that wrong position. Compare positions with trusted records before you
recover consumers. [The restart rule](#the-restart-rule).

## Rollback considerations

The tool has no undo. Calling `updateEvent` on 0.33.0 can damage repaired events again. Follow
[the restart rule](#the-restart-rule) before returning the store to service.
