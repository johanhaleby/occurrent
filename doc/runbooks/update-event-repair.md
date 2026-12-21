# Runbook: repairing events damaged by `updateEvent` before 0.34.0

## Who this is for

You run an existing MongoDB event store, you are upgrading to 0.34.0 from 0.33.0 or earlier, and your application
called `EventStoreOperations.updateEvent` at some point while running one of those versions.

If you never called `updateEvent`, nothing in your store is damaged and you can stop reading.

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
the collection holds none of the damage `updateEvent` left that this tool can find. The checks in step 6 also cover
damage from elsewhere, a position or tag array edited by hand for instance. That is not quite the same as not being affected. An update function that returned a replacement event
built from scratch, without the `dcbtags` extension, left a document that matches neither query and that nothing
can tell apart from an ordinary stream event. If you know you ran one of those over DCB events, read "The damage
this cannot find" below before you stop. Otherwise the rest of this runbook does not apply to you.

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

It can run against a live store, but every instance writing to that collection has to be on 0.34.0 first. The repair
walks `_id` order once and never goes back, so an instance still on 0.33.0 or earlier that calls `updateEvent` on an
event the walk has already passed damages it again, and the run finishes reporting a collection it has left broken.
Finish the deploy, or stop the writers, before you start.

The repair sets no write concern, so its writes get the one your connection string and server give them. On a
primary-secondary-arbiter set that can be `w: 1`, and a failover can then roll back a repaired event to its damaged
form. Add `w=majority` to the connection string you give the tool, and read the result at majority in step 6.

Raise `throttleMillis` to leave more room for production traffic. Run one instance at a time, since two concurrent
runs share one checkpoint document and would resume from the wrong place.

Both the report and the repair read the whole collection, because finding an event whose tag array does not hold
its tags cannot use an index. Neither is expensive in writes, but on a large store give them a quiet period.

If the process is killed part way, run it again. It resumes from a checkpoint document, the events it already
repaired stay repaired, and it only touches events that still look damaged, so a repeated run cannot double-apply
anything.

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

**`POSITION_ABOVE_COUNTER`.** The stored position is above the store's position counter, the highest position it ever
handed out, so the store never assigned it. DCB reads and reads in position order stop at that same counter, so
they skip the event, and a later append reaching that number would collide with it. Treat it the way
you treat `POSITION_LOST`. The tag array is repaired even so. Without a counter document, or with a counter that is
not the int32 or int64 every writer stores, the repair has no ceiling to compare against and never reports this.
Fix the counter as described below.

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

**Position counter repair.** `MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` check the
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

A missing counter document counts as zero. A new collection can start with no counter, but an event
collection renamed without its `_position` collection cannot start if it already holds positive positions.
With a missing or low counter, reads in position order skip positions above the counter and the next
append can reserve a position an event already holds.

No command in this runbook puts the counter below any value the stores have read from it. A DCB read returns the
counter as `lastSequencePosition`, so a consumer may have recorded any such value, including positions no event holds
because the append that reserved them failed. Were the counter lowered below such a value, the next appends would
take positions that consumer has already read past, and it would never see their events.

The startup check compares the counter with the positions of events still stored. If you lower the counter by
hand to match the highest position that remains after deleting events and the write reaches a majority before
restart, the store starts and the next append reuses positions a consumer may have already read past.

The counter has to end at or above the highest position any event holds, and a writer that starts while it is lower
can reserve a position an event already holds, or one a consumer has read past. So the raise comes last. Stop every
application that writes to the store before the first position repair in this step, and keep them stopped through
every one of them: the hand fixes below, including each string position you restore, and the second run of the
repair. Raise the counter only after the last of them. The writers start only under [the restart rule](#the-restart-rule)
at the end of step 6, which includes the read-back below. A position repaired after the raise can sit above the
counter, so if one is, run the commands below again. A raise can also make a position the repair rejected eligible, which the repeat loop after
the second run handles. The raise is a write like any other. If the primary steps down before it reaches
a majority of the members, the new primary can come up with the old counter. If a counter reset is visible only
on the primary, the startup check can still read the earlier counter at majority.
A consumer can have a checkpoint beyond the highest stored position. It never sees a new event written at or
below that checkpoint.
Write the raise with `w: "majority"` yourself, as below. MongoDB 5.0 and later default to `w: "majority"` on most
replica sets. A primary-secondary-arbiter set can default to `w: 1`, and a connection string or a server default
can change the write concern.

After the last position repair, turn a double or `Decimal128` counter into an int64, find the highest position an
event holds, and raise the counter to at least `<n>`. The `find` reads only numeric positions, so it sees a string
position you restored by hand as the number it now is and skips any positions still stored as strings.

```javascript
db.events_position.updateOne({ _id: "dcb", $expr: { $in: [{ $type: "$position" }, ["double", "decimal"]] } }, [{ $set: { position: { $toLong: { $ceil: { $max: ["$position", { $toDouble: "$position" }] } } } } }], { writeConcern: { w: "majority" } })
db.events.find({ $expr: { $isNumber: "$position" } }, { position: 1 }).sort({ position: -1 }).limit(1)
db.events_position.updateOne({ _id: "dcb" }, { $max: { position: NumberLong("<n>") } }, { upsert: true, writeConcern: { w: "majority" } })
```

Then read the counter back at majority. It has to show at least `<n>` as an int32 or an int64. A counter that was already an int32 at or above `<n>` stays an int32,
which the stores accept:

```javascript
db.events_position.find({ _id: "dcb" }).readConcern("majority")
```

A write acknowledged at `w: "majority"` cannot roll back, and a majority read returns only data that cannot either, so
a value read this way is one every later primary holds. If the update returns an error, such as a write concern or
network error after a failover, its outcome is unknown. Run the read-back, and run the update again if the counter is
below `<n>`. The update is safe to repeat. A read without `readConcern("majority")` can show a value that is still
rolled back afterwards, so a plain read of the counter, in the `find` above or in step 6, does not show that the raise
is there to stay.

The first update uses `$type` inside `$expr` to check the type of the whole `position` field. An array containing
a double or `Decimal128` stays out of the conversion.

The stores read a `Decimal128` through a double, which above 2^53 can give a different number. The update keeps the
higher of the stored value and the one the stores read, rounding a fraction up, or fails and changes nothing.

`<n>` is at least every value the stores may have read from the counter. If the highest stored position
exceeds the largest int64, restore the event's position from your records before raising the counter.
The minimum covers the highest position the `find`
returns, every position a consumer recorded, and the value of the counter and of any old copy of it, such as the one
a rename left behind, taking for one that is not an int32 or an int64 the value the first update gives for it. `0` is
enough when there is none of these. If any of those values is `Long.MAX_VALUE`, the counter is exhausted and
the store cannot take appends again. It cannot be repaired in place. Lowering the counter could reuse positions
that a consumer has already read past.

A value above what is needed only skips some positions, which every store already allows. `upsert` creates the
counter document when there is none, and `$max` never lowers the counter. Each update changes one document
atomically, so two of them cannot interleave. That makes them safe against each other, and it does not make them safe
against a rollback, which is why the writers are stopped. Keep the quotes in `NumberLong("<n>")`. mongosh stores a
bare number outside the int32 range as a double, which the stores refuse, and JavaScript rounds an unquoted number
above 2^53 before `NumberLong` sees it.

If the counter is still not a whole number the store accepts after that, which its next startup still refuses, replace
it with `$set: { position: NumberLong("<n>") }` in place of `$max`, with the same `<n>`, the same
`writeConcern: { w: "majority" }`, the writers still stopped and the same read-back.

`PositionBackfill.seedCounter()` from `occurrent-eventstore-mongodb-position-backfill` runs the same `$max` with
`upsert`, to the number of events plus its `counterSeedSlack`, 10,000 by default, and fails on a counter document
whose `position` is not a number. It sets no write concern of its own, so the write has the one the collection and the
connection string give it, which on a primary-secondary-arbiter set can be `w: 1`. Set `w=majority` in the connection
string you give it, stop the writers while it runs, and make the same read-back afterwards. That is enough only when the highest stored position is no higher than that sum.
A store reserves positions before the append's transaction starts, so an append that then fails or is refused never
uses the positions it reserved, and deleting an event does not change the counter. On a store where that happened
often enough, the highest position is above the number of events plus the slack, so run the `find` above and
compare before relying on `seedCounter()`.

The last two queries in step 6 say whether the counter now covers the highest position, and the store's next
startup says whether it can use it.

**A position that is still a string keeps `requireRepairedEvents` refusing.** That is every `POSITION_ALREADY_TAKEN`
event, and a `POSITION_NOT_A_NUMBER`, `POSITION_NOT_POSITIVE` or `POSITION_ABOVE_COUNTER` event whose position was
stored as a string. The first query in step 6 finds them. Deciding to live without the position changes nothing
while the string is there. Set the position your own records say it had:

```javascript
db.events.updateOne({ _id: ObjectId("<_id>") }, { $set: { position: NumberLong("<position>") } }, { writeConcern: { w: "majority" } })
```

Do this with the writers still stopped, and raise the counter afterwards, so that `<n>` covers the position you
restore. Write this one and the other hand fixes in this step at `w: "majority"` too. A fix that a failover rolls back leaves
the event as it was, and a check on the old primary can have passed before that. Step 6 reads at majority to catch it.

Without such a record, leave the string in place and turn `requireRepairedEvents` off once you have accepted the
loss. Removing the string does not help. A DCB event without a position is a `POSITION_LOST` event, which keeps the
store refusing all the same. An event without `dcbtags` and without a position looks like history written before
position existed, which is [damage this cannot find](#the-damage-this-cannot-find), and the position backfill would
give it a position it never had. If it is the oldest event, a store without DCB whose position is only on by default
also turns position off for the whole collection at its next startup.

**A position you set by hand has to be one the store could have assigned.** It has to be above zero, no other event
may hold it, and the counter has to cover it after you raise the counter for the last fix. The unique `position`
index refuses a value another event holds.

A store with `requireRepairedEvents` on refuses to start if a position is at or below zero. A store that writes
positions or has `requireRepairedEvents` on also refuses if a numeric position exceeds the counter. Check both
limits after the fix and run the third query again after the counter raise.

```javascript
db.events.find({ position: { $lte: 0 } })
db.events_position.findOne({ _id: "dcb" })
db.events.find({ position: { $gt: NumberLong("<counter>") } })
```

`events_position` is your event collection name followed by `_position`. The first query should find nothing. The
second returns the counter document, whose `position` field is the counter, and the third, with that value filled
in, should find nothing either.

**Write down the range this run reported before you do anything else.** The finished-run log line names it,
`Repaired positions ranged from X to Y`, or says `No position was repaired` when the run has nothing to report. A
resumed run can print a range here even though it repaired nothing itself, a batch a kill caught before this run
picked it back up put that range in the checkpoint before this run started, so do not read this line as proof the
run in front of you did the repairing. Step 7 says more about that. `result.minRepairedPosition()` and
`result.maxRepairedPosition()` hold the same two numbers, or both `null`. A run that finishes deletes its
checkpoint, so any further run starts with no range and reports only the positions it repaired itself. Step 7 needs
the range of every run you ran.

**Write down every position you set by hand as well, because the repair will usually never mention it again.**
Setting a position by hand is itself what stops an event looking damaged, so after the fix it matches neither half of
what the repair looks for and no later run reports it. A `POSITION_ALREADY_TAKEN` event with DCB tags can still come
back, because the rejected update left its tag array unwritten too. Working out which of your fixes fall that way buys
you nothing, so record every position you set. Step 7 needs them from you.

**Then run the repair once more.** A `POSITION_ALREADY_TAKEN` event with DCB tags still has no tag array, because the
rejected update covered both fields together. Setting its position by hand makes it visible to position queries but not
to DCB reads, and it silences the startup warning, which then tells you nothing. Removing its position does not bring it
back to DCB reads either. `requireRepairedEvents` still refuses until the tag array is back. A second run rebuilds the
tag array. Keep the writers stopped for this run as well, and raise the counter after it, so that nothing
it writes can end above the counter. A plain stream event has no tag array to rebuild, so the run does nothing for it and the position you
recorded above is the only record of it.

**Repeat until the counter and the repair agree.** The repair rejects a position above a positive counter as
`POSITION_ABOVE_COUNTER`, and it reads the counter as it stands during that run. A counter that is still stale when the
run starts therefore rejects a string, or a tag array rebuild, that the raised counter would have accepted, and a higher
numeric position you restored by hand can be what raises the counter far enough. So the raise does not end the work. The
writers stay stopped through all of it, and the loop is:

1. Run the repair and write down its range, as above.
2. Raise the counter to `<n>` and read it back at majority, as above.
3. Look at the unrecoverable events that run reported. If any is `POSITION_ABOVE_COUNTER` and its position is now at or
   below the counter you read back, or you have restored a position by hand since that run, go back to step 1 and run the
   repair again. Keep every run's range.
4. Stop when a run reports no `POSITION_ABOVE_COUNTER` event at or below the counter you last read back. That makes
   the loop stable and does not let the writers start. Go on to step 6.

Each pass either raises the counter or finishes, and the counter only grows, so the loop ends. A `POSITION_ABOVE_COUNTER`
event still above the final counter is one you decided to leave, as step 5 describes. If a check in step 6 finds
damage, it sends you back to step 1 of this loop, as [the restart rule](#the-restart-rule) says.

### 6. [you] Verify

Read at majority, so that nothing you see can be rolled back by a failover after you have trusted it. Run this first
in the shell, or put `readConcernLevel=majority` in the connection string:

```javascript
db.getMongo().setReadConcern("majority")
```

If the repair or a hand fix was written at `w: 1`, a failover can roll it back. Use a majority read to verify the
repair. If a count below is above `0`, follow [the restart rule](#the-restart-rule).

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
since nothing in the document says what it was. Set the position your own records say it had, or turn
`requireRepairedEvents` off once you have accepted the loss.

Run the last two queries in order. The `find` returns the highest valid position, if there is one. That position
must be at or below the counter that `findOne` returns.

The `$type` expression in `findOne` checks the whole `position` field, so it skips doubles and arrays even if an
array contains an int32 or an int64. If it returns `null`, the counter document is missing or its `position` has
the wrong type.

Once the restart rule is met and the application is running, confirm the startup warning is gone, unless step 5
left an event alone on purpose. A position still stored as a string, which every `POSITION_ALREADY_TAKEN` event you
accepted has, brings that warning back on every start of a store that writes position.

A store that writes no position, one built with `withoutStreamPosition()` or one that turned position off over
unpositioned history, runs the damage check only while `requireRepairedEvents` is on. With the setting off it logs
no warning, so a quiet start there does not show that the damage is gone.

A store with `requireRepairedEvents` on refuses to start if it finds an event or a counter it cannot use. If you
decide to live with an event you left alone, follow step 5 before turning the setting off. If you fix the event by
hand, stop the writers first, raise the counter after the fix and apply the restart rule again from the top.

#### The restart rule

This is the only condition for starting the writers, and every other paragraph in this runbook points here. Start them
only when all of these hold at once:

1. The repair loop in step 5 is stable. Its last run reported no `POSITION_ABOVE_COUNTER` event at or below the counter
   you last read back, and you have restored no position by hand since that run.
2. The `findOne` above returns the counter at majority, with an int32 or int64 `position` at or above `<n>`.
3. On a majority read, the four counts are `0` and the `find` returns no position above the counter.

The four counts can be above `0` for events you accepted in step 5. Those are events with a position left as a
string, `POSITION_ABOVE_COUNTER` events you left alone, and plain stream events whose `position` holds `null`.
The counter still has to cover every valid numeric position.

A repair that reported success is not enough for check 3. The repair and the hand fixes can be written at `w: 1`, and a
failover can roll back a restored string position or a rebuilt tag array after the tool said it succeeded. The counter
read-back and the `find` can both still pass then, because the `find` reads only valid numeric positions and the
counter is a different document. Only the four counts see it, so a position-based or DCB consumer that started
against such a store would read past events that are still invisible.

If a check finds damage you did not accept, or a failover happened since the last run, keep the writers stopped, go back
to step 1 of the loop in step 5, keep every run's range and every hand-set position, and run this step again from its
first query. Do not start the writers on the argument that the damage is small.

### 7. [you] Recover consumers that read past a repaired position

Repair fixes documents. It does not touch any subscription's stored checkpoint, so a consumer that had already
resumed past a repaired event's position before the repair reached that event is still past it. A position-ordered
stream read and position-based catch-up both resume strictly after their checkpoint, so a repaired position below that
checkpoint is never delivered to them. This is a live consequence of the same damage "Why this is needed" describes
for a read, not a new kind of damage, and it applies to the same stores, one with stream position on or one reading
DCB. Time-ordered legacy catch-up is unaffected, because the event's time was never touched.

`result.minRepairedPosition()` and `result.maxRepairedPosition()`, the same two numbers the finished-run log line
prints, bound the position of every event that one run repaired and could read a position for.

The range has one limit, which is why step 7 exists.

It does not reach past a run that finished. A run deletes its checkpoint once it has walked the collection, so the
next run starts with no range and reports only the positions it repaired itself. That is what the second run in step
5 does. A first run repairs positions 100 to 5000, you hand-fix a DCB event at 7000, and the second run reports 7000
to 7000, because that event still has a tag array to rebuild. If you only check consumers at or above 7000, every
consumer that had already resumed past an event between 100 and 5000 keeps missing it permanently. So use the range
of every run you ran, not only the last one.
Each finished run logs its own outcome, either `Repaired positions ranged from X to Y` or `No position was repaired`,
so a range you did not write down at the time is still in the logs.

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

A `null` from every run says nothing about the positions you set by hand in step 5, most of which no run ever reports.
So a repair is clear of consumer work only when every run reported `null` and you set no position by hand. Each one you
did set counts as a range of its own, covering that single position, whether or not a run happened to name it too.

Otherwise, take the lowest number across every run's minimum and every position you set by hand. A consumer whose
checkpoint sits below it has not reached a repaired event yet, so it will pick up every one of them on its own the next
time it resumes and needs nothing from you. One whose checkpoint sits at or above it may already have skipped one, and
that is the one to check next.

Read that checkpoint the way you would for any other purpose, a durable subscription's checkpoint storage collection,
or wherever a hand-rolled consumer keeps the position it last processed, and compare it to that lowest number.

Decide between replaying and reconciling before you touch anything, because a side effect a replay reruns cannot be
taken back afterward. Replaying a consumer redelivers every event from its restart point onward, not only the
repaired one.

Replaying is safe for a consumer that only overwrites or upserts its own state on each delivery, since writing the
same value twice produces the same document as writing it once. Rewind its checkpoint to below that lowest number, or
restart it from the beginning if that is simpler, and let it catch up.

Replaying is not safe for a consumer that causes a side effect outside its own state which cannot run twice, sending
an email, charging a card, calling another system, since rewinding it reruns that side effect for every event since
the restart point, not only the repaired one. Reconcile that consumer instead of replaying it.

Read each range directly, one query per range rather than one query spanning all of them, so you do not read the
stretch between two of them that nothing touched. A position you set by hand is a range with the same number at both
ends.

Take the ranges in ascending order of their lower bound, because sorting inside one query does not order the events
across several of them. Cap each query at the consumer's current checkpoint too, since anything above it was never
skipped and arrives through ordinary catch-up without your help. A range sitting wholly above that checkpoint then
returns nothing, which is the right answer for it.

```javascript
db.events.find({ position: { $gte: NumberLong("<minRepairedPosition>"),
                             $lte: NumberLong("<maxRepairedPosition, or the checkpoint if that is lower>") } })
         .sort({ position: 1 })
```

These queries return candidates rather than only repaired events. A range is a floor and a ceiling, so it also returns
every event sitting between the two that the run left alone because nothing was wrong with it.

The ranges can also overlap, since a position you set by hand can sit inside a run's range and two runs' ranges can
cover the same stretch, so one event can come back from more than one query. The sort and the ordering both matter
because a consumer's logic depends on position order and MongoDB returns no particular order without being asked.

Feed only the ones the consumer actually missed into its logic, once each however many queries returned them, by hand
or with a targeted script, leaving its checkpoint where it is. The quotes in `NumberLong("...")` matter once a
store's position passes 2^53, since JavaScript holds an unquoted number as a double, and a comparison against a
`position` that large silently rounds.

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

This matters only if your update functions set `position`. If they did, step 6 passing is not the same as the
positions being right, and the events those functions touched need checking against an external record. If they left
`position` alone, which is the ordinary case, every restored position came from the event itself.

## Rollback considerations

There is nothing to roll back in the tool itself. A repaired event is what a running store would have written, so
0.33.0 reads it exactly as it reads any other event, and downgrading after a repair is safe.

A replica set failover is a different rollback, and the counter raise in step 5 is the write it can hurt. See that step
for why the writers are stopped, and see [the restart rule](#the-restart-rule) for what has to pass before they
start.

Rolling back to 0.33.0 does bring back the defect. Calling `updateEvent` there damages events again, including ones
you just repaired.
