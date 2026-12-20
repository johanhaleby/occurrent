# 136. A store reports damage it caused and never repairs it by itself

Date: 2026-08-22

## Status

Accepted. Number 0136 allocated at the rel34 plan gate for [#906](https://github.com/johanhaleby/occurrent/issues/906).
0134 is the maximum on `main` and 0135 is taken by the concurrent unit on PR 941.

Amended in place before 0.34.0 shipped, on what `requireRepairedEvents` checks. It refuses on one property of each event's
`position` and tag fields and of the position counter, checked by a filter and a read of the counter, rather than on
a string position alone.
Sections 2 and 4 say why.

[ADR 196](0196-mongodb-event-stores-check-the-position-counter-at-startup.md) amends the startup counter check
for stores that write positions.

## Context

Up to and including 0.33.0, `updateEvent` rebuilt the stored document through the stream-only
`OccurrentCloudEventMongoDocumentMapper.convertToDocument`, which routes `position` through the general CloudEvent
extension writer. That writer has overloads for `String`, `OffsetDateTime`, `Integer` and `Boolean`, and `position`
is a `Long`, so it fell through to the string one. The indexed `dcbTags` array is a store-only document field that
the stream mapper does not know about, so it was never written back at all. PR 901 fixed both, on all three MongoDB
stores. It does not touch an event that was already damaged.

A damaged event is invisible, and invisible in a wider way than it first looks. MongoDB brackets comparison
operators by type, so a string `position` matches neither bound of a numeric range. This was measured rather than
reasoned about. Against MongoDB 7, `{position: {$gt: 0, $lte: 100}}` excludes a string `position`, and so does
`{position: {$gt: 0}}` on its own. The common description of this, that BSON sort ordering places strings above
numbers, gives the right answer for the upper bound and the wrong one for the lower.

That exclusion reaches further than DCB reads:

- DCB reads, `exists` and `count`, which additionally require `dcbTags` to exist.
- The conflict query behind a conditional append. An append that should have been refused is accepted instead, which
  is a correctness failure rather than a missing read.
- Position-ordered stream reads, forwards and backwards. A store with stream position on is affected even if it
  never used DCB.
- Position-based catch-up, which reads through those same queries.

None of it reports anything. `PositionBackfill` does not help either, since it looks for events where `position` does
not exist and a damaged event has the field.

So there are two questions. Who repairs the damage, and how does anyone find out they have it.

## Decision

### 1. A store never repairs stored events by itself

The repair is an opt-in offline tool, `occurrent-eventstore-mongodb-update-event-repair`, alongside the existing
`position-backfill` module. A store writes nothing to fix history at startup, at read time, or anywhere else.

Automatic repair at startup was rejected on the risk it brings. It would change a user's stored events without being
asked, in a database this project does not run and cannot observe. Some of the damage cannot be repaired safely at
all, and a duplicate key rejection would then surface inside the startup path of a running service. Finding events
with a missing `dcbTags` array also needs a collection scan, so an automatic repair means scanning the whole
collection every time an application boots.

Read-time repair was rejected on mechanism rather than on cost. A damaged event is missing from exactly the queries
that would reach it, so a read never sees one. Repairing at read time would need its own scan, which is the startup
option again with more steps.

### 2. A store does detect the damage, and says so

On startup, a position-writing store looks for one event whose `position` is a string and logs a warning naming the
repair when it finds one. Detection is not repair. It writes nothing and it changes no read.

The cost of a manual tool is that nobody runs it unless they know they need to, and this is what pays that cost
down. The check is free on a healthy store: `{position: {$type: "string"}}` is an index range restricted to the
string type, and against MongoDB 7 with the same unique sparse `position` index the stores create, a collection with
no damage examined zero index keys and zero documents.

The `dcbTags` half stays out of startup. Looking for a document that holds the `dcbtags` extension without the
array derived from it cannot use an index, and measured against a healthy 20000 event collection it read all 20000
documents. That check belongs in the offline tool, which is allowed to take its time. `requireRepairedEvents` is the
one exception, covered in section 4.

The two warnings see every event the old write-back left behind, on a store that writes position. Before PR 901,
whenever the updated event still had a position, the write-back always turned it into a string, so anything that
kept a position trips the new check. Anything that lost its position entirely has no `position` field and trips the
existing un-backfilled events check, which already warns today, although it names the wrong remedy. The upgrade
guide says so.

Neither warning sees a DCB event whose position is a number and whose tag array is missing. The write-back never
produced one, but step 5 of the repair runbook does, when an operator sets a colliding event's position by hand
before the second run rebuilds its tag array. That event is missing from DCB reads and from the conflict query.
Neither warning can refuse over a lost position either, since the un-backfilled check refuses only under
`requireBackfilledPosition` and then names the backfill. Section 4 covers what `requireRepairedEvents` checks
instead.

### 3. The damage check runs before the un-backfilled check

Order matters here, and getting it wrong is worse than not checking at all.

`requireBackfilledPosition(true)` makes the un-backfilled check throw. An event whose position `updateEvent` dropped
has no `position` field, so it reaches that check looking like history that predates position, and the only remedy
that check names is the position backfill. Running the backfill on such an event gives it a position it never had,
which is exactly what this tool refuses to do and which nothing can undo.

So the damage check goes first, and its warning is out before anything can refuse to start. Every
`PositionBackfillValidator` message also points at the repair runbook for a caller that used `updateEvent`, because
the ordering alone does not help an event that has no string position to find.

Within each of those messages the caveat comes before the backfill instruction rather than after it. A reader who
acts on the first remedy a log line names must not be acting on the one that cannot be taken back.

Ordering does not help a store that never reaches the ordered checks. A store where stream position is only on by default resolves
that setting before it initializes, and turns position off when the oldest event in the collection has no `position`.
One event whose position `updateEvent` dropped is enough to trigger it, and with position off the store runs the
un-backfilled checks not at all and the damage check only when `requireRepairedEvents` asks for it, so by default
its warning about the resolution is the only line the operator sees. That message is the third one `PositionBackfillValidator` owns, and it carries the same caveat. Sharing the
wording is also why the three stores no longer each hold their own copy of it.

### 4. The warning defaults to a warning, and `requireRepairedEvents` turns it into a startup failure

`requireBackfilledPosition` exists for the un-backfilled case, and `requireRepairedEvents` is its counterpart here.
Both are off by default, so an upgrade over damaged history still starts and says what is wrong.

The opt-in exists because the set of damaged events is finite while the harm coming out of it is not. No new event
can acquire the damage now that PR 901 has shipped, so nothing is added to the set. A damaged event is missing from
the conflict query behind a conditional append, though, so every conditional append made against it while it is
still damaged is accepted when it should have been refused, and each one is a wrong outcome the repair does not
undo. An operator who would rather have the application down than let that keep happening turns
`requireRepairedEvents` on while damage is left.

The default stays a warning because that choice belongs to the operator. Refusing by default makes an upgrade to
0.34.0 unbootable for exactly the people the defect already harmed, and a store whose damaged event sits in a stream
nobody writes to loses nothing by starting and running the repair afterwards.

`requireRepairedEvents` runs the damage check whether or not the store writes position, which is the one place it
does not simply mirror `requireBackfilledPosition`. A store writes no position in exactly two cases, an explicit
`withoutStreamPosition()` and the resolver above turning position off over unpositioned history, and the second is
the store that otherwise hears nothing at all. Refusing to check there would leave the setting silent on the store
that needs it most.

`requireRepairedEvents` also checks more than the warning does, and what it checks is one property rather than a list
of kinds of damage. It refuses while any event's position is not a positive integer or is above the store's
position counter, while any DCB event's `dcbtags` has a line that is empty or has whitespace around it or its
`dcbTags` array does not hold the tags its `dcbtags` lists, while an event without `dcbtags` has a `dcbTags` field,
and while the counter is negative or is not the int32 or int64 every writer stores. A missing counter document counts as zero,
the value every store reads it as. Reads in position order and DCB reads skip
an event whose position fails the first part, read it wrong, as with a fraction, which comes back cut to a whole
number that can be another event's position, or fail on it, as with an array holding a number in range. DCB reads and
the conflict query behind a conditional append find a DCB event by its `dcbTags` array alone, so they skip it under a
tag the array lacks. An event without `dcbtags` that has the array turns up in them under tags `getTags` says it
does not have. With no counter document they return nothing, and the next append reserves a position an event
already holds. The one exception is
a non DCB event with no `position` field at all. It looks like history written before position existed, and
`requireBackfilledPosition` is the check for it. An operator who asked to be refused while damage is left needs the
refusal to cover what the repair could not fix and what someone set by hand, as well as what the repair would still
fix.

The stores check the property in two parts, both in `UpdateEventDamage` in `occurrent-eventstore-mongodb-dcb-common`,
a class the tool and all three stores call. `wrongPositionOrTagIndex()` is the part a filter can answer. It
matches an event whose `position` field fails `validPosition()`, a DCB event whose `position` is missing or `null`,
a DCB event whose tag fields fail `validTags()`, and an event with a `dcbTags` field and no `dcbtags`. `validPosition()` is an aggregation expression that says what a valid
position is, a number above zero and at most `Long.MAX_VALUE` that `$trunc` does not change, instead of listing what
is wrong. Earlier versions of this filter listed kinds of wrong value, and each list missed one. The first found no
fault with an explicit `null`, and the next none with `NaN`, which `$lte: 0` does not match, or with an array such as
`[3]`, which `$type: "number"` matches because MongoDB matches an array by its elements. `$isNumber` is false for an
array and for `null`, and `NaN` fails `$gt`, so the expression needs no list. A string position alone also misses a
DCB event whose position was dropped, and the hand-set event section 2 describes.

The tag part is a property for the same reason. `validTags()` holds when `dcbtags` is a string, `dcbTags` is an
array, every line of `dcbtags` is non-empty and has nothing around it that `String.strip` removes, and `$setEquals`
finds the same tags in the array as in those lines, none when that string is empty. That is what every append
writes, since the stores build the array from the same stripped tags they join into `dcbtags`.
`DcbCloudEvents.decodeTags` refuses an empty line, and DCB reads match the array as stored, so they miss a tag stored
with whitespace around it while `getTags` reports it stripped. `$trim` gets the characters `String.strip` removes
spelled out, since its default set differs from Java's in both directions, a no-break space for one. An event
without `dcbtags` has to have no `dcbTags` field at all, since DCB reads take any event with that field for a DCB
event. An earlier version of the filter asked only whether the field existed, and missed a `dcbTags` holding
`null` or a document, an empty array for a tagged event, and an array naming other tags. `$and` stops at the first false clause, so
`$split` only ever sees a string.

The repair holds a position it reads to the same rule. `validPositionValue(...)` answers what `validPosition()`
answers for a value already read, so a hand-set fraction, array or `NaN` that the store refuses is one the repair
reports rather than reading as the whole number next to it. The repair walks every event whose `position` holds a value
that fails the rule and every event whose tag fields fail the tag part, which costs no second scan, since the tag half
already reads the whole collection. Three kinds of event the store refuses are outside that walk. A numeric position
above the counter needs the counter, which a filter cannot read. A plain stream event whose `position` holds `null`
gives the repair nothing to restore or rebuild. A DCB event whose position is gone and whose tag fields are right
gives it nothing to rebuild either, and `positionLost()` counts it as `eventsWithLostPosition` instead. Step 6 of the
runbook finds all three. A counter the stores cannot use is not an event, and the repair only reads it.

A `POSITION_LOST` event is why the repair tool's damaged-event filter alone is not enough. The repair rebuilds its
tag array, which stops that filter matching it, and the event is still missing from DCB reads and from the conflict
query. A store checking only that filter started over it after a run that had just reported it.

`wrongCounter(...)` is the other part, since a filter cannot read the counter. The store asks it only when the
filter found nothing, so every position is then valid and the first document of a descending sort on `position` holds
the highest one. Before that, an array can come first, and the comparison cannot read an array as a number, so an
event above the counter behind it went unseen. The store reads the highest position first and the counter document
second. It refuses if the counter fails `counterValue(...)`, which accepts only an int32 or an int64 at or above
zero, the two types every writer stores. `$inc` keeps either exact. A double counter rounds once `$inc` takes it past
2^53, so two appends can reserve the same position, and every store reads a `Decimal128` through a `double`, which
can round it above 2^53. It refuses too if the position is the higher one, a missing
counter document counting as zero. That order is what keeps an append in flight from looking like
damage. Every writer raises the counter before the position it reserved is written. All three stores `$inc` it before
they insert, the position backfill seeds it with `$max` and reserves by `$inc` before it writes, `updateEvent` keeps
the position the event already had, and the repair writes no position above the counter it re-reads unless there is no
counter document or its value fails `counterValue(...)`, and the store refuses both. Nothing lowers the counter. So
a counter read after the highest position is at least that position. Every store reads a missing counter document as
zero, so DCB reads and reads in position order return nothing and the next append reserves a position an event
already holds. The check counts it as zero too, which refuses any positioned event and still lets a store that has
written no position start. The repair has no ceiling in that case and reports nothing on that ground, since zero
there means it does not know the ceiling.

The price is that, with the setting on, a startup that finds no damage reads the whole collection, whether or not
the store writes position, since no index covers the tag half or narrows the `$expr`. It does so once, when
the store starts. The counter check then reads the counter document by its `_id` and the highest position, which
a descending walk of the `position` index finds after one key while that index has never held an array. Where the
collection has no `position` index, as when only stores with `withoutStreamPosition()` have opened it, finding the
highest position reads the collection a second time. Only an operator who asked for the refusal pays any of this.

An event the repair reports as unrecoverable can still match the filter after a run, for instance one whose position
is still a string, one whose `dcbtags` does not decode, or a `POSITION_LOST` event. Such an event keeps the store
down until someone fixes it by hand or turns the setting off once they have accepted it. Step 5 of the runbook says how to fix each by hand, and the refusal message points
there.

Narrowing the filter so such an event no longer counts was rejected. A filter can exclude a `dcbtags` that is not a
string, but not one that fails to decode, so the message would still be needed. It would also stop the repair
counting and reporting an event that is still missing from the conflict query.

### 5. This is not the un-backfilled position check wearing a different hat

The two conditions are mechanically similar and are kept apart on purpose. `PositionBackfillValidator` says a store
predates position. `UpdateEventRepairValidator` says a store's events were damaged by a defect this project shipped.
Different cause, different remedy, different thing for an operator to do next, so separate wording and separate
checks rather than a widened predicate on the existing one.

### 6. The repair restores what survived and reports the rest

The tool rebuilds `position` from the string still in the document and rebuilds `dcbTags` from the `dcbtags`
CloudEvent extension, which is a genuine string and so came through the coercion intact. It reuses the store's own
`PositionDocumentMapper` and `DcbCloudEvents.decodeTags`, so a repaired event is what a running store would write,
including an empty tag set rebuilding to an empty array rather than an array holding one empty string.

It is not a general recovery, and it does not present itself as one. Six kinds of damage survive it, reported per
event by `_id` rather than guessed at:

- A position that was dropped entirely. An update function returning an event built from scratch had no position
  extension, so nothing stored it. Assigning a fresh one in `_id` order would look plausible and be wrong, because a
  consumer holding a checkpoint from before the damage would then disagree with the store.
- A position another event already holds as a number, which the unique index refuses. Two events claim one position
  and nothing in either document says which is entitled to it.
- A `position` string that is not a number, which no known path produces and so points somewhere else.
- A `position` string holding zero or a negative number. Positions start above zero, `getPosition` returns zero for
  an event that has none, and every position query reads `position > 0`, so no store assigns such a value. Writing it
  back as an int64 would count as a repair and leave the event exactly as invisible, which is the worse of the two
  outcomes, a silent failure reported as a success.
- A `position` string above the store's position counter. The counter is the highest position the store ever handed
  out, and DCB reads and reads in position order stop at it, so a value above it is unassignable and they skip it,
  and a later append reaching that number would collide with it. The counter is re-read before the event is reported, so a store
  written to while the repair walked cannot have an event wrongly condemned, and a store with no counter document, or
  with a counter value no writer would store, has no ceiling and is never reported on that ground.
  `requireRepairedEvents` refuses such a store until the counter is restored.
- A `dcbtags` that is not a string or does not decode to a tag set, an empty line for instance, or a `dcbTags` array
  on an event with no `dcbtags`. Nothing Occurrent writes produces any of them. For the last, nothing says whether the
  array is stray or `dcbtags` was lost, so the repair writes neither field.

A completed run reports the events left without a position by asking the collection, not by adding up what the walk
saw. Rebuilding a lost-position event's tag array is what stops it matching the damaged-event filter, so a run killed
between that write and its batch checkpoint leaves an event no resumed run rediscovers, and the result would say the
collection was clean while the position was still gone. `UpdateEventRepairResult` therefore carries the same
`eventsWithLostPosition` count `UpdateEventRepairReport` does, and the command-line run exits non-zero on it.

The count of unrecoverable events is a count of events rather than of findings. The reasons are independent, so a document whose
`dcbtags` is not a string and whose position cannot be read produces two, and counting both would inflate the number
the CLI's exit message and the runbook present as how many events a person has to look at. That number is exact only
for a run that never had to resume. One that did can count the same still-unrepairable event again for each batch a
kill caught before the resumed run picked it back up, so it is then an upper bound rather than an exact count.

Something else survives the repair without being reported at all, so it is not an unrecoverable case.
The old write-back preserved whatever position the update function returned, so a function that set `position` itself
left a forged number behind as a string like any other. The two cases above catch a forged value another event holds
and a forged value at or below zero. A forged positive value that happens to be free, in a gap in the sequence for
instance, is indistinguishable from the event's own, and the tool restores it and counts a repair. That is the right
behaviour, since the alternative is refusing to repair every damaged position on the chance that some are forged, but
it has to be stated: for a caller whose update functions set `position`, a clean run does not mean the positions are
right. The runbook and the upgrade guide both say so.

One kind cannot even be seen. `preserveTags` did not exist before PR 901, so an update function that returned a
replacement event without the `dcbtags` extension left a document that no longer looks like a DCB event at all, and
nothing distinguishes it from an ordinary stream event. Where `dcbtags` was replaced rather than dropped, the repair
faithfully rebuilds the array from the wrong tags. The upgrade guide states both plainly.

### 7. When this check may be removed

This is the reason the decision is recorded rather than left in a module README.

The check exists for one closed window, meaning events written by 0.33.0 or earlier through `updateEvent`, on a store that
has not yet been repaired. No version from 0.34.0 onwards can create a damaged event. The check may be removed once
upgrades directly from 0.33.0 or earlier stop being supported, which is a deliberate decision about supported
upgrade paths and not something to infer from the check looking old. Until that decision is taken, a maintainer
finding this code should leave it alone. Removing it early costs nothing visible and silently takes away the only
signal an affected store ever gets.

## Consequences

Three MongoDB stores gain one indexed lookup at startup, on the path that already runs the un-backfilled events
check. On a healthy store it reads nothing. With `requireRepairedEvents` on, the lookup reads the whole collection
whenever it finds no damage, and the store reads its highest position and its position counter as well.

An affected operator learns about the damage from a log line and runs a tool. Nobody's stored events change without
them asking, which is the property worth having, because the damage is inert and a wrong repair is not.

A store that was damaged and then repaired keeps warning until the repair actually runs, since the check reads the
data rather than a marker. A partly finished repair narrows the warning's cause but does not silence it, which is
the honest behaviour.

An operator whose damage falls in the unrecoverable cases gets a list of event ids and no automatic answer. That is
worse than a fix and better than a store that quietly invented positions.

## Rejected alternatives

**Widen `PositionBackfill` to also repair this.** Its predicate, its runbook and its upgrade sequence are about
turning position on for a store that predates it. The two jobs share a collection and nothing else, and merging them
would mean one tool whose README has to explain two unrelated reasons to run it.

**Fail startup by default when damage is found.** It makes an upgrade to 0.34.0 unbootable for exactly the people
already harmed by the defect. Refusing does protect something, since it stops further conditional appends being
accepted against a damaged event, which is why `requireRepairedEvents` exists, but that is a call for the operator
to make rather than a default this project imposes.

**Repair with an aggregation pipeline using `$toLong` and `$split`.** It would run server-side in one command, but it
reimplements the tag encoding in a second place, has to special-case the empty tag set to avoid producing an array
holding one empty string, and ties the tool to a server version. Reading each document and writing it back through
the store's own mappers keeps one definition of what a stored event looks like.
