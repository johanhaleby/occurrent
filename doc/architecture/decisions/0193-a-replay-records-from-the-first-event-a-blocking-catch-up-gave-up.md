# 193. A replay records from the first event a blocking catch-up gave up

Date: 2026-12-10

## Status

Accepted. Part of [#1599](https://github.com/johanhaleby/occurrent/issues/1599), for 0.35.0. Amends
[ADR 132](0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md), decision 6, for the
blocking `CatchupThenPushSubscriptionModel`. Builds on
[ADR 137](0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md), decision 5, and doesn't change
it.

Also amends ADR 132, decision 7, on both stacks. The appends that wait for a clear and the appends a failed write left
behind are one set of at most 10,000 per projection, where decision 7 kept the first at most a thousand. No delivery
fails for a failed write, and both Spring Boot starters poll every recording projection.

**Scope.** Recording from the first given-up event covers the blocking `CatchupThenPushSubscriptionModel`, its
`BlockingHandover`, and the recording projection behind it, `RecordingMaterializedView` and `AppliedAppendRecording`.
The rules in [What the recorder keeps when it can't write](#what-the-recorder-keeps-when-it-cant-write) and
[Every recording projection is polled](#every-recording-projection-is-polled) cover the reactor
`RecordingReactiveUpdate` too, since it uses the same `AppliedAppendRecording`.

## Context

For #1599 the blocking `CatchupThenPushSubscriptionModel` keeps the events fed through `PushSubscriptionModel.accept(..)`
while it's stopped or a subscription is paused, and delivers them when it runs again. It gives them up in two cases:

1. The buffer already holds `maxBufferedEvents()` events and one more arrives. All of them are given up, the one that
   arrived included, and so is every event fed after it until the subscription runs again.
2. An event arrives while a catch-up is replaying or draining. That catch-up may have read the history before the event
   was stored, so the event is given up, and what is in the buffer is given up when the next replay starts.

Either way the next catch-up replays the history from the beginning, which reads every given-up event from the store.
That replay is the only delivery those events get, since nothing feeds them to the model again. It is also the history
part of a catch-up, where a recording projection records nothing (ADR 132, decision 6). So the projection applied
those events and never wrote their appends down, and `waitUntilApplied` for them timed out.

ADR 137 covers the opposite case, a live copy arriving for an event the replay already delivered. A given-up event has
no live copy left, so `alreadyDeliveredByReplay` is never called for it.

The first repair kept the given-up events in a list outside the buffer and reported each of them through
`alreadyDeliveredByReplay` after the replay. A review found three defects in it:

- The event that overflowed the buffer, and every event fed after it while stopped, never went into the list, so their
  appends were still lost.
- The recorder writes down a reported append only when its replay applied an event of it, and it remembers the last
  10,000 such appends (ADR 137, decision 5). A given-up event followed by 10,000 other appends in the replay was
  forgotten, and the report wrote nothing.
- A stop during the replay left the list in place, and the next give-up added another buffer's worth of events to it.
  Repeated stops grew the heap past `maxBufferedEvents()`.

## Decision

**The handover keeps one store position after a give-up, and the replay records from that position on.**

`BlockingHandover` keeps the lowest store position among the events it gave up, and nothing else per event. The
blocking `CatchupThenPushSubscriptionModel` creates its handover with a function that reads the position from the
CloudEvent. Every give-up compares the positions of the events it gives up with the one it keeps and keeps the lowest.
That covers:

- the event that overflows the buffer,
- an event given up while the buffer was empty,
- an event that was buffered before an earlier give-up and is given up later,
- an event dropped after an overflow, while the subscription is stopped or before its catch-up starts.

The position is cleared when a replay from the beginning has read the whole history and nothing was given up after it
opened the history.

The replay from the beginning calls `Source.replayReachedGivenUp()` once, right before it delivers the first event at or
past that position. The blocking `CatchupThenPushSubscriptionModel` passes it on to the subscription's
`CatchupListener` as `givenUpEventReached(episode)`.

**From `givenUpEventReached` on, `AppliedAppendRecording` records each append as the replay applies it.** The write goes
through the same `recordIfReady` and `AppliedAppendStore.recordApplied` a live delivery uses (ADR 132, decision 10).
That is what a live subscription would have recorded for the same events. While the clear the catch-up owes hasn't
succeeded, or after a write failed, the recorder keeps the append in memory instead, as the next section says.

An interrupt can make the blocking `CatchupThenPushSubscriptionModel` read the history again from the beginning, in
the same catch-up. Right before that read it calls `CatchupListener.historyReadRetried(episode)`, and the recorder
records nothing more until the retried read reaches the first given-up event and `givenUpEventReached` comes again.
Without it, the retried read recorded every event before that position too, which ADR 132, decision 6, keeps out of
the records. What the interrupted read applied and kept stays kept, since the view applied it.

### What the recorder keeps when it can't write

These rules cover every append a recording projection applies, live or replayed, on both stacks.

- An append applied while a clear is owed, or after a write failed, is kept in memory. The recorder keeps one set of
  them, in the order they were applied.
- No delivery throws for a failed write, whether it's a live delivery, the delivery that writes its own append once
  the clear succeeded, or a replay. The recorder keeps that append and every append applied after it. The first
  failure logs a warning, and the ones after it log at debug until every kept append is written.
- After a failed write, a delivery makes no store call for the kept appends, so a store that is down costs no call per
  event. The recording poll (`AppliedAppendRecorder.pollForClear()`) writes them, in the order they were applied, once
  no clear is owed.
- A delivery writes its own append in one store call and returns, however many older appends are kept. Once the clear
  has succeeded and no write has failed, that append is in the store when the delivery returns. The delivery writes no
  older kept append, so a backlog of 10,000 after a failed clear never holds a delivery for more than that one call.
  The poll writes the kept appends afterwards, oldest first, one store call at a time with the recorder's lock released
  between two, so a delivery waits for at most one store call the poll makes. After a write that succeeded the poll
  makes the next one at once, and after one that failed it stops and waits for its next tick.
- A record can therefore be written ahead of older ones. No library code reads the store, and the application
  only asks `hasApplied` or `waitUntilApplied` about one append at a time, where a missing record answers `false` or
  times out. The Mongo stores set `recordedAt` when they write, so a late write moves that one record's expiry later
  by the time the poll took to get to it. The in-memory store can't fail a write or a clear, so no backlog forms behind
  it. A custom store that evicts by insertion order can evict a delivery's own record early when the poll then writes
  many older ones after it.
- A new catch-up forgets which append the recorder wrote last. The store still holds that record until the clear
  succeeds, and the clear can fail, so an append applied meanwhile is kept even when it is that one, because the clear
  deletes the record afterwards.
- The set holds at most 10,000 appends per projection, the same number as
  `AppliedAppendStore.DEFAULT_IN_MEMORY_MAX_RECORDED_APPENDS_PER_PROJECTION`. When one more is applied, the oldest is
  dropped, and a wait for it times out. The first drop logs a warning, and the drops after it log at debug until the
  next catch-up starts.
- The next `catchupStarted` drops the set, like everything else the recorder kept for the read model it rebuilds.

The set fills only while a clear is owed or the store fails, since a working store gets each append written as it's
applied. That's what separates it from the 10,000-append cap of the third repair under
[Options not taken](#options-not-taken), which every history longer than the cap reached.

**A failed live write no longer fails the delivery.** In 0.34.0 the live write ran in the delivery, and its exception
failed the delivery. A subscription that stores its position didn't store it past that event, so after a restart the
event was delivered again and its append written. Now the delivery succeeds and the append waits in memory for the
poll. If the application stops before the poll writes it, nothing does, and a wait for that append times out.

The live write follows the same rule as the replay because a throw from the write fails more than the one event
elsewhere. A delivery of a buffered event that throws fails the catch-up for good, and a throw from the write of a live
event the catch-up drains keeps the subscription from going live.

### Every recording projection is polled

Both Spring Boot starters register every `@Projection(recordAppliedAppends = true)` with the recording poll, a
projection with `catchup = NONE` included. In 0.34.0 they polled only a projection that could catch up, since only a
clear needed retrying. A projection that never catches up owes no clear, but after a failed write only the poll writes
the kept appends. An application that composes its projections itself has to schedule `pollForClear()`, and the
javadoc of `AppliedAppendRecorder` and of both `Projections.recordingAppliedAppends(..)` says so.

The poll answers whether a clear is still owed, and says nothing about kept appends. So a store that keeps failing a
write is retried at the slowest interval, 5 seconds by default, rather than every 200 ms. A failing clear still takes
the poll back to 200 ms, as in ADR 132, decision 7.

### Why recording during the history is safe here

ADR 132, decision 6, records nothing while a projection reads its history, for three reasons. A full replay would insert
a record for every append in the store. A view that coalesces during a replay writes its read model only when the
replay completes, so a record could name an update the view hadn't written. And an abandoned replay would leave records
for a buffer that was discarded.

None of them holds from the given-up position on, with the blocking `CatchupThenPushSubscriptionModel`:

- The records start at the first given-up event rather than at the beginning of the store, and each names an append
  the projection has applied.
- A view coalesces only between `replayStarted()` and `replayCompleted()`. In Occurrent only the pull feeds call
  those, the blocking `CatchupProjectionFeed` and the reactor `CatchupProjectionFeed`. The blocking
  `CatchupThenPushSubscriptionModel` never does, so a view under it writes each event before the recorder hears that
  it was applied, and nothing is buffered to discard.
- A catch-up that replaces another one clears every record of the projection before it records anything
  (ADR 132, decision 7), and drops the appends the previous one kept.

### Event order

The replay reads the history with `readInPositionOrder`, sorted by position, so every given-up event comes at or after
the lowest given-up position in the replay.

The order the events were fed in doesn't decide it. `InMemoryEventStore` assigns positions under its lock and calls
the model after releasing it, so two writes from different threads can reach the model in the other order than their
positions.

A given-up event without a readable position counts as position 0, before every stored event, so the replay records
from its first event.

### Bounds

The handover keeps one position and one count after any number of give-ups and stops, so it holds no more than
`maxBufferedEvents()` events at any time.

The recorder keeps at most 10,000 appends in memory per projection, and only while a clear is owed or after a write
failed.

### Options not taken

- **A list of given-up events.** The first repair. It had the three defects above, and capping the list would lose
  the appends of the events it dropped, the same way the second defect did.
- **A key of the first event fed.** The second repair. Two concurrent writes can reach the model in the other order
  than their positions, and the replay then delivered the earlier-positioned one before the key and recorded nothing
  for it.
- **Keeping the appends until the history is read.** The third repair. The recorder kept every append applied from the
  position on and wrote them in a call of their own after `historyRead`. It had to be capped at 10,000 appends, and a
  longer history left the oldest unrecorded. A failed write of an older kept append, retried on the next delivery, also
  threw from that delivery before its own append was recorded, and a delivery of a buffered event that throws fails the
  catch-up for good.
- **Writing in `historyRead`.** `CatchupListener.historyRead` must return promptly and must not throw, and a write
  blocks on the store and can fail.
- **No bound on the kept appends.** This ADR's earlier version. While the store is down, the recorder holds one id per
  append the projection applies, so a projection that applies 1,000 events a second holds 3.6 million ids after an
  hour.
- **Keeping the appends that overflow somewhere durable.** It adds storage to configure and clean up, while the store
  that failed is where the records belong, and a wait for a dropped append times out, which the caller has to handle
  anyway.
- **Throwing from a failed live write, as 0.34.0 did.** It gets the write retried after a restart, but the same throw
  keeps a catch-up whose drain delivers that live event from going live, as the decision above says.
- **Polling only a projection that can catch up.** A delivery makes no store call after a failed write, so on a
  projection with `catchup = NONE` nothing would write the kept appends.

## Consequences

- A wait for the append of an event given up while the subscription was stopped or paused answers `true` once the
  replay that follows has applied it and the clear that catch-up owes has succeeded, with no other write needed.
- `CatchupListener` gains `givenUpEventReached(Object)`, with a default that does nothing. A listener of your own keeps
  working, and records nothing extra.
- `BlockingHandover.Source` gains `replayReachedGivenUp()`, with a default that does nothing, and
  `BlockingHandover.create(..)` gains an overload that takes the store position of a payload.
- The reactor model never sends it, and `RecordingReactiveUpdate` doesn't forward it, so a reactor recorder records
  nothing during the history and records what it recorded before.
- `CatchupListener` gains `historyReadRetried(Object)`, with a default that does nothing. Only the blocking
  `CatchupThenPushSubscriptionModel` sends it, and only `RecordingMaterializedView` forwards it.
- A failed write makes a wait for a kept append answer later, not `false` for good, as long as the poll writes it before
  the next catch-up starts, and before 10,000 appends applied after it make the recorder drop it. In a composition that
  never calls `pollForClear()`, nothing writes it, and a wait for it times out.
- On both stacks a failed write no longer fails the delivery. An append whose write failed and that the poll hadn't
  written when the application stopped is never recorded. In 0.34.0 a subscription that stores its position delivered
  the event again after the restart and wrote it. The upgrade guide for 0.35.0 says so.
- While writes keep failing, a projection holds up to 10,000 append ids in memory.
- A projection that never starts a catch-up logs the warning about dropped appends once for as long as it runs, since
  only a catch-up starting resets it.
