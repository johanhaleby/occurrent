# 193. A replay records from the first event a blocking catch-up gave up

Date: 2026-12-10

## Status

Accepted. Part of [#1599](https://github.com/johanhaleby/occurrent/issues/1599), for 0.35.0. Amends
[ADR 132](0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md), decision 6, for the
blocking `CatchupThenPushSubscriptionModel`. Builds on
[ADR 137](0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md), decision 5, and doesn't change
it.

**Scope.** The blocking `CatchupThenPushSubscriptionModel`, its `BlockingHandover`, and the recording projection
behind it, `RecordingMaterializedView` and `AppliedAppendRecording`. The reactor stack is not decided here.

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
That is what a live subscription would have recorded for the same events. The rules are:

- Nothing is written before the clear the catch-up owes has succeeded. Until then the appends are kept in memory.
- When a write fails, the recorder keeps that append and every append applied after it, and logs one warning per
  catch-up. The replay goes on, since a failed write doesn't fail the delivery. A delivery makes no store call for kept
  appends after a failed write, so a store that is down costs no call per replayed event.
- The recording poll (`AppliedAppendRecorder.pollForClear()`) writes the kept appends in the order they were applied,
  and keeps running while some are left. It's the only call that retries a failed write.
- The next `catchupStarted` drops the kept appends, like everything else the recorder kept for the read model it
  rebuilds.

The kept appends have no bound. They're only kept while the clear is owed or after a write failed, and a bound would
drop appends nothing else writes.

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

The recorder keeps appends in memory only while the clear is owed or after a write failed, as the decision above says.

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

## Consequences

- A wait for the append of an event given up while the subscription was stopped or paused answers `true` once the
  replay that follows has applied it and the clear that catch-up owes has succeeded, with no other write needed.
- `CatchupListener` gains `givenUpEventReached(Object)`, with a default that does nothing. A listener of your own keeps
  working, and records nothing extra.
- `BlockingHandover.Source` gains `replayReachedGivenUp()`, with a default that does nothing, and
  `BlockingHandover.create(..)` gains an overload that takes the store position of a payload.
- The reactor model never sends it, and `RecordingReactiveUpdate` doesn't forward it, so a reactor recorder records
  nothing during the history and records what it recorded before.
- A failed write makes a wait for the kept appends answer later, not `false` for good, as long as a recording poll runs
  before the next catch-up. In a composition that never calls `pollForClear()`, nothing writes them, and the next
  catch-up drops them.
- While a write keeps failing, the recorder holds one append id per append applied after the failure, until the poll
  writes them or the next catch-up starts.
