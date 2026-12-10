# 193. A replay records from the first event a blocking catch-up gave up

Date: 2026-12-10

## Status

Accepted. Part of [#1599](https://github.com/johanhaleby/occurrent/issues/1599), for 0.35.0. Builds on
[ADR 132](0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md), decision 6, and
[ADR 137](0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md), decision 5, and changes
neither.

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

**The handover keeps one key after a give-up, and the replay records from that key on.**

`BlockingHandover` keeps the de-dup key of the first event it gave up, first in the order the events were fed, and
nothing else per event. Every event that buffers or is held gets a sequence number when it's fed, so a give-up can
compare the events it gives up with the key it already keeps and keep the earlier one. That covers the event that
overflows the buffer, an event given up while the buffer was empty, and an event that was buffered before an earlier
give-up and is given up later. The key is cleared when a replay from the beginning has read the whole history and
nothing was given up after it opened the history.

The replay from the beginning calls `Source.replayReachedGivenUp()` once, right before it delivers the event with that key.
The blocking `CatchupThenPushSubscriptionModel` passes it on to the subscription's `CatchupListener` as
`givenUpEventReached(episode)`. Right after `historyRead(episode)`, and before the drain delivers anything, it calls
`recordAppliedSinceGivenUp(episode)`.

`AppliedAppendRecording` keeps every append the projection applies from `givenUpEventReached` until the history is read,
and writes them in `recordAppliedSinceGivenUp`. That is what a live subscription would have recorded for the same
events. The writes follow ADR 132, decision 6:

- Nothing is written before `historyRead`.
- A catch-up that is abandoned, or that another catch-up replaces, writes nothing, since the next `catchupStarted`
  drops what was kept.
- The clear a catch-up owes runs first, and while it keeps failing, the appends wait for it the way every other append
  does.

ADR 137, decision 5, holds as well. The recorder keeps an append only when `applied(..)` is called for it, which
happens after the projection applied an event of it. An event the projection skips, because `Projection.id` returned
`null`, is not recorded.

### Event order

The design assumes that an event fed live after the first given-up one was stored after it, in the order
`readInPositionOrder` reads the history. Then every given-up event comes at or after the key in the replay.

Only events fed through `PushSubscriptionModel.accept(..)` are held, so only they are given up. The RabbitMQ and Kafka
sources call `acceptOrDefer(..)`, which the model refuses while the subscription is not live, and the broker delivers
the message again. The javadoc of `CatchupThenPushSubscriptionModel` supports feeding `accept(..)` from the write path of
`InMemoryEventStore` only. That store assigns positions under its lock and calls the model after releasing it, and
`readInPositionOrder` sorts by position. So the assumption holds for writes made one after another. Two writes from different threads can reach the model in the other
order. When the later-positioned one is given up first, the replay reaches the earlier one before the key, and its
append isn't recorded. A wait for it times out with `false`. It never answers `true`, because nothing is recorded that
the projection didn't apply.

### Bounds

The handover keeps one key and one number after any number of give-ups and stops, so it holds no more than
`maxBufferedEvents()` events at any time.

The recorder keeps at most 10,000 appends from the key on, the same bound as ADR 137, decision 5. Past that it forgets
the oldest, logs a warning when it writes the rest, and a wait for a forgotten append times out.

### Options not taken

- **A list of given-up events.** The first repair. It had the three defects above, and capping the list would lose
  the appends of the events it dropped, the same way the second defect did.
- **Recording during the history.** Writing each append as the replay applies it, once past the key, would need no
  memory in the recorder. ADR 132, decision 6, rules it out, since an abandoned replay would leave records for a read
  model a coalescing view never wrote.
- **Writing in `historyRead`.** `CatchupListener.historyRead` must return promptly and must not throw. The writes block
  on the store and can fail, so they get a call of their own. The blocking model logs a failure there as a warning,
  because failing the catch-up would fail the subscription for good over records that only make a wait answer sooner.

## Consequences

- A wait for the append of an event given up while the subscription was stopped or paused answers `true` once the
  subscription runs again and its replay has read the history, with no other write needed.
- `CatchupListener` gains `givenUpEventReached(Object)` and `recordAppliedSinceGivenUp(Object)`, both with a default
  that does nothing. A listener of your own keeps working, and records nothing extra.
- `BlockingHandover.Source` gains `replayReachedGivenUp()`, with a default that does nothing.
- The reactor model never sends either call, and `RecordingReactiveUpdate` doesn't forward them, so a reactor recorder
  keeps nothing from a given-up event on and records what it recorded before.
- An event that reached the model concurrently with the first given-up one, and was stored ahead of it, stays
  unrecorded.
- More than 10,000 appends from the key to the end of the history leave the oldest of them unrecorded.
