# 197. A reactor catch-up replays only once its live feed is in place

Date: 2026-12-23

## Status

Accepted. Decides [#1627](https://github.com/johanhaleby/occurrent/issues/1627), for 0.35.0. Takes the reactor stack,
which [ADR 189](0189-a-blocking-catch-up-replays-only-once-its-live-feed-is-in-place.md) left out of its scope, and
gives it the fence ADR 189 and [ADR 191](0191-a-live-feed-ready-after-a-catch-up-read-is-refused.md) give the
blocking stack. Neither of them is changed.

## Context

A reactor catch-up reads the event store once and relies on its live feed for every event stored after that read. The
reactor `CatchupThenPushSubscriptionModel` subscribes to its `PushSubscriptionModel` and then launches the replay,
which reads the catch-up marker and the head with `reader.currentPosition()` straight away. `catchUp(..)` and
`catchUpAll()` on the reactor `CatchupProjectionFeed` and `DomainEventFeed` do the same.

Occurrent ships no reactor source, so whatever feeds the push model is code the application writes. When that feeder
starts delivering after the replay's read, an event stored after the read and published before the feeder was running
reaches neither the replay nor the push model. The running process never gets it, and nothing is logged.

## Decision

1. The reactor `PushSubscriptionModel`, `DomainEventFeed` and `CatchupProjectionFeed` get `liveFeedReady()` and
   `isLiveFeedReady()`, with the names and the contract of the blocking ones. The feeder calls `liveFeedReady()` once
   it can hand events to the model or the feed. It can't be undone.
2. A reactor catch-up reads nothing, neither its marker nor the head, before `liveFeedReady()` has been called on the
   model or feed it reads from. This covers the replay a `subscribe` on `CatchupThenPushSubscriptionModel` launches, a
   relaunch after `start` or `resumeSubscription`, and `catchUp(..)` and `catchUpAll()` on the feeds.
3. The wait parks no thread. It is a `Mono` that completes when `liveFeedReady()` is called, raced against a check
   every 50 ms of whether the catch-up was stopped. It logs a warning every 10 seconds while it waits.
4. A `stop()`, `cancelSubscription(id)` or `shutdown()` on the model, or a `stopCatchUp()` on the feed, ends the wait
   the way it ends a replay, without a read or a marker. A live buffer that fills while the catch-up waits fails the
   catch-up without a read.
5. A `catchUp()` the view calls from its own fold doesn't wait. The replay it asks for waits, as on the blocking stack.
6. A `liveFeedReady()` that comes after a catch-up on the same model or feed was let through to read throws
   `IllegalStateException`, as ADR 191 decides for the blocking stack.
7. A `@Projection` with `source = PUSH` in the reactive Spring Boot starter that would wait for its catch-up at startup,
   and finds `isLiveFeedReady()` false, catches up in the background instead and logs one warning, as the blocking
   starter does.

The wait is a hook on the reactor handover's `Source`, `awaitLiveFeed()`, which the handover subscribes before its
first marker read. A `false` from it is a stop, so the stop path that already answers pending live events and writes
no marker handles a stopped wait too.

```java
PushSubscriptionModel pushModel = new PushSubscriptionModel();
CatchupThenPushSubscriptionModel catchupThenPush = new CatchupThenPushSubscriptionModel(reader, pushModel, checkpointStorage);
// Once the feeder can hand events to pushModel
pushModel.liveFeedReady();
```

## Consequences

* No event published after a reactor catch-up subscribed to its live feed is missed, whatever order `liveFeedReady()`
  and the catch-up's start come in.
* A reactor feeder written before 0.35.0 makes no `liveFeedReady()` call, so its catch-up replays nothing and warns
  every 10 seconds until the call is added. The code compiles unchanged, and there is no OpenRewrite recipe, since the
  call goes in the application's feeder.
* `isCatchingUp(id)` answers `true` while the catch-up waits, and `waitUntilStarted()` doesn't complete, so code that
  waits for the catch-up at startup waits as long as the catch-up does.
* A reactor catch-up marker is the head read before the replay, as
  [ADR 179](0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md) decides. So after a
  refused late `liveFeedReady()`, a new model or feed with the same marker replays the events stored after the old
  catch-up's read.
* `DomainEventFeed.goLive` and a subscription on a `PushSubscriptionModel` with no catch-up in front read no history and
  don't wait, as on the blocking stack.
