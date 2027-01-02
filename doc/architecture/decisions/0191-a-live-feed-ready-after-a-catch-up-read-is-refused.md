# 191. A live feed ready after a catch-up read is refused

Date: 2026-12-06

## Status

Accepted. Decides [#1631](https://github.com/johanhaleby/occurrent/issues/1631), for 0.35.0. Amends
[ADR 189](0189-a-blocking-catch-up-replays-only-once-its-live-feed-is-in-place.md), whose fence opened once and then
accepted every later `liveFeedReady()` without a word.

**Scope.** The blocking `CatchupThenPushSubscriptionModel`, `DomainEventFeed` and `CatchupProjectionFeed`, and the four
shipped sources, `RabbitMqCloudEventSource`, `RabbitMqDomainEventSource`, `KafkaCloudEventSource` and
`KafkaDomainEventSource`. The reactor stack is not decided here.

## Context

ADR 189 made a blocking catch-up wait for `liveFeedReady()` before it reads the event store. The fence it added
opened on the first call and stayed open, so it covered the first source only. A second source on the same model or
feed, built after the catch-up had read the event store, made its call, the call did nothing, and the source lost
every event stored after that read and published before it bound its queue. Nothing was logged. The same held for a
source closed and built again, and for a `build()` that failed and was tried again.

ADR 189 rejected refusing a late build in the source, because a source alone can't see the catch-up's read and its
check comes after the marker. The fence can see both, since every catch-up passes it right before its first read.

Three more things made the late source worse than it looked:

1. A RabbitMQ source started its poll before its call, and a Kafka source started its consume loop before its call.
   A build that failed after that point could have delivered events to the model or feed first.
2. A RabbitMQ `build()` runs its attempts inside a `RetryStrategy`. A retry that ran again after an attempt had built
   its source built a second source on the same queue, and nothing closed the first one.
3. With `declareTopology(false)` a RabbitMQ `build()` checked nothing, so a missing queue lost every event published
   before somebody created it.

## Decision

**The fence records the catch-up's read, and every `liveFeedReady()` after it throws.** `LiveFeedFence` keeps a flag
that a catch-up sets when it is let through to read the event store. From then on `liveFeedReady()` on that
`PushSubscriptionModel`, `DomainEventFeed` or `CatchupProjectionFeed` throws an `IllegalStateException`, a repeated
call included, for as long as the model or feed lives. Before the read a second call still does nothing, so any
number of sources can make the call before the catch-up starts. The flag and the open fence are read and written
under one lock, so a call and a catch-up that run at the same time can't both believe they came first. A catch-up
that a stop, a cancel or an interrupt ends before it reads sets no flag.

The exception's message says what happened, how to recover and where the migration guide has the detail. To recover,
the application creates a new model or feed, or restarts, builds every source before the catch-up starts, and then
gets back the events stored since the read.

`liveFeedReady()` and `isLiveFeedReady()` are final on `PushSubscriptionModel`, and `isLiveFeedReady()` is final on
`CatchupThenPushSubscriptionModel`, so the fence a catch-up passes is the one the call opens. A `DomainEventFeed`
shares its fence with the `CatchupProjectionFeed` it registers, so a call on either counts for both. ADR 189 had the
`DomainEventFeed` pass the call on to the registered feed, which a refusal could not follow.

**Each source makes the call as the last step of its build that can fail, and a refused call fails the build.**
`build()` throws an `IllegalStateException` whose message is the source's name, such as
`RabbitMqCloudEventSource on queue "orders"`, followed by the model's message. A RabbitMQ build doesn't retry the
refusal, since every later attempt would be refused too.

**A source consumes nothing before its call was accepted.** The RabbitMQ poll waits at a gate that the build opens
after the accepted call, and the Kafka consume loop waits before its first poll the same way. A source whose call is
refused, or whose attempt fails before the call, is never let through, and the build closes it, also when the failure
is an `Error`. Every cleanup step runs whatever the one before it did, and a step that fails is added to the build's
failure as suppressed. After an accepted call the source delivers while `build()` is still running, so a handler can
run before `build()` returns.

**On RabbitMQ the accepted call is final for that build.** The attempt whose call was accepted owns the build's
source. A later call of the supplier the build hands its `RetryStrategy` gets that same source back and opens
nothing. The supplier runs one call at a time, and a call after `build()` ended throws an `IllegalStateException`.
When the retry ends and the source has been closed or has stopped for good since its call, `build()` throws a
`RabbitMqSourceException` that says which. It doesn't build a second source, since the model would refuse that
source's call.

**`declareTopology(false)` checks that the queue exists.** The build runs a passive declare, which creates nothing,
and a missing queue fails `build()`. The default retry strategy doesn't retry the broker's `NOT_FOUND`. The passive
declare proves the queue exists at that moment only. The queue still has to keep the events published to it until
the source consumes them, in both topology modes, and a message TTL or a length limit can drop them before that.

**Kafka is apart on one point.** The consumer's position is fixed by its first poll, which comes after the accepted
call. `auto.offset.reset=latest` skips the records published before that poll, and `by_duration:<duration>` skips
those published more than that duration before it. Both are scopes the caller chooses over the default, `earliest`,
and the builder javadoc says so.

### Options not taken

* **Keep the fence of ADR 189 as it was.** A second source, a rebuilt source and a retried build after the read keep
  losing events with nothing logged.
* **Accept the late call and read the missed events again.** The catch-up would have to read the event store again
  from its last read up to the late bind, while live events arrive, and its marker would have to wait for that read.
  ADR 189 rejected the same thing for the first source. Replaying the missed events is left for
  [#1634](https://github.com/johanhaleby/occurrent/issues/1634).
* **Refuse in the source only.** ADR 189's reason still holds. The source can't see the catch-up's read.
* **Fix the Kafka position before the call.** The consumer fixes its position in a poll, and a poll before the call
  would join the consumer group and fetch records for a source the model may then refuse. With the first poll after
  the accepted call, a refused Kafka source polls nothing and commits nothing.
* **Close the accepted RabbitMQ source when the build fails after its call.** It breaks an application that kept the
  source consuming in 0.34.0, and the close itself has several ways to fail. It's left as it was.
* **Build a replacement source when the accepted one was found closed.** The model would refuse the replacement's
  call, so the build would fail anyway, after opening a channel for nothing.
* **Put a deadline on a retry callback.** A callback that waits for a catch-up on the same model, or for a delivery
  through the source while a handler waits for `build()`, never ends. I added no deadline. The `retryStrategy(..)`
  javadoc and the catch-up's warning describe the wait for a catch-up, the upgrade guide for 0.35.0 describes both,
  and the application ends either one by moving one of the two waits after `build()` returned.

## Consequences

* A source whose call comes after a catch-up on its model or feed read the event store fails its `build()` instead of
  losing events. Every source on one model or feed is built before its catch-up starts. In Spring Boot that means a
  `@Bean` method that isn't `@Lazy`. Only the first source can come later, since the catch-up waits for it.
* A refused model or feed stays refused. Recovery is a new model or feed, or a restart, and the events stored since
  the read have to be replayed, for example by deleting the catch-up marker. The upgrade guide for 0.35.0 has the
  steps.
* The refusal reports a source that came too late. It doesn't get the missed events back. Events routed only to that
  source's queue, stored after the catch-up read the event store and before the queue was bound, reached nothing.
* For a Kafka source with `earliest` the refusal is stricter than it needs to be, since the topic keeps the records.
* A refused RabbitMQ build leaves the queue and bindings it declared on the broker. When another consumer
  reads from that queue, it gets the events those bindings route there.
* A RabbitMQ retry callback that waits for a catch-up on the same model or feed, before the call was accepted, waits
  forever. In 0.34.0 that catch-up read the event store with nothing bound.
* A RabbitMQ retry callback that waits for a delivery through the source while a handler of that source waits for
  `build()` to return waits forever, since there is one source and one thread runs its handler.
* A RabbitMQ `build()` that throws after its source's call was accepted leaves that source consuming, as in 0.34.0,
  and gives the caller nothing to close it with.
* `declareTopology(false)` with a missing queue fails `build()`, where 0.34.0 returned. The user of the `Connection`
  needs no permission for the passive declare on RabbitMQ 4.2.5 and earlier, the configure permission on 4.2.6 and
  4.3.0, and any of configure, write and read on 4.2.7, 4.3.1 and later.
* A subclass that overrides `liveFeedReady()` or `isLiveFeedReady()` stops compiling. Both methods are new in 0.35.0.
* There is no OpenRewrite recipe, since a recipe can't change the order in which an application builds its sources.
