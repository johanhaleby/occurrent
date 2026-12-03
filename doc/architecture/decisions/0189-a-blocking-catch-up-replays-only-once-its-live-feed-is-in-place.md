# 189. A blocking catch-up replays only once its live feed is in place

Date: 2026-12-03

## Status

Accepted. Decides [#1282](https://github.com/johanhaleby/occurrent/issues/1282), for 0.35.0. Amends decision 1 of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md), which added no method to
`PushSubscriptionModel` or `DomainEventFeed` and left the order of a source's build and a catch-up's
subscribe to the application.

**Scope.** The blocking `CatchupThenPushSubscriptionModel`, and the blocking `DomainEventFeed` with the
`CatchupProjectionFeed` under it. The reactor stack, `DomainEventFeed.goLive`, a subscription on a
`PushSubscriptionModel` with no catch-up in front, and a restart that adds a binding behind a written catch-up marker
are not decided here.

## Context

A blocking catch-up reads the event store once from the beginning, and relies on its live feed for every event stored
after that read. A `RabbitMqCloudEventSource` or `RabbitMqDomainEventSource` declares and binds its queue inside
`build()`, and RabbitMQ routes a published message only to the queues bound at that moment.

So when a source is built after its catch-up has started reading, an event stored after the replay's last read and
published before the bind reaches neither the replay nor the queue. One order that loses it:

1. `@Projection(source = PUSH)` subscribes a `CatchupThenPushSubscriptionModel` from `afterSingletonsInstantiated`.
2. The replay reads an empty store, goes live and writes its marker.
3. Event E is stored, and the forwarder publishes it. Another queue is bound to E's routing key, so the `mandatory`
   publish succeeds.
4. An `ApplicationRunner` builds the source, which declares and binds the queue.

The handler never gets E, and the marker keeps every later start from replaying it. 0.34.0 documented the rule that
the source has to be built first, in `changelog.md` and the source's javadoc. Nothing enforced the rule, and nothing
reported a breach. A source built in a `@Lazy` bean, an `ApplicationRunner` or an `ApplicationReadyEvent` listener
broke it with nothing logged.

Only the catch-up knows when it reads, and only the source knows when its queue is bound. A check in the source alone
comes after the marker in the order above, so it can report the loss but not prevent it.

The Kafka sources have the same build order and don't lose. They read from `earliest` unless the caller sets
otherwise, and the topic keeps the records whether a consumer group exists or not.

## Decision

**A blocking catch-up doesn't read the event store until its live feed says it is in place.** `PushSubscriptionModel`,
`DomainEventFeed` and `CatchupProjectionFeed` get `liveFeedReady()`, which a feeder calls once whatever feeds them is
in place. It opens a fence that stays open. A second call does nothing. `DomainEventFeed` passes the call on to the
feed registered on it, whether the projection registers before or after the call.

**Every shipped source makes the call.** `RabbitMqCloudEventSource` and `RabbitMqDomainEventSource` make it last in
`start`, once the queue is declared and bound, so after a declare or a bind that throws, the fence stays closed. With
`declareTopology(false)` the source declares nothing and makes the call once it is started, so the platform that owns
the topology creates the queue and its bindings before the source is built. `KafkaCloudEventSource` and
`KafkaDomainEventSource` make it at the end of `build()`.

**The wait sits in front of `BlockingHandover`.** `CatchupThenPushSubscriptionModel` waits on the replay's own thread,
before `handover.catchUp(..)`, so the store head the replay records is read after the bind. `CatchupProjectionFeed`
waits in `catchUp()` on the calling thread, before `handover.catchUp(..)`. Nothing inside `BlockingHandover` changes,
so the handover rules of ADRs 131, 177 and 187 apply unchanged once the wait is over.

**A stop, a cancel or a shutdown ends the wait, with no replay and no marker.** On `CatchupThenPushSubscriptionModel`
the wait asks the same question the replay asks before each event, whether the model is stopped or shutting down and
whether the attempt still owns its id, every 50 ms. After a stopped wait the subscription is in the state a stopped
replay puts it in, with its launcher kept, so `start(true)` or `resumeSubscription(id)` launches it again and it waits again. A
cancel removes the launcher. On the feed, a `stopCatchUp()` made after the `catchUp()` ends the wait. The wait asks
once more after the fence opens, so a stop made just before `liveFeedReady()` still ends it without a replay.

**An interrupt ends the wait, replays nothing and stays on the thread.** On the feed, `catchUp()` and `catchUpAll()`
then throw an `IllegalStateException` with the `InterruptedException` as its cause, rather than return. The annotation
registrar records a catch-up that returns as live, and retries a `BACKGROUND` catch-up only when it throws on an
interrupted thread, so a return would record a catch-up that never replayed as live.

**The wait holds no lock.** It runs without the model's monitor and without a handover lock, so a `start(..)`,
`stop()`, `cancelSubscription(id)` or `shutdown()` made while a catch-up waits takes effect at once, in the order
[ADR 177](0177-a-lifecycle-call-takes-effect-at-one-instant-as-in-some-serial-order.md) sets. `shutdown()` waits for
the replay to end as it did before, and a waiting replay ends within 50 ms of the shutdown.

**The wait is on by default and has no timeout.** It logs a warning every 10 seconds that names `liveFeedReady()`.
While it waits, `isReadyForLiveDelivery(id)` answers `false` and `isCatchingUp(id)` answers `true`.

**A Spring Boot startup that would wait forever fails instead.** A `@Projection` or `@Saga` with `source = PUSH` waits
for its catch-up while the application context refreshes, unless its `startupMode` is `BACKGROUND`. That wait runs on
the thread that refreshes the context, once the context has created its singletons, so `liveFeedReady()` has to have
been called by then. A RabbitMQ or Kafka source built in a `@Bean` method that isn't `@Lazy` makes the call before that
method returns. A source built after the refresh, in an `ApplicationRunner` or an `ApplicationReadyEvent` listener,
can't be built until the refresh is done, so the catch-up would wait forever and the application would never start.
So before that wait the annotation registrars ask `isLiveFeedReady()` once, and when it answers `false` the startup
fails with an `IllegalStateException`. Its message names the id and the three setups that start: a `@Bean` method that
isn't `@Lazy`, `startupMode = BACKGROUND`, or `occurrent.subscription.mode=manual` with `ManualStartPushSources.start(id)`
called after the build. A feeder written by hand that makes the call from another thread makes it before its `@Bean`
method returns, or uses `startupMode = BACKGROUND` or manual mode. The registrars ask the same question of a
subscription registered on the refresh thread while those catch-ups run, by a bean a replay on that thread builds. A
`BACKGROUND` catch-up, a manual start and a subscription registered once the refresh is done still wait, because the
code that builds the source can still run while they do.

With the fence, every order of the bind and the subscribe reads like the order in which the source is built first. A
replay that starts after the bind reads every event stored before it, and every event stored later was published
after the bind, so the queue holds it.

### Options not taken

* **The same fence, opt-in.** A model built without the option, which is every 0.34.0 deployment, keeps the loss. It
  costs as much code as the default and closes the hole only for those who find the option.
* **Refuse a late build in the source.** `build()` would throw once the model has a subscription. It comes after the
  marker in the order above, so the event is still lost. It also misses a build that runs at the same time as a
  subscribe, and refuses a late build on a restart whose queue already exists, which 0.34.0 allows.
* **Let a Spring Boot startup wait like any other catch-up.** The application never starts, and the only sign of why
  is a warning every 10 seconds. A timeout on the wait would fail a startup whose source is only slow to build, so the
  startup asks `isLiveFeedReady()` once, at the point where a source built in a `@Bean` method has made the call.
* **Read the gap again after a late bind.** Events from the store would arrive alongside events from the queue, so the
  handover would have to leave live again to keep them in order, and the marker would have to wait for that read. It
  reopens the handover and the marker meaning of ADR 179 for a case a wait handles.
* **Let the catch-up take the built source.** A constructor that takes the source would enforce the order, but it
  reverses ADR 133 decision 1, and the constructor that takes a push model would still allow the losing order.

## Consequences

* A source built after its catch-up's `subscribe`, `catchUp` or `catchUpAll` no longer loses events. A slow broker
  stops being a hazard, since the catch-up waits while `build()` retries. A Kafka source whose `auto.offset.reset` is
  `latest` is the exception, since it skips the records published before its first poll.
* It's a breaking change for code that feeds a `PushSubscriptionModel` or a `DomainEventFeed` by hand behind a
  catch-up, such as an HTTP endpoint or an event store listener. That code calls `liveFeedReady()` once, or its
  catch-up waits and logs. No OpenRewrite recipe can add the call, since it goes in the user's feeder. The upgrade guide
  for 0.35.0 has the migration.
* The wrong order is no longer silent, and it can stop an application from starting. A `@Projection` or `@Saga` with
  `source = PUSH` waits for its catch-up while the application context refreshes, unless its `startupMode` is
  `BACKGROUND`. When its source is built after the refresh, in an `ApplicationRunner` or an `ApplicationReadyEvent`
  listener, the startup fails with a message that names the id and the three setups that start. 0.34.0 started and
  lost events with nothing logged. Such a source is built in a `@Bean` method that
  isn't `@Lazy`, or keeps its late build and sets `startupMode = BACKGROUND`, or sets `occurrent.subscription.mode=manual`
  and calls `ManualStartPushSources.start(id)` after the build.
* A call to `CatchupProjectionFeed.catchUp()` that the view makes while it applies an event waits for the fence too.
  When a feeder delivers events without having made the call, the view's handling of that event waits until it does.
* `DomainEventFeed.goLive` and a subscription on a `PushSubscriptionModel` with no catch-up in front read no history,
  so a source built after them still misses what was published before its bind. Their javadoc says so.
* The reactor catch-up has the same build order and no fence. That, and a restart that adds a binding behind a written
  marker, are left for later issues.
