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
waits in `catchUp()` on the calling thread, before `handover.catchUp(..)`. `BlockingHandover` gains only
`leaveLiveUntilNextCatchUp()`, which the next section uses, so the handover rules of ADRs 131, 177 and 187 apply
unchanged once the wait is over.

**A stop, a cancel or a shutdown ends the wait, with no replay and no marker.** On `CatchupThenPushSubscriptionModel`
the wait asks the same question the replay asks before each event, whether the model is stopped or shutting down and
whether the attempt still owns its id, every 50 ms. After a stopped wait the subscription is in the state a stopped
replay puts it in, with its launcher kept, so `start(true)` or `resumeSubscription(id)` launches it again and it waits
again. A cancel removes the launcher. On the feed, `catchUp()` counts the stops made so far when it starts, and only
a `stopCatchUp()` made after that count ends its wait, so a later `catchUp()` on the same feed still replays. The
annotation registrar's `close()` withdraws every registration it made on a `DomainEventFeed` for a catching-up
`@Projection` before it stops the catch-ups it started, and every catch-up of a feed asks whether the registration on
it is withdrawn right after `catchUp()` has counted the stops. The registrar names each `register(..)` call with a new
key, adds the key to the ones `close()` withdraws before it calls `register(..)`, and holds no lock while
`register(..)` runs, since `register(..)` calls the application's `PositionOrderedReader`. The feed takes the key when
`register(..)` starts and keeps it with the registration that call makes, so only that registration holds it. A
reader that stalls doesn't hold up `close()`. A `close()` that runs while `register(..)` does, or from inside the
reader, withdraws the key before the feed holds it. A `register(..)` that throws makes no registration, and the
registrar takes its key back out. A registration the application made holds a key of its own, also when it is of the
same view object, so none of its catch-ups is withdrawn, on a feed a manual `start(id)` never reached too. A catch-up
asked for after the withdrawal returns without waiting, reading the store or replaying, whoever asks for it and on whatever thread, the
projection's own fold included. A catch-up the registrar started just before `close()` either sees the withdrawal and
returns the same way, or counted the stops before `close()` made its stop, which then ends it. So `close()` stops each
of its own catch-ups once, and waits only for those. A catch-up the application started before the withdrawal is the
application's to stop with `stopCatchUp()`. The wait asks once more after the fence opens, so a stop made just before
`liveFeedReady()` still ends it without a replay.

**A stop that reaches a waiting catch-up ends it, whatever comes before the catch-up notices.** The wait asks every
50 ms, so a `stop()` and a `start(false)` can both come between two asks. A stopped flag alone can't see that, since
the start clears it. `CatchupThenPushSubscriptionModel.stop()` marks every replay in flight, and a marked replay stops
at its next check, in the wait, before an event, before it goes live or before it writes its marker, with no handler
call. Nothing takes the mark back, since what the replay read of the history can predate an event the stopped live
feed dropped. Under `start(true)` the replay that stops launches a new one, which waits again. A `resumeSubscription(id)`
that finds the marked replay still holding the id takes the id from it and launches a new one, which reads the history
once the marked one has ended, so the two never call the handler at the same time. That covers a marked replay that
has already decided to leave too, which would otherwise leave under `start(false)` with nothing to launch it again. A
replay the stop reached after its last check goes live, and its marker check can skip the write, so going live proves
nothing. It ends as a stopped replay does, with its launcher kept, and the new replay skips the history only when
that one finished writing its marker before the stop reached it. The replay asks again once its write is done, and a
write the stop reached first doesn't count, whatever the store holds. Until the new replay has read the history, its
live events are buffered, or refused to a broker, rather than handed to the handler. `resumeSubscription(id)` and
`start(true)` take the handover out of live with `leaveLiveUntilNextCatchUp()` before they unpause the registration,
and a replay does the same before each `catchUp(..)`, so the handler gets an id's events in store order. Applying an
event twice is acceptable here and skipping one is not. The handler check had the same gap before this decision, and
the mark closes it too.

**Each id has a lock of its own, taken before the model's monitor and never after it.** The first call that touches
an id creates it, `cancelSubscription(id)` included, so a cancel and a first `subscribe` of the same id always meet on
it. The replay reads the marker, writes it and asks again after the write on that lock, on its own thread.
`cancelSubscription(id)` deletes the marker on it and takes the monitor only once it has, for the removal. So a slow
store holds up a cancel of the same id and that id's replay, and no lifecycle call of another id. Nothing else takes
the lock. The model calls no listener and no handler while it holds the monitor or a lock of an id, so a
`CatchupListener` that calls back into the model waits for nothing the model holds. `catchupStarted` is called on the
replay's own thread before anything it delivers, once the call for the replay that took the id before it has been
made, and only while the replay still holds the id. The feed needs no mark, since
`stopCatchUp()` moves a count the catch-up compared against from its start. A catch-up that a stop ended is never
recorded live. The annotation registrar records one that returns as live only when the feed answers
`isReadyForLiveDelivery()`, and as `NotStarted` otherwise, which is what a stopped subscription model reports. It asks
the feed again whenever the status is read, so a later `catchUp(id)`, `catchUpAll()` or `goLive(id)` the application
calls on the feed reads `Live` once the feed has gone live.

**An interrupt ends the wait and replays nothing.** On the feed, `catchUp()` and `catchUpAll()` then throw an
`IllegalStateException` with the `InterruptedException` as its cause, rather than return, and leave the thread
interrupted. The annotation registrar retries a `BACKGROUND` catch-up only when it throws on an interrupted thread, so
a return would leave a catch-up that never replayed with no retry. On
`CatchupThenPushSubscriptionModel` the wait is retried and given up like a replay that fails on an interrupt, so after 3
retries the handle `subscribe` returned throws, and the interrupt is back on the thread.

**A full live buffer ends the wait and fails the catch-up.** The subscription is on the live feed while it waits, so
`PushSubscriptionModel.accept(..)` buffers the events for it. Once the buffer holds `maxBufferedEvents`, 100,000 by
default, the next event fails the catch-up for good. The wait asks for that every 50 ms too, and the model then
fails the catch-up the way it fails a replay, with no marker and a registration that refuses every later event.
On the feed, a failure recorded while `catchUp()` waits, from a `goLive()` for example, ends the wait with that failure.

**The wait holds no lock.** It runs without the model's monitor and without a handover lock, so a `start(..)`,
`stop()`, `cancelSubscription(id)` or `shutdown()` made while a catch-up waits takes effect at once, in the order
[ADR 177](0177-a-lifecycle-call-takes-effect-at-one-instant-as-in-some-serial-order.md) sets. `shutdown()` waits for
the replay to end as it did before, and a waiting replay ends within 50 ms of the shutdown.

**The wait is on by default and has no timeout.** It logs a warning every 10 seconds that names `liveFeedReady()`.
While it waits, `isReadyForLiveDelivery(id)` answers `false` and `isCatchingUp(id)` answers `true`.

**A Spring Boot start that would wait for a catch-up whose live feed isn't ready catches up in the background
instead.** Just before a start of an annotated subscription would wait for its catch-up, on whatever thread, the
annotation registrars ask `isLiveFeedReady()` of the feed, or of the `CatchupThenPushSubscriptionModel` behind the
subscription model. When it answers `false`, the start doesn't wait, the catch-up replays on a thread of its own once
the call is made, and the registrar logs one warning that names the id and `liveFeedReady()`. A source built after the
refresh, in an `ApplicationRunner` or an `ApplicationReadyEvent` listener, can't be built until the refresh is done,
so a wait there would hold the startup for good. `liveFeedReady()` can't be undone, so a `true` answer stays true. A
push `@Saga` that catches up in the background fires its timers only while the model answers
`isReadyForLiveDelivery(id)`, so it fires none before its catch-up has gone live and none once that catch-up has
failed, when its registration stays to refuse every live event. A startup waits for the source at all because the fence is before the replay's first read. Moving the fence after the
history was considered and left for a later change.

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
  is a warning every 10 seconds.
* **Fail the startup instead of waiting.** It refuses a source built after the refresh, which works once it is built.
  Telling a start during the refresh from a later one by its thread also let a start from a replay on a catch-up
  thread, or from a `SmartLifecycle`, hold the startup for good.
* **Move the fence after the history.** The replay would read the history before the source is built. It stays open
  for a later change.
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
  catch-up waits and logs, and on a `PushSubscriptionModel` the events `accept(..)` buffers meanwhile fail the catch-up
  for good once they reach `maxBufferedEvents`, 100,000 by default. No OpenRewrite recipe can add the call, since it
  goes in the user's feeder. The upgrade guide for 0.35.0 has the migration.
* The wrong order is no longer silent. An annotated subscription that would wait for a catch-up whose source isn't
  built yet catches up in the background and logs a warning that names its id. 0.34.0 started and lost events with
  nothing logged.
* A call to `CatchupProjectionFeed.catchUp()` that the view makes while it applies an event waits for the fence too.
  When a feeder delivers events without having made the call, the view's handling of that event waits until it does.
* `DomainEventFeed.goLive` and a subscription on a `PushSubscriptionModel` with no catch-up in front read no history,
  so a source built after them still misses what was published before its bind. Their javadoc says so.
* The reactor catch-up has the same build order and no fence. That, and a restart that adds a binding behind a written
  marker, are left for later issues.
