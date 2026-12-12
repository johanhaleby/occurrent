# 189. A blocking catch-up replays only once its live feed is in place

Date: 2026-12-03

## Status

Accepted. Decides [#1282](https://github.com/johanhaleby/occurrent/issues/1282), for 0.35.0. Amends decision 1 of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md), which added no method to
`PushSubscriptionModel` or `DomainEventFeed` and left the order of a source's build and a catch-up's
subscribe to the application. Amended by
[ADR 191](0191-a-live-feed-ready-after-a-catch-up-read-is-refused.md), which refuses a `liveFeedReady()` that comes
after a catch-up read the event store.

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
in place. It opens a fence that stays open. A second call does nothing until a catch-up has been let through to read
the event store, and from then on every call throws, as
[ADR 191](0191-a-live-feed-ready-after-a-catch-up-read-is-refused.md) decides. `DomainEventFeed` shares its fence with
the feed registered on it, whether the projection registers before or after the call.

**Every shipped source makes the call.** `RabbitMqCloudEventSource` and `RabbitMqDomainEventSource` make it last in
`start`, once the queue is declared and bound, so after a declare or a bind that throws, the fence stays closed. With
`declareTopology(false)` the source declares nothing, checks with a passive declare that the queue exists and makes
the call once it is started, so the platform that owns the topology creates the queue and its bindings before the
source is built. `KafkaCloudEventSource` and `KafkaDomainEventSource` make it at the end of `build()`. ADR 191 has
what a source does before and after its call is accepted.

**The model waits in front of `BlockingHandover`, and the feed waits in the replay the handover runs.**
`CatchupThenPushSubscriptionModel` waits on the replay's own thread, before `handover.catchUp(..)`, so the store head
the replay records is read after the bind. `CatchupProjectionFeed` waits in the `replay()` of the source it hands to
`handover.catchUp(..)`, right before the first read. A `catchUp()` the view calls from its fold reaches the handover
without waiting, and the handover defers its replay until the fold has returned, as it did before the fence. The
replay waits then, on the thread that runs it. The feed handles the events fed during that wait the way it does during
a replay, and a catch-up that finds its marker written doesn't wait.

**Every stop, wait and status read follows five rules.**

1. A call that offers an event to the handover at some moment decides what to do from the handover's own state at that
   moment, and the status of a projection read at some moment is the phase its feed is in at that moment. Nothing
   reads a copy that an earlier call recorded, such as a stop the model wrote on the handover or a `Live` the
   annotation registrar recorded.
2. A caller whose stop came at some moment applies no event to the view after the replay or the drain next looks for
   a stop, with the one exception below. They look before every fold, so a fold that was past its last look when the
   stop came may still run. The handover asks the source for a stop each time, by rule 1, and nothing writes a stop on
   the handover, so a stop can't refuse a fold under the handover's lock the way a withdrawal does by rule 4.
3. A catch-up or go-live that a caller accepted at some moment is ended by every stop made after that moment, whichever
   thread runs it and whenever.
4. No fold of a feed is admitted after `BlockingHandover.withdraw()` returns, in any order of the withdrawal, a stop, a
   cancel, a live offer and an `acceptAndWait`, with two exceptions. A replay whose last `keepReplaying()` came before
   the withdrawal and whose `replayCompleted()` has not run yet still has the view flush what it buffered, since
   `replayCompleted()` reads no withdrawal. A live offer made while `register(..)` is still running, before
   `CatchUpWanted.closesOnWithdrawal(..)` has tied the handover to the registration's key, is admitted, since the
   withdrawal has not reached the handover. Both orders are the same on main. Apart from those, the
   handover admits each fold under its lock, right before the fold runs, and `withdraw()` takes that lock. A fold
   admitted before may still finish, and the withdrawal waits for no fold. Every `acceptAndWait` waiting on the feed
   is answered when `withdraw()` runs. It returns for a key the replay applied once `replayCompleted()` has returned,
   after the source's `alreadyDeliveredByReplay(..)` call for it has run on the caller's thread, and it throws for
   every other key. One that waits for a running drain to end before the handover takes it in is answered by the same
   rule, not by that drain. One whose call a drain has already started is answered by that drain once the call
   returns, and as refused when an interrupt ended the call, so the call runs once for that event.
   `CatchUpWanted.withdraw(key)` calls `withdraw()` on the handover of the registration that holds the key, which the
   application context's close does for each registration the starter made.
5. By default a stopped drain writes no marker. The blocking `CatchupThenPushSubscriptionModel` drops events while
   stopped, so it needs the next replay to recover them even if `start(true)` ran before the stopped attempt returned.
   Only a source whose caller retries every refused or deferred event can opt in to writing the marker after a
   stopped drain. Blocking `CatchupProjectionFeed` and `DomainEventFeed` do so once `replayCompleted()` has returned.
   With marker storage the next catch-up skips the history the view may already have committed. The broker can still
   redeliver a live copy of a replayed event. A drain that throws writes no marker.

Each wait, go-live, drain and status read was checked against them:

| Where | How it follows the rules |
| --- | --- |
| `CatchupThenPushSubscriptionModel.stop()`, `cancelSubscription(id)`, `shutdown()` | They write nothing on the handover. A catch-up waiting for a live delivery or another catch-up asks its source every 50 ms whether to keep going, so the stop ends the wait without a wake. |
| The wait of a catch-up for a running live delivery, ended by a stop | The catch-up returns without applying an event. The thread that ends the last live delivery delivers what buffered and takes the feed live again, so a feed that was live never ends stopped from a stopped catch-up. |
| A drain whose caller's stop came while it waits for a live delivery of a key it holds | It stops before its next delivery. A feed a stopped catch-up left to go live again goes live once that delivery ends. |
| A stopped catch-up when no live delivery runs any more | This covers the drain after a stopped or failed replay, which waited the live deliveries out first, and a catch-up whose wait the stop ended as the last delivery ended. No other thread would deliver what buffered, so the caller delivers it, as in 0.34.0. This is the exception to rule 2. |
| A catch-up an interrupt ends while a live delivery runs | It drains on its own thread, as before. An interrupt is not a stop. |
| `goLive(id)` that the Spring Boot starter runs on a thread of its own | The starter counts the stops when it accepts the call, as it already did for a catch-up. |
| `PushCatchupStatus` for a `@Projection` on a `DomainEventFeed` | `Live` only while the feed takes live events, `Failed` once it refuses every event for good, otherwise the recorded state with `Live` read as `NotStarted`. |
| The drain that the thread ending the last live fold runs, after the starter's `close()` withdrew the registration | Every drain, that one too, reads the withdrawal under the handover's lock before each round and right before each fold, and a withdrawn handover never goes live. The withdrawal stops the drain where it is, also on a feed that was live before. This follows rule 4. |
| A live offer, or a replay inside the event id function, when the withdrawal comes | A live offer after `withdraw()` is refused as stopped, once the handover is tied to the registration's key, and `isReadyForLiveDelivery()` answers `false` from then on, so `KafkaDomainEventSource` and `RabbitMqDomainEventSource` stop consuming for it. The replay reads the withdrawal after the event id function and before the fold, and stops the way a stop does. This follows rule 4. |
| A stop during `replayCompleted()` or during the drain after it | Rule 5 lets the blocking projection feeds mark the history the view may have committed. The blocking push subscription replays to recover missed events. |
| `ReactiveHandover` | It records the marker after `replayCompleted()` with no stop check in between. Rule 4 has nothing to apply to, since the reactive starter only stops its catch-ups at `close()` and withdraws no registration. |

**A stop, a cancel or a shutdown ends the wait, with no replay and no marker.** On `CatchupThenPushSubscriptionModel`
the wait asks the same question the replay asks before each event, whether the model is stopped or shutting down and
whether the attempt still owns its id, every 50 ms. A `start(..)`, `start(false)` included, made before the attempt
gives up its id overtakes the stop, and the replay runs once `liveFeedReady()` is called. The attempt gives up its id
and asks whether a start came after the stop in one step under the model's monitor, and launches the replay again when
one did and the id was still its own. So a `start(false)` and a `resumeSubscription(id)` that come after the attempt
saw the stop and before it gave up its id don't leave a started subscription with nothing replaying, and an attempt a
cancel ended doesn't launch the replay a later `subscribePaused(id, ..)` holds back. It loses no events. After a
stopped wait that gave up its id before any start, the subscription is in the state a stopped replay puts it in, with
its launcher kept, so `start(true)` or `resumeSubscription(id)` launches it again and it waits again. A cancel removes
the launcher. On the feed, `catchUp()` counts the stops made so far when it starts, and only a `stopCatchUp()` made
after the count of every `catchUp()` in the waiting replay ends the wait. The handover runs the catch-ups the view
asked for from its folds as one replay, through the replay of the last one asked for, and that one can have
counted before a stop that another one in the same replay came after, so the wait asks the handover whether any
catch-up in the replay came after the last stop. A `goLive()` asked for from a fold is never part of that replay.
The handover runs the asks in the order they were made, from any thread, so a `goLive()` asked after a `catchUp()`
runs once that catch-up has ended, and a `catchUp()` asked after a `goLive()` runs on its own after it. An ask whose
fold has not returned holds up the asks behind it. Each of those whose fold has returned is given up and logged once
10 seconds, the same bound as `LIFECYCLE_WAIT`, have passed since it was made, so a later ask moves no earlier ask's
deadline. A stop or a failure that refuses such an ask takes it off the queue at once, so it holds up nothing. That
includes an ask that waits for a live delivery to end. A catch-up takes the feed off live before that wait, so a live
feed buffers while it waits, and when a stop refuses the ask, the feed delivers what it buffered and goes live again.
A `catchUp()` called on its own thread that waits for a live delivery the same way returns on a `stopCatchUp()` too,
while that delivery still runs, and applies nothing to the view. The thread that ends the last running live delivery then delivers
what the feed buffered and takes it live again. Every drain, whether
after that refusal, in a `goLive()` or in a `catchUp()` with nothing to replay, first waits for each live delivery
that started before the feed went off live and still delivers an event the feed holds a copy of, so the feed never
delivers such a copy while the delivery that can still apply or throw for its key runs. When that delivery applies the
event, every copy the feed holds of it counts as applied there and then, and when it throws, the drain delivers the
copy. A replay marks each copy of an event it applied the same way, so no copy is applied twice, however soon later
events push its key out of the de-dup cache. A stop or an interrupt ends that wait, and the feed then stays off live
with the copies buffered for the next `catchUp()` or `goLive()`, which returns only once it delivered them. A feed that
a stopped `catchUp()` left to go live again still goes live once that delivery ends. A
`goLive()` or a `catchUp()` with nothing to replay that waits behind a replay sets nothing on it, so a stop that
ends that replay doesn't make it deliver the buffer and go live. The call waits for that replay and for every replay or
drain that starts meanwhile, and then drains the buffer itself under its own stop. A `goLive()` asked for from a fold
checks the feed's stops in the drain it runs, so a stop made after the ask keeps it from going live. The annotation
registrar counts the stops when it accepts a `goLive(id)` for a projection with `catchup = NONE`, which it runs on a
thread of its own when `start(id)` is called from a fold, so a `stopCatchUp()` made after `start(id)` returns keeps it
from going live. A `catchUp()` on
another thread waits for the replay before it to end and then replays on its own, so it doesn't keep that replay
waiting, and a stop made before it doesn't end its own replay. The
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

**An interrupt ends the wait and replays nothing.** On the feed, `catchUp()` and `catchUpAll()` then throw an
`IllegalStateException` with the `InterruptedException` as its cause, rather than return, and leave the thread
interrupted. The annotation registrar retries a `BACKGROUND` catch-up only when it throws on an interrupted thread, so a
return would leave a catch-up that never replayed without a retry. A
`catchUp()` interrupted while it waits for a catch-up already running throws an `IllegalStateException` too and leaves
the thread interrupted, unless a `stopCatchUp()` came after it. The feed reads the interrupt from what the handover's
`catchUpReportingOutcome` returns rather than from the thread's flag, since a fold the handover runs after the wait can
clear the flag. For the same reason the handover doesn't run on that thread a replay such a fold asked for, which
would wait at a feed that isn't ready as if the thread were never interrupted. It starts a virtual thread for that
replay, as `acceptOrDefer(..)` does for a replay a fold asks for, so the replay runs without another call into the
feed. That thread waits for `liveFeedReady()` when it hasn't been called. A `catchUp()` retried while that replay runs
waits for it and replays nothing when that replay wrote the marker, since a replay reads the marker again once no other
replay is running, right before it starts. On
`CatchupThenPushSubscriptionModel` the wait is retried and given up like a replay that fails on an interrupt, so after 3
retries the handle `subscribe` returned throws, and the interrupt is back on the thread.

**A full live buffer ends the wait and fails the catch-up.** The subscription is on the live feed while it waits, so
`PushSubscriptionModel.accept(..)` buffers the events for it. Once the buffer holds `maxBufferedEvents`, 100,000 by
default, the next event fails the catch-up for good. The wait asks for that every 50 ms too, and the model then
fails the catch-up the way it fails a replay, with no marker and a registration that refuses every later event.
On the feed, a failure recorded while `catchUp()` waits ends the wait with that failure.

**The wait holds no lock.** It runs without the model's monitor and without a handover lock, so a `start(..)`,
`stop()`, `cancelSubscription(id)` or `shutdown()` made while a catch-up waits takes effect at once, in the order
[ADR 177](0177-a-lifecycle-call-takes-effect-at-one-instant-as-in-some-serial-order.md) sets. `shutdown()` waits for
the replay to end as it did before, and a waiting replay ends within 50 ms of the shutdown. A `stop()` changes nothing
on the handover, so an event written between the `stop()` and the replay that `start(true)` launches again is buffered
there, and that replay delivers it, also when it finds the marker written.

**The wait is on by default and has no timeout.** It logs a warning every 10 seconds that names `liveFeedReady()`.
While it waits, `isReadyForLiveDelivery(id)` answers `false` and `isCatchingUp(id)` answers `true`.

**A Spring Boot start that would wait for a catch-up whose live feed isn't ready catches up in the background
instead.** Just before a start of an annotated subscription would wait for its catch-up, on whatever thread, the
annotation registrars ask `isLiveFeedReady()` of the feed, or of the `CatchupThenPushSubscriptionModel` behind the
subscription model. When it answers `false`, the start doesn't wait, the catch-up replays on a thread of its own once
the call is made, and the registrar logs one warning that names the id and `liveFeedReady()`. A source built after the
refresh, in an `ApplicationRunner` or an `ApplicationReadyEvent` listener, can't be built until the refresh is done,
so a wait there would hold the startup for good. `liveFeedReady()` can't be undone, so a `true` answer stays true. A
startup waits for the source at all because the fence is before the replay's first read. Moving the fence after the
history was considered and left for a later change.

With the fence, every order of the first source's bind and the subscribe reads like the order in which the source is
built first. A replay that starts after the bind reads every event stored before it, and every event stored later was
published after the bind, so the queue holds it. A source whose call comes after the replay started reading fails its
build, as ADR 191 decides.

### Options not taken

* **The same fence, opt-in.** A model built without the option, which is every 0.34.0 deployment, keeps the loss. It
  costs as much code as the default and closes the hole only for those who find the option.
* **Refuse a late build in the source.** `build()` would throw once the model has a subscription. It comes after the
  marker in the order above, so the event is still lost. It also misses a build that runs at the same time as a
  subscribe, and refuses a late build on a restart whose queue already exists, which 0.34.0 allows. ADR 191 refuses a
  late call at the fence instead, which sees the catch-up's read.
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

* A source built after its catch-up's `subscribe`, `catchUp` or `catchUpAll`, while the catch-up waits for its call,
  no longer loses events. A source whose call comes after the catch-up started reading fails its build, see ADR 191.
  A slow broker stops being a hazard, since the catch-up waits while `build()` retries. A Kafka source whose
  `auto.offset.reset` is `latest` or `by_duration:<duration>` is the exception, since it skips the records published
  before its first poll, or more than that duration before it, as its builder's javadoc says.
* It's a breaking change for code that feeds a `PushSubscriptionModel` or a `DomainEventFeed` by hand behind a
  catch-up, such as an HTTP endpoint or an event store listener. That code calls `liveFeedReady()` once, or its
  catch-up waits and logs, and on a `PushSubscriptionModel` the events `accept(..)` buffers meanwhile fail the catch-up
  for good once they reach `maxBufferedEvents`, 100,000 by default. No OpenRewrite recipe can add the call, since it
  goes in the user's feeder. The upgrade guide for 0.35.0 has the migration.
* The wrong order is no longer silent. An annotated subscription that would wait for a catch-up whose source isn't
  built yet catches up in the background and logs a warning that names its id. 0.34.0 started and lost events with
  nothing logged.
* A call to `CatchupProjectionFeed.catchUp()` that the view makes while it applies an event returns without waiting,
  and the replay it asks for waits once the view has returned. When a feeder delivers events with `acceptAndWait(..)`
  without having made the call, that `acceptAndWait(..)` runs the replay and waits until the call is made. With
  `acceptOrDefer(..)` the replay waits on a virtual thread of its own.
* A `goLive()` on a `CatchupProjectionFeed` whose catch-up waits for the fence waits too, as it waits for a replay.
* `PushCatchupStatus` reports a `@Projection` on a `DomainEventFeed` as `Live` only while that feed is live and the
  starter hasn't withdrawn the registration, whoever took the feed live. It reports `Failed` once the feed refuses every
  event for good, and `NotStarted` once the starter's catch-up has returned and the feed isn't live. 0.34.0 recorded
  `Live` once the starter's catch-up returned, a stopped one included, and kept reporting it after an application
  `catchUp(id)`, a permanent failure or the context's close took the feed off live.
* A `stopCatchUp()` ends a `DomainEventFeed.goLive(id)` that waits behind another catch-up or delivers the held events,
  also on a projection the application registered itself, and the call then doesn't take the feed live. 0.34.0 took
  the feed live through the stop on such a projection.
* `DomainEventFeed.goLive` and a subscription on a `PushSubscriptionModel` with no catch-up in front read no history,
  so a source built after them still misses what was published before its bind. Their javadoc says so.
* The reactor catch-up has the same build order and no fence. That, and a restart that adds a binding behind a written
  marker, are left for later issues.
