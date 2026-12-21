# 133. A broker is a transport for the push feed, and never a subscription model

Date: 2026-08-18

## Status

Accepted. Decides [#412](https://github.com/johanhaleby/occurrent/issues/412), the design layer for the broker work
tracked by [#388](https://github.com/johanhaleby/occurrent/issues/388). This ADR decides a design and writes no code.
The modules it names are built by #413 through #417. What a catch-up marker means on the reactor stack, and what a
subscribe after a cancel replays on either stack, is amended by
[ADR 179](0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md). Decision 1 is amended by
[ADR 189](0189-a-blocking-catch-up-replays-only-once-its-live-feed-is-in-place.md), under which a blocking catch-up
doesn't replay until its source calls `liveFeedReady()`.

**Scope.** Blocking only. The reactor variants are [#418](https://github.com/johanhaleby/occurrent/issues/418) and are
not decided here, beyond the requirement that nothing below prevents them. Spring Boot auto-configuration is
[#846](https://github.com/johanhaleby/occurrent/issues/846) and is not in scope either, for the reason given in
decision 9. The `@RabbitSaga` and `@KafkaSaga` sketches on
[#415](https://github.com/johanhaleby/occurrent/issues/415) and
[#417](https://github.com/johanhaleby/occurrent/issues/417) are ideas recorded for a future Spring Boot layer, not
part of this design.

Amended by [ADR 153](0153-a-rabbitmq-source-registers-a-new-consumer-when-a-recovery-leaves-it-without-one.md). A
RabbitMQ source built with the Java client's own `AutorecoveringConnection` registers a new consumer when a recovery
leaves it without one. The builder rejects a wrapper if the connection or its channel implements `Recoverable`.

The client evaluates the application's recovery condition. The source stops if its channel stays closed after the client
handles the shutdown. Its status includes waiting for an NIO connection shutdown notification. Application-provided client
executors must accept tasks while the connection is in use.

Corrected by [ADR 159](0159-six-passages-in-released-adrs-do-not-describe-the-code.md). The default
`destinationsFor(SubscriptionFilter)` answers every `SubscriptionFilter` other than an `AgnosticSubscriptionFilter` or
a `StreamSubscriptionFilter` with an empty result, a `MongoFilterSpecification` included, not only the two named
below.

Amended by [ADR 169](0169-a-rabbitmq-sink-can-log-an-unroutable-event-and-continue.md). A RabbitMQ sink built with
`RabbitMqUnroutablePolicy.LOG_AND_CONTINUE` logs a returned message and returns normally, instead of treating the return
as a failed publish as decision 7 says. `FAIL` is still the default, and a parked delivery still fails on a
return.

Amended by [ADR 170](0170-a-rabbitmq-source-and-sink-take-a-mapper-for-the-wire-format.md). Decision 4 holds for the
default mappers only. A sink built with a custom `RabbitMqOutboundMapper`, or a source built with a custom
`RabbitMqInboundMapper`, uses the wire format of that mapper, which decides whether the extensions are headers at all.

## Context

A production deployment often forwards Occurrent cloud events to RabbitMQ or Kafka and consumes them there instead of
reading a MongoDB change stream. [ADR 62](0062-pluggable-projection-event-source.md) made that possible without
Occurrent depending on any broker. `PushSubscriptionModel` is a register-only `Subscribable` driven by an external
`accept(CloudEvent)` call, `Pushable` is the capability a listener depends on, and `DomainEventFeed` is the same idea
one level up, for an application whose own message converter already produced a domain event.

Everything on either side of `accept(...)` was left to the application. It writes the publisher, decides the exchange
or the topic, decides what goes in the message body and what goes in the message headers, writes the listener, and
works out how to put the Occurrent extensions back on the event it rebuilds.

Two applications doing that work arrive at two different message shapes. That on its own would only be a duplication
problem. The real problem is that one application's publisher and its own consumer, written months apart by different
people, can disagree about the same mapping, and nothing in the type system or the tests says so. The event just stops
matching the filter it was supposed to match.

### Why the consume side is not a new subscription model

The design that suggests itself first is a `RabbitMqSubscriptionModel` and a `KafkaSubscriptionModel` sitting next to
the MongoDB ones. Neither can honestly implement `Subscribable.subscribe(id, filter, startAt, action)`.

`StartAt` names a place in the event store's history. A broker holds the live tail plus whatever its retention keeps,
which is neither the store's history nor addressable by an Occurrent position. A broker-backed model handed
`StartAt.subscriptionModelDefault()` could only begin from wherever the queue or the consumer group happens to be, and
then report success. A caller asking for a replay would get a live-only subscription and no error.

ADR 62 already answered this the other way round, and the answer still holds. Replay is the event store's job, so
`CatchupThenPushSubscriptionModel` replays through `PositionOrderedReader` and then hands over to the live feed, while
live-resume is the broker's job, because the broker already redelivers what was not acknowledged. A broker-specific
subscription model would have to reimplement the first half worse and duplicate the second.

### What is actually missing

Two things, and both are about agreement rather than about delivery.

The publisher and the consumer have to agree on where an event goes. Today they agree by two people writing the same
string twice, once in an exchange-and-routing-key expression and once in a queue binding.

The publisher and the consumer also have to agree on what a message looks like once it arrives. The Occurrent
extensions are the part that matters. `streamid`, `streamversion` and `position` come from
`OccurrentCloudEventExtension`, and `dcbtags` comes from `EventStoreCloudEventExtensions`. `EventMetadata` reads them
off the CloudEvent, and every DSL that keys on stream or position reads them through it.

A message that arrives without them produces an empty `EventMetadata`. A projection keyed by metadata now fails loudly
on that, because ADR 62's 2026-07-26 amendment added the delivery-time guard and `ProjectionKeys.failIfKeyNeededMetadata`
throws rather than resolving the key to `null` and skipping the event. So the worst case is no longer silent, and this
ADR does not need to argue as if it were.

What stays quiet is a consumer that is not keyed by metadata and reads `EventMetadata.getPosition()` or `get(key)`
for its own purposes. Those still answer `null` on empty metadata, and nothing guards a caller that treats the answer
as real. That is the case the header rule in decision 4 protects.

## Decision

### 1. Each transport module contributes a source into the push feed that already ships

A transport module consumes a broker message, rebuilds the event, and hands it to `Pushable.accept(CloudEvent)` at the
CloudEvent level or to `DomainEventFeed.accept(EventMetadata, E)` at the domain level.

No new `SubscriptionModel` is added, for the reason above. `PushSubscriptionModel`, `Pushable`, `DomainEventFeed` and
`CatchupThenPushSubscriptionModel` keep the shapes they have. The one exception is `PushObserver` and the outcome
`routeReportingMatch` reports to it, which this decision changes for the reason given below.

Two existing rules constrain what a source may do, and both are there to stop events being lost.

[ADR 104](0104-an-undeliverable-push-event-is-refused-not-acknowledged.md) decided that an `accept(...)` which returns
normally without delivering is an acknowledgement of an event nothing consumed. So a source never acknowledges when
`accept(...)` throws.

A normal return is not on its own proof of delivery, and the CloudEvent source needs one more check because of it.
ADR 104 made `DomainEventFeed` refuse when nothing is registered, so the domain source can read a normal return as
delivery. It deliberately did not make `PushSubscriptionModel` refuse, because that model is also fed from the write
path by `new InMemoryEventStore(pushModel::accept)`. That store has already kept the event when its listener runs, so
refusing would only make the write call throw, without protecting anything. The amendment at the end of this ADR limits
that write path to the in-memory event store. A stopped model also drops live events and returns normally, which ADR 85
decided and ADR 104 kept.

So a CloudEvent source that only looked at whether `accept(...)` threw would acknowledge and lose events in three
states, before anything is registered, while the model is stopped, and while its subscription is paused. `route`
returns normally in all three.

**The acknowledgement decision comes from the routing outcome, not from a check taken before or after the push.**
`PushSubscriptionModel` decides it in `routeReportingMatch`, which evaluates the sole registration's eligibility
once. The source gets that outcome as the return value of `acceptOrDefer(...)`, and a `PushObserver` the
application configured is told the same one. (The 2026-08-21 amendment below adds `acceptOrDefer(...)` and moves
the report to after the matched action runs, replacing the mechanism this paragraph originally described. The
decision itself, one evaluation shared between the match and the report, is unchanged.)

A check taken separately would be two steps, so a `stop()`, a `pauseSubscription` or a `cancelSubscription` landing
between them would acknowledge into a model that then drops the event.

**`PushObserver` has to report why, not just whether, and that is a prerequisite this ADR creates.** Today it is told
a boolean, and `routeReportingMatch` reports `false` for four different situations, the filter not matching, the model
not running, the subscription being paused, and nothing being registered. Only the first of those may be acknowledged.
The other three mean the event was not delivered, so acknowledging discards it.

A lifecycle check afterwards cannot separate them. A pause reports `false`, a concurrent resume then makes
`isRunning(subscriptionId)` true, and the source acknowledges a message nothing consumed. That is the same two-step
race one paragraph up, just moved after the push, so it has to be answered in the routing evaluation itself.

So the push module gains an outcome reported from that one evaluation, `DELIVERED`, `FILTERED` and `NOT_DELIVERABLE`
at the time this decision was written (`DEFERRED` was added by the 2026-08-21 amendment below, and `UNAVAILABLE`
and `REFUSED` by the 2026-08-22 one, which also narrows what `NOT_DELIVERABLE` means), and
the source acknowledges on `DELIVERED`, and on `FILTERED`, where redelivering would loop forever because the event
is simply not this consumer's. It does not acknowledge on `NOT_DELIVERABLE`, on `DEFERRED`, or when the matched
action throws. (Originally worded around `accept(...)` returning normally. The amendment below changes which method
a source calls and when the report happens, not this acknowledgement rule.)

This refines a shape that has not shipped rather than breaking a released one, since `PushObserver` is still in the
unreleased section of `changelog.md`, so its existing entry absorbs the outcome contract instead of a migration note
being needed. [#848](https://github.com/johanhaleby/occurrent/issues/848) owns the change and has to be done before
the sources in #415 and #417, which are what need the contract.

#848 owns a second prerequisite too, the live match decision 5 needs on `DomainEventFeed`. Those two are the only
changes this design needs outside the three broker modules, and both are prerequisites rather than improvements, so
neither belongs at the end of an implementation plan.

**The source therefore holds the `PushSubscriptionModel` rather than a bare `Pushable`.** `acceptOrDefer(...)`
is a method on the model, and the readiness accessors are not reachable through `Pushable` either. The source
uses `isRunning(subscriptionId)` to decide when to start and stop consuming, which is a coarse lifecycle question
where a small delay is harmless, and never to decide a single message. `hasSubscriptions()` would be the wrong
question even there, because it stays true for a paused subscription while `route` skips exactly that registration.
The source knows which id to ask about because ADR 90 gives it exactly one.

What remains is that a stopped model drops live events, which ADR 85 decided and ADR 104 deliberately kept, on the
grounds that a stop is an operator act with a `start()` on the other side. A source stops consuming when its
subscription stops, checked on a coarse poll rather than before every message, so it mostly does not feed a stopped
model, not never: a `stop()` or `pauseSubscription(...)` called from inside a handler can still hand a source an
`UNAVAILABLE` for a message already in flight before the next poll notices. The 2026-08-21 amendment's
follow-up note below covers what a source does with that message. This ADR inherits ADR 85 and ADR 104's decision
rather than accepting a new loss of its own.

The source feeds the live `PushSubscriptionModel`. When a subscription needs history first, `CatchupThenPushSubscriptionModel`
composes in front of it and takes that model as a constructor argument, so it is not itself the push target and a
source does not hand events to it.

[ADR 90](0090-a-push-sink-feeds-one-consumer.md) decided that a push sink takes exactly one consumer, because one
received message has one acknowledgement decision. So one source feeds one `PushSubscriptionModel` or one
`DomainEventFeed`, and a deployment with three projections has three queues on RabbitMQ or three consumer groups on
Kafka.

### 2. Three interface families, in an api module with no transport dependency

**`EventDestination`** says where an event goes. It is an interface in the api module, and each transport module
contributes one record implementing it, because an exchange and a routing key are not a topic and a partition key and
pretending otherwise buys nothing. `RabbitMqDestination` has an exchange, a routing key and headers.
`KafkaDestination` has a topic, a nullable message key and headers.

Headers are a component of the record from the start rather than a later addition. A header added by the sink instead
would be the same for every event the sink publishes, and the whole reason to want application headers is that they
vary with the event.

**A destination means slightly different things in the two directions, and both are fixed here** because decision 5
returns the same record type to a consumer that is declaring bindings. Publishing uses every component. A binding uses
only the routing ones, the exchange and routing key on RabbitMQ and the topic on Kafka, and the resolver leaves the
per-message components empty in what `destinationsFor` returns, so a Kafka message key is `null` and the headers map
is empty there. A routing key in that direction is read as the binding pattern rather than as one message's exact key.
The queue or the consumer group is not a component at all, because it belongs to the consumer rather than to the
mapping, which is also why two projections reading the same event type get two queues without the resolver knowing.

**`DestinationResolver<D extends EventDestination>`** derives the destination, and it answers in both directions:

```java
D destinationFor(CloudEvent cloudEvent);

Optional<Set<D>> destinationsFor(Filter filter);

default Optional<Set<D>> destinationsFor(SubscriptionFilter subscriptionFilter) { ... }

D catchAllDestination();
```

An implementer writes `destinationsFor(Filter)`. `Filter` is the type that holds the condition, and the default
method is what unwraps an `AgnosticSubscriptionFilter` or a `StreamSubscriptionFilter` down to it, so the unwrapping
is written once here instead of once per resolver. A `DcbSubscriptionFilter` holds DCB criteria rather than a
`Filter`, and a custom `SubscriptionFilter` is a type this interface knows nothing about, so the default answers both
with an empty result.

`destinationsFor(Filter)` returns an `Optional` because a resolver often cannot answer it. `CloudEventTypeMapper`
translates a known class to a type and a known type back to a class, and it cannot list every event type an
application has, so there is no set of destinations that means "everything". An empty result therefore means the
resolver could not narrow this filter, and decision 5 says what a consumer does with that. The `SubscriptionFilter`
method inherits that contract, including for the two it cannot unwrap.

The shipped implementations derive the destination from the cloud event type through `CloudEventTypeMapper`. That is
the point of putting the mapping here. A publisher and a consumer agree because they read one mapping, the same one
the application already uses to convert between `com.acme.OrderPlaced` and its domain class, instead of two hand
written strings that nothing compares.

The reverse method is what lets a consumer declare only the bindings it needs, and decision 5 says what it may and may
not be used for.

**`CloudEventSink` and `DomainEventSink<E>`** publish. This is the one type an application swaps when it already has
its own publisher wrapper, which is why routing is behind the sink rather than beside it. A wrapper that publishes
already decides both where the event goes and how it gets there, so an application replacing one of these replaces
both decisions together and nothing is left half-overridden.

```java
void publish(CloudEvent cloudEvent);

void publish(Iterable<CloudEvent> cloudEvents);
```

`DomainEventSink<E>` has the same two methods over `E`, plus a `publish(EventMetadata, E)` overload that decision 4
explains.

**A fourth type drives the publish side, and without it nothing calls a sink.** `CloudEventForwarder` runs one durable
subscription out of the event store and hands each event to a `CloudEventSink`. `DomainEventForwarder<E>` uses the
same subscription, decodes each CloudEvent once with the `CloudEventConverter` and hands the domain event to a
`DomainEventSink<E>`, so an application plugging in its own publisher wrapper receives domain events and never touches
CloudEvents. The forwarder decodes rather than the sink, which is what keeps that true.

Publication is at-least-once and needs no new mechanism to be. `DurableSubscriptionModel` already advances the
checkpoint only after the action returns, so a sink that throws leaves the checkpoint where it was and the event is
published again on the next run. That is the guarantee to document rather than one to try to improve, and it is the
same contract the consume side already works under.

All of these live in `occurrent-broker-api-blocking`. Its dependencies follow from the types above rather than from a
wish to keep the list short, so it takes `occurrent-subscription-core` for `SubscriptionFilter`, the durable
subscription module for `DurableSubscriptionModel`, the CloudEvent converter api for `CloudEventConverter`, the
cloudevents extension module for `EventMetadata`, and the CloudEvents SDK. It depends on no broker client, which is
the constraint that matters and the only one this list is really asserting.

### 3. Both directions work at the CloudEvent level and at the domain level

The CloudEvent level is the base. The domain level exists so an application whose message converter already produces
domain events does not convert twice, which is the same reason ADR 62 added `DomainEventFeed` beside
`PushSubscriptionModel`.

The domain-level types live in the same artifact as their transport, in a separate package
(`org.occurrent.broker.rabbitmq.blocking.domain` beside `org.occurrent.broker.rabbitmq.blocking`). A separate artifact
would depend on the transport artifact and add two classes to it, and a user would then have to know which of two
dependencies to declare for one broker.

The two levels are not symmetric about where the conversion happens, and the asymmetry is deliberate.

On the publish side the shipped domain sinks, `RabbitMqDomainEventSink` and `KafkaDomainEventSink`, are each built
from a `CloudEventSink` and a `CloudEventConverter<E>`. They convert and delegate rather than talking to the broker
client themselves. `DomainEventSink<E>` stays an interface with no such requirement, so an application is free to
implement it directly.

**Those shipped sinks are for a caller that starts with a domain event, and pairing them with `DomainEventForwarder`
is the one combination this design tells you not to build.** A forwarder starts from a stored CloudEvent, so decoding
it to a domain event and handing it to a sink that converts straight back means one decode and one re-encode per
event, which is exactly the double conversion ADR 62 added the domain feed to avoid. It is also lossy, because
`toCloudEvent` builds a fresh event and only the extensions are recoverable from `EventMetadata`, so the id, source,
subject and time the store recorded are regenerated rather than preserved.

So forwarding stored events out of the event store uses `CloudEventForwarder` with a `CloudEventSink`, which is the
ordinary publish path and converts nothing. `DomainEventForwarder<E>` is for a `DomainEventSink<E>` the application
implements itself, one that genuinely publishes domain events through its own converter, and there the decode happens
once and nothing re-encodes it.

**`DomainEventForwarder` still cannot preserve the stored event's core attributes, and that limit is stated rather
than left to be discovered.** It hands the sink a domain event and an `EventMetadata`, and `EventMetadata` holds
extensions, so the id, source, subject and time the store recorded do not reach the sink and whatever it publishes has
new ones. The Occurrent extensions do survive, which is what the consuming side needs to build `EventMetadata`, so
this path is sound for a consumer that keys on stream, version or position.

The restriction is easier to state by what does survive, because that is the shorter list. The Occurrent extensions
survive, because the forwarder puts them on as headers rather than deriving them.

The event type usually survives but is not promised to. `DomainEventSink<E>` does not require the sink to use the
forwarder's `CloudEventTypeMapper`, and even the same mapper need not map an aliased or renamed type back to the
string the stored event was written with. So a type filter can disagree between the broker path and a catch-up too,
just less often, and a deployment relying on it should treat this path the same way as one filtering on the
attributes below. **Everything else a
`Filter` can match on does not.** `EventMetadata.from` reads only `getExtensionNames()`, so `id`, `time`, `source`,
`subject`, `dataschema` and `datacontenttype` never reach the sink and whatever it publishes has new ones. Data
survives only where the sink's encoding is the one the store holds, which is the application's to know rather than
this design's to promise.

So a consumer filtering on any of those can decide differently on the live path than the same filter does during a
catch-up replay over the stored events, and a deployment with one uses `CloudEventForwarder`, where nothing is
regenerated because nothing is converted.

On the consume side there is no such delegation. The domain source reads the message body with the application's
converter and the extension headers into an `EventMetadata`, then calls `DomainEventFeed.accept(metadata, event)`.
Routing it through the CloudEvent source instead would decode the body into a CloudEvent and then decode it again into
a domain event, which is exactly the double conversion ADR 62 added the domain feed to avoid.

### 4. The Occurrent extensions are written as message headers, at both levels and in both directions

Whatever extensions an event has are written as message headers, never only inside the body. `streamid`,
`streamversion`, `position` and `dcbtags` are the ones that matter, and the rule is stated over whatever the event
actually has rather than over those four, because no event has all four. `dcbtags` is stamped only by a DCB append and
a stream-written event never has it, and `position` is legitimately absent when stream positions are switched off.

This is an invariant rather than a convenience. `EventMetadata` is how the subscription, saga, projection, view and
DCB DSLs all read stream identity and position, so a message that leaves them in the body produces an empty
`EventMetadata` on a consumer that reads them off the headers.

At the CloudEvent level every extension attribute on the event becomes a message header. **Only one of the two
transports gets that from the CloudEvents SDK, and the ADR says which**, because assuming both do would leave the
RabbitMQ module with no mapping at all.

Kafka uses `cloudevents-kafka`, whose binary message writer produces the headers the Kafka binding specification
defines. RabbitMQ has no such writer. The SDK's AMQP module is built on Qpid Proton and targets AMQP 1.0, while this
design uses the AMQP 0-9-1 client, which is where `basicNack`, exchanges and routing keys come from, and nothing in
the SDK writes a `BasicProperties`. There is no official CloudEvents binding for 0-9-1 either.

So the RabbitMQ module defines that mapping, and it is fixed here rather than per implementer, modelled on the AMQP
1.0 binding so it is recognisable. Each CloudEvent attribute becomes an entry in `BasicProperties.headers` under its
name prefixed with `cloudEvents_`, which is the separator the AMQP binding recommends and the one that avoids the
colon form's awkwardness in a header name. `datacontenttype` becomes `BasicProperties.contentType`. The event data is
the message body unchanged. One class owns this mapping in both directions, so the source that reads it and the sink
that writes it cannot drift apart.

Decision 8 covers the binding mode itself.

At the domain level the extensions come from wherever the caller got them, and the API says so rather than pretending
otherwise. `publish(EventMetadata, E)` converts the domain event and then stamps the supplied metadata onto the
resulting CloudEvent before handing it to the `CloudEventSink`, which is a second place extensions are written and is
called out here so no implementer has to guess. Everything `EventMetadata` holds is stamped, not only the four named
above, since `EventMetadata.from` reads every extension off the event and dropping the rest would mean the metadata
does not survive the round trip. Only the converter's own `streamid`, `streamversion`, `position` and `appendid` are
stripped first, since none of them is a property a never-stored event can have. Any other extension the converter set
on its own survives unless `metadata` names the same key, in which case `metadata` wins, because the caller reading it
off a stored event is the one with the store's own answer.

`publish(E)` strips the same four extensions, `streamid`, `streamversion`, `position` and `appendid`, and publishes
every other extension the `CloudEventConverter` set. `EventMetadata`'s own javadoc states its contract as carrying
"the stream id and version and any other CloudEvent extension carried on the event", so stripping the rest would
discard exactly what the type exists to convey, an application's own tenant id or correlation id for example, which
neither overload has grounds to withhold from a caller who read it straight off the converter. An earlier draft of
this decision had `publish(E)` strip every extension and made `publish(EventMetadata, E)` match it, on the reasoning
that the two overloads should agree. That reasoning answered the wrong question, since agreeing with `publish(E)`
first required deciding what `publish(E)` itself should strip, and a wider strip was never the right answer to that.
The invariant that actually matters is narrower than "no converter extension survives": a never-stored event must not
carry a stream identity it does not have. Occurrent's own four keys cover that on their own, and stripping anything
past them means judging an application's own extension, which is not this decision's call to make. A consumer of
either overload's message sees an `EventMetadata` with no `streamid`, `streamversion`, `position` or `appendid`, but
every other extension the converter or the caller actually set, and a projection keyed by the stream identity refuses
it at delivery the same as before.

### 5. A binding derived from a filter narrows what arrives, and never decides what is handled

`destinationsFor` exists so a consumer can bind only the routing keys it wants, or subscribe to only the topics it
wants, instead of taking everything and discarding most of it.

It works for the event-type part of a filter and for nothing else, because the event type is the only part of a filter
the destination mapping knows about. A stream id, a data field, a time range and a DCB criteria are all invisible to
the broker.

Where that final decision is made differs between the two levels, and the difference is stated here because it is not
obvious and getting it wrong delivers events a filter excluded.

**At the CloudEvent level the source does not evaluate a filter of its own.** `RegisteringSubscribable.subscribe`
already builds the predicate from the filter it was given and `route` applies it before calling the handler, so a
source that filtered as well would need a second copy of the filter, configured separately from the subscription's.
Two copies that nothing compares is the problem this ADR opened by describing.

**At the domain level the source is the only thing that can decide, so it applies the filter itself.**
`DomainEventFeed.accept(metadata, event)` hands the event to the registered projection unconditionally, and the
`Filter` given to `register` reaches `CatchupProjectionFeed` as the replay filter, so it selects what the catch-up
reads out of the event store and has no effect on the live path. A domain source that trusted a coarse binding would
therefore deliver events the subscription excluded. This is not the duplicate filter refused above, because at this
level there is no other evaluation to disagree with.

**Giving the source its own filter would lose events, so the feed does the matching and the domain source does not
ship until it can.** A source filter narrower than the one the registration was made with makes the source treat an
event as not matching and acknowledge it, while the projection's replay contract says that event was one of its own.
That is a loss rather than two rules disagreeing, so `AGENTS.md` settles it and no judgement about how likely the
misconfiguration is comes into it.

It cannot be closed from inside a broker module. `RegisteringSubscribable` keeps only the derived
`Predicate<CloudEvent>` and not the `SubscriptionFilter` it was built from, `DomainEventFeed` exposes neither its
filter nor a live match, and `ProjectionAnnotationRegistrar` derives the filter and calls `register` itself for
`@Projection(source = PUSH)`, which decision 9 relies on continuing to work. Making the source own registration would
break that annotation path, so this ADR does not do it.

So [#848](https://github.com/johanhaleby/occurrent/issues/848) is a **prerequisite** for the domain source rather than
an improvement to it, on the same footing as the outcome decision 1 needs.

**What that gives the feed is the same shape `routeReportingMatch` already has one level up.** The source rebuilds a
CloudEvent from the message and hands it over, and the feed matches, decodes with its own converter, delivers, and
reports which outcome happened. The source acknowledges on that outcome exactly as the CloudEvent source
does, and the two levels become one mechanism described twice rather than two designs. (`DomainEventFeed.acceptOrDeferCloudEvent`
never actually returns `NOT_DELIVERABLE` in what shipped: only `FILTERED`, `DELIVERED` and `DEFERRED`, or a thrown
exception for an unregistered feed or a permanently failed catch-up. See changelog.md's own correction and #893.)

Handing over a CloudEvent rather than a domain event is what makes the match answerable at all, since a decoded domain
event plus an `EventMetadata` of extensions cannot answer a condition on subject, source, time or raw data. Decision 8
is what makes the rebuild cheap, because binary mode puts every attribute in the headers, so nothing is decoded to
find out whether it matches and a non-matching event is never decoded at all.

**Everything about building that matcher belongs to the feed, not to the source**, since the feed is what owns the
filter now. That covers three things the source would otherwise have had to hold. `register` takes a plain `Filter`
while `matcherFor` takes a `SubscriptionFilter`, so the wrapping happens there. A `DcbSubscriptionFilter` holds a
`DcbCriteria` rather than a `Filter`, so it cannot drive this path and is refused, which ADR 62 already does for a
catch-up replay on the same grounds. And a filter with a payload condition needs a `DataFieldReader`, because the
one-argument `matcherFor` builds with `DataFieldReader.refusing()` and throws while constructing the matcher, so the
reader is supplied to the feed alongside the filter and a payload filter without one is refused at startup, which is
what the subscribe path already does.

**Bindings default to `catchAllDestination()`, and narrowing them is something an application asks for.** At the
CloudEvent level a source has no way to read the filter its subscription was registered with. `ProjectionRunner`
derives that filter internally for `@Projection(source = PUSH)`, `PushSubscriptionModel` exposes neither it nor its
matcher, and `PushObserver` reports per-event outcomes rather than the filter behind them. So a source that claimed to
derive bindings from the subscription's filter would be describing something it cannot reach.

Taking the catch-all as the default is the right answer rather than a concession. Bindings are a topology decision and
the filter is a delivery decision, and this ADR only ever promised that the first narrows and the second decides.
Binding everything narrows nothing, which is always safe. An application that wants the narrowing hands the source a
filter for that purpose, and then `destinationsFor` derives the bindings from it.

**A binding filter supplied that way has to be at least as inclusive as the subscription's**, since a narrower one
stops events reaching a matcher that would have accepted them, and that is a loss rather than a tuning mistake.
Nothing checks it, which is the same limitation as at the domain level and has the same fix behind it.

A filter whose type part cannot be derived returns an empty `Optional`, and the consumer then binds
`catchAllDestination()` too. Guessing narrower would drop an event the filter would have matched, so the imprecise
answer has to be the inclusive one.

A CloudEvent source sees whether each event it consumed matched from the outcome `acceptOrDefer(...)` returns,
`FILTERED` for one the filter declined.

**The catch-all is a third method on the resolver rather than something the source works out**, because an empty
`Optional` says only that the filter could not be narrowed and says nothing about where to listen instead. RabbitMQ
needs the exchange to put a `#` binding on, Kafka needs a pattern narrow enough to avoid consuming unrelated topics,
and a custom resolver knows both while the source cannot ask it by downcasting. Since the resolver is already the one
place that knows this deployment's topology, it is also the only honest place to answer this. A resolver that routes
everything through one exchange returns that exchange with `#`, and one that spreads events over a topic per context
returns the pattern covering them.

A deployment whose platform team owns the topology declares its queues and bindings itself and ignores this method
entirely, which #415 already says has to stay possible.

### 6. Three modules, named after the existing convention

| Directory | Artifact | Contents |
|---|---|---|
| `broker/api/blocking` | `occurrent-broker-api-blocking` | `EventDestination`, `DestinationResolver`, `CloudEventSink`, `DomainEventSink`, `CloudEventForwarder`, `DomainEventForwarder`, the shared settings |
| `broker/rabbitmq/blocking` | `occurrent-broker-rabbitmq-blocking` | `RabbitMqDestination`, resolver, sinks, sources, both levels |
| `broker/kafka/blocking` | `occurrent-broker-kafka-blocking` | `KafkaDestination`, resolver, sinks, sources, both levels |

`occurrent-subscription-api-blocking` is the template for the naming, and `broker/api/blocking` mirrors
`subscription/api/blocking` in layout as well as in name.

### 7. Cross-transport conventions

The RabbitMQ and Kafka modules are built partly in parallel from this ADR, so the shape they share is fixed here
rather than settled twice. Where a rule below is broken by a transport, the transport says why at the declaration.

**Headers are `Map<String, String>`, never null, empty when unset.** The record copies what it is given and returns it
unmodifiable. `String` values are what both transports convert from without the caller having to know which one they
are on, since RabbitMQ AMQP headers are `Map<String, Object>` and Kafka headers are `byte[]`. Kafka encodes as UTF-8.
CloudEvent attributes are strings in both bindings anyway, so a richer value type would only be usable for application
headers and would then differ per transport.

**An application header may not use the prefix the binding reserves, and a colliding key is refused when the
destination is built.** Decision 8 writes every CloudEvent attribute into the same header namespace, so an application
header using that prefix could overwrite `streamid` and break decision 4's invariant without anything failing.
Refusing at construction makes that a startup error in the code that named the header rather than a wrong value on a
consumer much later. Kafka takes the prefix from `cloudevents-kafka`, and RabbitMQ takes it from the `cloudEvents_`
mapping decision 4 defines for it, since there is no SDK constant to take it from there.

A prefix is not the whole reservation on either transport. The Kafka binary binding also puts `datacontenttype` in an
unprefixed `content-type` header, so an application header of that name would silently change a message's media type
while passing a prefix check, and `content-type` is reserved there alongside the `ce_` prefix. RabbitMQ has the same
attribute in `BasicProperties.contentType`, which is a field rather than a header entry and so cannot be collided with
in the first place.

**The publish acknowledgement setting is named the same on both sinks, and it is a timeout rather than a switch.**
RabbitMQ calls the mechanism publisher confirms and Kafka calls it acks plus waiting on the send future, and neither
name is usable on the other transport. Both builders take `acknowledgementTimeout(Duration)`, defaulting to 5 seconds,
and the transport javadoc names the underlying mechanism.

There is deliberately no `waitForAcknowledgement(false)`. A publish that returns before the broker accepted the
message reports success for an event the broker may never have received, so turning the wait off is a documented loss
window, and `AGENTS.md` says a loss window that is narrow, documented and warn-logged is still a loss. Offering the
switch would put that choice in the API and then have to defend it. An application that genuinely wants to publish
without waiting implements `CloudEventSink`, the same way out as structured mode in decision 8.

**An expired acknowledgement timeout throws.** This is the branch the setting most needs decided, because the message
may or may not have reached the broker and returning normally would report a success nobody established. Throwing
hands the caller a decision it can act on, and the caller republishing after a timeout may produce a duplicate, which
is the same at-least-once contract every consumer here already works under. The `RetryStrategy` does not cover this
case, which is why the two are described separately below.

**A publisher confirm says the broker took the message, not that it routed it, so the RabbitMQ sink publishes with
`mandatory = true` and treats a returned message as a failure.** RabbitMQ confirms a publish to an exchange that has
no binding matching the routing key and then discards the message, so a sink that reads the confirm alone reports
success for an event nobody will ever receive. A typo in a routing key would look exactly like a working deployment.
So the sink sets `mandatory`, correlates any `basic.return` with the publish it belongs to, and treats a return as a
failed publish even though a confirm follows it. This applies to every publish the RabbitMQ side makes, the ordinary
forwarded event and the parked one alike, and for the parked one it is what stops the original being acknowledged
after a park that went nowhere.

**Waiting is only worth anything if the producer is configured to make the broker answer, so the Kafka sink requires
`acks=all` and refuses to start below it.** Under `acks=0` a send future completes once the record reaches the socket
buffer, and Kafka promises nothing about the broker having it, so the sink would wait, succeed, and let
`CloudEventForwarder` advance its checkpoint past an event no broker ever stored. That is the timeout doing the
opposite of its job. Refusing at startup is the only place this can be caught, since afterwards the failure looks
exactly like success. RabbitMQ needs no equivalent, because publisher confirms have no setting that weakens them this
way.

**A destination is a record with static factories, a sink is a builder.** A destination has three components and no
optional wiring, so it gets a canonical constructor, an `of(...)` factory for the common case, and a
`withHeaders(Map<String, String>)` copy method. Both transports use the same factory name for the same idea.

A sink takes a client connection, a resolver, an acknowledgement timeout and a `RetryStrategy`, so it gets
a builder reached through `RabbitMqCloudEventSink.builder(...)` and `KafkaCloudEventSink.builder(...)`. Every builder
method that is not transport-specific has the same name on both.

**A sink accepts a `RetryStrategy` and its default applies one.** A broker is an external store under the rule in
`AGENTS.md`, with `NativeMongoCheckpointStorage` as the template, so the default is exponential backoff from 100 ms up
to 2 seconds and the builder takes `retryStrategy(RetryStrategy)`. The retry guards a publish against a transient
failure. It does not replace the acknowledgement wait, because a publish that was never acknowledged is not known to
have failed.

**A domain sink is built from a CloudEvent sink and a converter, through the same factory name on both transports.**
`RabbitMqDomainEventSink.using(cloudEventSink, cloudEventConverter)` and its Kafka twin.

**What a source does after a failed `accept(...)` is fixed in one respect and configurable in another.** The fixed
part is that it never plainly acknowledges the message, because that is the loss ADR 104 named. Everything else is the
application's to configure, and #415 already requires it, since always requeueing keeps a message that fails every
time in a redelivery loop forever and takes the operator's own policy away from them.

So each source takes a `DeliveryFailurePolicy`, a shared enum in `occurrent-broker-api-blocking` rather than two
transport enums that happen to line up, with two constants. `REDELIVER` puts the message back for another attempt.
`PARK` routes it to a holding destination nobody consumes from, so an operator can look at what failed. Both sources
take it through a builder method named `onDeliveryFailure(DeliveryFailurePolicy)`, and `REDELIVER` is the default
because it is the choice that cannot lose a message on a transient failure.

`PARK` also needs somewhere to park, so choosing it requires a parking destination of that transport's own
`EventDestination` type, a `RabbitMqDestination` or a `KafkaDestination`, given through
`parkingDestination(D)` on the same builder. A source configured with `PARK` and no parking destination refuses to
start. Without that the two modules would each invent a default, and a default holding destination is precisely the
thing an operator has to know the name of.

`REDELIVER` is where the two transports genuinely differ in mechanism, and it is written down here so the Kafka one
does not invent a third behaviour. RabbitMQ has a per-message negative acknowledgement, so it calls `basicNack` with
requeue and the broker redelivers. Kafka has none, so it declines to commit the offset and seeks back to it.

**Seeking only works if nothing else commits, so the Kafka source requires `enable.auto.commit=false` and refuses to
start otherwise.** Auto-commit is Kafka's default, and it advances the offset on a timer regardless of what the source
decided, so a source that seeks back while auto-commit is on will still commit past the failed record. This is the
consume-side twin of the `acks=all` rule above, and it fails at startup for the same reason, that afterwards the
mistake is invisible.

**After a seek the source stops processing that partition's remaining polled records.** A poll returns a batch, so
continuing through it after a failure means committing a higher offset for the same partition and skipping the record
that failed, which is the same loss by a slower route. Other partitions in the same poll are unaffected, since their
offsets are independent.

**The source commits an explicit offset per partition and never the no-argument form.** `poll()` advances the
consumer's own position across the whole returned batch, so `commitSync()` with no arguments after the first
successful `accept(...)` commits every record the poll returned, including ones nothing has processed yet. The source
therefore commits `record.offset() + 1` for that record's partition, and only once that record has succeeded. Turning
auto-commit off does not cover this on its own, which is why both are written down.

**`PARK` is a publish the source does itself, waits for, and only then acknowledges the original.** It is the same
sequence on both transports, which is worth stating because the shortcut differs on each and both shortcuts lose
messages.

Handing the message to RabbitMQ's own dead-lettering is the shortcut there, and it is not enough. Dead-lettering is
the broker feature where a rejected message goes to a dead-letter exchange named on the queue, which then routes it
onward. `basicNack(requeue = false)` throws the message away outright when no such exchange is configured, and even
with one the broker republishes the message without publisher confirms, so an unavailable or unbound target can still
drop it. So the source publishes to the parking exchange itself, with confirms, and acknowledges the original
only once that confirm arrives. Kafka's shortcut is committing the offset before the parking record is acknowledged,
which loses the original the same way, so it waits for that acknowledgement first too.

In both cases a failed parking publish leaves the original unacknowledged, which means it is redelivered rather than
lost. That is the rule the whole ADR runs on, that nothing is acknowledged until the event is somewhere it can be read
from again. What neither source may do is acknowledge or commit after logging the failure.

**The Kafka resolver uses the stream id as the message key by default, and a null key when there is no stream id.**
Kafka only orders within a partition, and a projection reading one stream needs that stream's events in order, so
keying by stream id puts them on one partition. An event published through `publish(E)` has no stream identity at all,
which decision 4 explains, so the default resolver reads the extension rather than demanding it and leaves the key
null when it is absent. `KafkaDestination` declares the key nullable for exactly this, and the alternative would be
the metadata-free overload throwing on a resolver the caller never chose.
An application that wants a different partitioning replaces the resolver, which is one of the two things a resolver is
for.

### 8. Binary content mode, and structured mode is not offered

The sinks write messages in the CloudEvents binary content mode. The event data is the message body and every
CloudEvent attribute, the four Occurrent extensions included, is a message header.

Binary mode is what makes decision 4's invariant the natural outcome instead of extra work. Structured mode puts the
whole CloudEvent in the body as JSON, so honouring the header invariant on top of it would mean writing the same four
values twice, in the body and in the headers, and accepting that a consumer reading one of the two copies may read a
different answer than a consumer reading the other. Binary mode also lets a broker route on the event type without
opening the body, which is what decision 5's bindings depend on.

`AGENTS.md` is what settles this, rather than a preference for the smaller API. It allows the easier solution when it
yields roughly the same result and refuses it when the difference is isolation or correctness, and two copies of the
same four values that can disagree is a correctness difference.

Structured mode is therefore not offered, rather than offered and discouraged. An application that needs it for a
consumer outside Occurrent implements `CloudEventSink`, which is what that interface is for. Refusing it now also
takes nothing back later, because adding a structured writer changes neither `EventDestination`, nor
`DestinationResolver`, nor either sink interface.

### 9. Spring Boot auto-configuration is #846, and it comes after both sources

No `occurrent-spring-boot-starter-broker-*` module is built as part of this work.
[#846](https://github.com/johanhaleby/occurrent/issues/846) builds it, in the same 0.34.0 milestone but after both
transport modules and both sources exist.

Auto-configuration fixes property names and bean names, and doing that before anyone has wired these three interface
families by hand fixes them against a guess. The manual wiring is also small already, since `@Projection(source =
PUSH)` resolves a push feed bean without any broker knowledge, so what an application declares by hand is a sink bean
and a source bean per consumer.

The `@RabbitSaga` and `@KafkaSaga` ideas on #415 and #417 are not part of #846 either. They are the shape a later
Spring Boot layer may take, and putting them into the first auto-configuration would decide that layer before either
transport module has been used by anyone.

### 10. The RabbitMQ publishing module ships as a module, not as a documented example

#414 asks whether the RabbitMQ publishing side earns a published artifact or whether it is a documented example, and
defers the answer to what the code looks like once written. The position taken here is that it ships as a module, and
the position is provisional by the issue's own terms.

Two things decide it. The publisher confirms handling and the CloudEvents binding are the parts an application gets
subtly wrong, and both are code rather than a snippet. And an example in the documentation has no test and no
released version behind it, so it drifts from the library with nothing failing when it does.

The closing review of this epic checks how much of the module is left once the destination record and the resolver are
taken out. If the answer is a thin wrapper over the transport client, the ruling is worth taking again on that
evidence, which is what #414 asked for.

## Consequences

An application stops writing the publish and consume ends of a broker integration and declares them instead. What it
declares is a resolver, a sink bean per publisher and a source bean per consumer, plus one queue or consumer group per
projection or saga because ADR 90 requires it.

An application that already has its own publisher wrapper replaces `CloudEventSink` or `DomainEventSink` and keeps
everything else, including the routing, since routing is behind the sink.

Occurrent stays free of a broker dependency where it matters. `occurrent-broker-api-blocking` has no broker client on
its classpath, and the two transport modules are additive artifacts that nothing else depends on.

Delivery guarantees are unchanged from ADR 62. Steady-state delivery is at-least-once, so a projection that receives
the same event twice has to reach the same state as one that received it once. Ordering follows the transport, which
is why decision 7 keys Kafka messages by stream id rather than leaving partitioning to chance.

The reactor variants repeat less than the module names suggest. The sinks and the sources are stack-typed, because
`PushSubscriptionModel` and `DomainEventFeed` already exist once per stack and a blocking sink returns `void` where a
reactor one returns a `Mono`. `EventDestination` and `DestinationResolver` are not, since they name only `CloudEvent`
and `SubscriptionFilter`, and `SubscriptionFilter` already lives in the stack-neutral `occurrent-subscription-core`. So
putting them in a `-blocking` artifact is a cost this decision accepts for one artifact per broker today, and #418
decides whether they move to a stack-neutral module when the reactor variants arrive.

## Amendment (2026-08-18): a domain-level payload filter is refused on first live-match use, not at register(), and the refusal is permanent

Decision 5 says a payload filter without a `DataFieldReader` "is refused at startup, which is what the subscribe path
already does." [#848](https://github.com/johanhaleby/occurrent/issues/848) implementing the domain-level half of that
found "startup" cannot mean `DomainEventFeed.register(..)` without breaking released code. That overload shipped in
0.33.0 with no `DataFieldReader` dependency at all, since a payload condition on the replay filter has always been
evaluated by the event store during the replay itself. Refusing it inside `register` would newly fail an existing
caller that has never called `acceptOrDeferCloudEvent`.

The refusal happens on `acceptOrDeferCloudEvent`'s first call instead, the first moment a filter is actually asked to answer
live rather than during replay, and it is permanent for that registration from then on. The first call builds and
caches an `UnreadableLiveFilterException`, and every later call throws that same instance without rebuilding the
matcher, so a caller cannot retry its way past a configuration error that cannot change without a new registration.

## Amendment (2026-08-19): a rebuilt CloudEvent restores the type of the extensions Occurrent itself owns, not every extension

Decision 4 and decision 7 say a CloudEvent attribute is a string-valued AMQP header, and give the reason. Kafka's
binary binding writes headers as strings too, so a richer type would only work on one transport and the two would
end up disagreeing about which events a filter matches. `RabbitMqCloudEventMapper.toCloudEvent` followed that to the
letter and rebuilt every attribute and extension, without exception, as a `java.lang.String`.

That took the string-only rule further than decision 7 actually asks for, and the consequence went undocumented.
`ConditionMatcher.valuesEqual` compares two `Number`s by value, but falls back to `Objects.equals` for anything else,
and its own comment names this exact case. A rebuilt `streamversion` header comes back as the string `"3"`, so
`Filter.streamVersion(eq(3))`, whose operand is a `Long`, evaluates through `Objects.equals("3", 3L)` instead of by
value, and never matches. On the broker sources (#415), a live match that should have succeeded instead
reports `RoutingOutcome.FILTERED`, and both sources acknowledge a `FILTERED` delivery. An event a filter should have
accepted is acknowledged and discarded rather than delivered. That is silent event loss, not a cosmetic type wobble.

`toCloudEvent` now restores `streamversion` and `position` as the `Long` `OccurrentCloudEventExtension` itself
defines them as, since Occurrent owns those two extension names and knows their types. `streamid` and `appendid`
stay `String`, since that is what they already are. Any other extension, one an application defined, stays a
`String` too, since this mapper has no way to know what type it should be.

The wire format itself is unchanged. Headers are still `Map<String, String>`, exactly as decision 7 requires, and
RabbitMQ still cannot preserve a type Kafka's binary binding would flatten to a string anyway. Only the read side of
the mapping changed. `toCloudEvent` was discarding type information Occurrent already has, the two extension names
it defines as numbers, for no reason connected to the wire format at all.

## Amendment (2026-08-19): a rebuilt CloudEvent tells data present-but-empty apart from no data at all

`toBody` and `toCloudEvent` conflated two different states into the same zero-length AMQP body. `withData(new
byte[0])`, data present but explicitly empty, and no `withData(...)` call at all, `getData()` returning `null`,
both write as an empty body, and a body has no way to be absent the way `data` itself can. `toCloudEvent` always
rebuilt a zero-length body as `null`, so a round trip silently turned present-but-empty data into no data at all. A
handler or a payload filter can read the two differently, so this was a real corruption, narrow but real, not just
a type wobble like the extension one above.

`toBasicProperties` now writes a `cloudEvents_data_present_empty` header when `data` is present but empty, and
`toCloudEvent` reads it back to rebuild that case correctly instead of defaulting to `null`. The name contains an
underscore, which a real CloudEvent attribute or extension name can never contain under the spec's own naming
rules, so it can never collide with one and needs no reserved-prefix check beyond `cloudEvents_` itself, which
`RabbitMqDestination` already refuses an application header from using.

This is a wire format change, but a safe one to make here. Neither `toBasicProperties` nor `toCloudEvent` had
shipped in a release before this PR, so there is no already-deployed message this changes the meaning of. Decision
7's cross-transport symmetry rule still holds. Kafka can do the same thing, and more directly. A Kafka record value
is natively either `null` or a zero-length `byte[]`, two states the wire itself already tells apart, so
`cloudevents-kafka`'s binary writer does not need a marker header the way this mapping does to make up for AMQP's
body having no way to be absent at all.

## Amendment (2026-08-20): the default Kafka resolver is a shared topic, not one topic per type

Decision 7's keying paragraph says a projection reading one stream needs that stream's events in order, and that
stream-id keying delivers it, but it never names which topic or topics the keyed messages land on. The module that
implemented decision 7 filled that gap with one topic per cloud event type, a choice #416's issue and the epic plan
that built this module made, not something this ADR ever decided. That combination defeats decision 7's own stated
purpose for the case an event-sourced stream mixing event types is built around. Two events of the same stream but
different types are keyed identically, yet a topic-per-type resolver sends them to different topics entirely, so
they were never on the same partition to begin with regardless of the key. `KafkaTopicPerTypeDestinationResolver`'s
own javadoc was corrected earlier on this PR to state that narrower guarantee honestly, ordering within one stream
and type pair rather than within a whole stream.

A narrower documented guarantee is not the same thing as the right default. `AGENTS.md`'s isolation rule already
makes the same point for a different mechanism, that a loss window narrow, documented and warn-logged is still a
loss, and that a change narrowing one is a step on a recorded path to closing it, never the accepted end state. An
application built against decision 7's own stated purpose, one stream in order, silently gets a weaker guarantee
for a stream that is not single-typed, discoverable only by reading a resolver's javadoc rather than by anything
failing. Making that honest was the right fix to land immediately, but it was never the fix for the topology
choice underneath it.

The two topologies are also asymmetric in how expensive it is to change your mind later. Shipping a shared topic as
the default now, with topic-per-type kept as a documented opt-in, is additive. A deployment that wants per-type
topics for retention or independent consumer scaling still gets them, by choosing that resolver explicitly.
Shipping topic-per-type as the default and correcting it later is a breaking behavioural change for any deployment
that has already created per-type topics and pointed consumers at them, since undoing it is a topology migration,
not a code change on top of the same data.

I asked for whatever is best long-term according to the principles of `AGENTS.md`, and the derivation above is that
answer. `KafkaSharedTopicDestinationResolver` is the new shipped default.
`KafkaCloudEventSink` and `KafkaDomainEventSink`'s own documentation leads with it. It publishes every event to
one topic given to its constructor, no default name invented, the same reasoning this decision already gives for
refusing a parking source with no `parkingDestination` of its own, that a default destination name is precisely
the thing an operator has to know. It keys by stream id when present and `null` otherwise, unchanged from what
decision 7 already specifies. That guarantee also assumes the topic's partition count is chosen before producing
to it and stays there. Kafka hashes a key against the topic's current partition count, so growing that count
later remaps an existing stream id onto a different partition and can silently break ordering for whatever
streams are still in flight at that moment, a concrete operational rule rather than a caveat to hedge with. Its
`destinationsFor(Filter)` returns that one topic regardless of the filter it is asked to narrow, since with a
single topic narrowing has nothing left to do and decision 5's rule that the feed remains the decider already
covers the rest. A `SubscriptionFilter` with no `Filter` in it never reaches that method, and a consumer reading the empty
result the inherited method gives back binds `catchAllDestination()`, which under this resolver is that same one
topic. `KafkaTopicPerTypeDestinationResolver` stays exactly as it is, unchanged in behaviour, the documented
alternative for a deployment that wants per-type topics and either has single-type streams or accepts the
narrower guarantee.

## Amendment (2026-08-21): readiness gate for catch-up subscriptions

Decision 1 says `CatchupThenPushSubscriptionModel` keeps the shape it has, and that `PushObserver` and the outcome
`routeReportingMatch` reports to it are the one exception. That was accurate for the single acknowledgement decision
a CloudEvent-level source had, whether the routing evaluation reported `DELIVERED`. It stopped being accurate once a
source feeds a `PushSubscriptionModel` that a `CatchupThenPushSubscriptionModel` wraps.

The wrapper registers on the live model before its own replay finishes, so a message the source pulls off the broker
during that window reaches `routeReportingMatch`, gets reported `DELIVERED`, and is only buffered by the wrapper's
`BlockingHandover`, not yet applied to the projection. `RoutingOutcome` alone cannot tell the two apart, because the
source holds only the live `PushSubscriptionModel`, never the wrapper, unchanged from decision 1. A crash before the
buffer drains loses that event for good, and it is not recoverable from the local event store, since a consume
source exists precisely to receive an event another service published, one this store never had a copy of to replay
back. The safety constraint this amendment adds is that a source must never acknowledge or commit a message for a
subscription still in catch-up replay, because the broker's own copy is the only copy of that message anywhere.

`CatchupThenPushSubscriptionModel` gains `isReadyForLiveDelivery(String)`, delegating to the specific subscription's
`BlockingHandover`, the component that actually owns the buffer, true only once that subscription's catch-up has
reached live. `RabbitMqCloudEventSource` and `KafkaCloudEventSource` each gain an optional
`readinessSource(Predicate<String>)` on their builders, `true` for every id by default so a source fed a bare
`PushSubscriptionModel` with no catch-up wrapper is unaffected, and AND it into the same coarse consume/fetch poll
decision 1 already describes for the running and paused check. `@Projection(source = PUSH)` and
`@Saga(source = PUSH)` publish the `CatchupThenPushSubscriptionModel` each builds internally as a Spring bean named
`"catchupThenPushSubscriptionModel-" + id`, since that object was otherwise reachable only from inside the registrar
that built it, and application wiring needs a handle on it to pass to `readinessSource`.

Decision 1's "keep the shapes they have" now reads with a second narrow exception beside `PushObserver`.
`CatchupThenPushSubscriptionModel` gains `isReadyForLiveDelivery(String)` and, on the Spring stack, becomes
independently reachable as a named bean rather than staying private to the registrar that builds it. Both are
additive. Nothing about `subscribe`, the catch-up-then-live handover, or the rest of the class's existing contract
changed, and a caller that never touches `readinessSource` sees identical behavior to before this amendment.

This closes the gap for the blocking stack's CloudEvent-level sources only. The reactor stack has no equivalent yet.
`ReactiveHandover` has no `isReadyForLiveDelivery()`, the reactor `DomainEventFeed` never received the domain-level
version of this fix either, and no reactor broker source exists yet to need one. A design that has the source hold
the `CatchupThenPushSubscriptionModel` itself, giving it a `Pushable` shape so readiness reaches the per-message
`RoutingOutcome` the way `DomainEventFeed.acceptOrDeferCloudEvent` already does, was considered and rejected for this
change, since it would falsify decision 1's "not itself a push target" rationale outright rather than adding a
narrow exception beside it. That alternative is tracked as
[#885](https://github.com/johanhaleby/occurrent/issues/885), pending its own decision on whether to amend decision 1
further.

## Amendment (2026-08-21): one evaluation replaces the readiness gate for catch-up subscriptions

The readiness-gate amendment above turned out to be unsound. It closed the acknowledgement gap by narrowing a race
rather than removing it. A `cancelSubscription` immediately followed by a `subscribe` under the same id attaches a
fresh registration to a still-replaying `CatchupThenPushSubscriptionModel` before the coarse readiness poll or
`isRunning` check next runs, and a message the source pulls off the broker in that window still gets reported
`DELIVERED` and buffered rather than applied, the exact loss this amendment set out to prevent. A fresh-context
adversarial verify falsified it with a deterministic test reproducing that interleaving.

This amendment replaces the mechanism, not the constraint. Decision 1's conclusion stands: one evaluation, shared
between the match and the report, is still what a caller relies on to acknowledge safely, and
`CatchupThenPushSubscriptionModel` is still not itself a push target, with every constructor and `subscribe`
unchanged. `PushObserver`/`RoutingOutcome` remain one exception decision 1 already names, and the readiness
accessor and bean publication the amendment above added remain the other, both still additive rather than
touching the class's existing contract. Decision 1's own prose above, describing a three-valued outcome reported
before the matched action ran, describes the mechanism this amendment replaces. The outcome is six-valued as of the
2026-08-22 amendment below. Read it as history, not as what
ships. What changes is how `routeReportingMatch` decides what to report.

`RegisteringSubscribable.routeReportingMatch` used to report `RoutingOutcome.DELIVERED` before the matched
registration's action ran at all, then dispatch. For a direct handler that was harmless. The handler either ran
or its exception propagated, and the outcome already reported did not depend on which. For a registration backed
by a catch-up-then-live buffer it was not harmless, because "the action ran" and "the action's target actually has
the event" are different facts, and only the second one is what an acknowledging caller needs.

`routeReportingMatch` now reports after the action runs, from what the action itself returns, from the one
evaluation that already decides the match. The registered action, a new `RegisteringSubscribable.RoutingAction`, takes a
`bufferIfNotLive` flag and returns whether the event genuinely landed. `RoutingOutcome` gains a fourth value,
`DEFERRED`. It marks an event that reached a registration whose target cannot accept it yet, for a reason expected
to resolve on its own, and it is safe to redeliver arbitrarily many times.

`BlockingHandover` gains `acceptIfLive(T)` beside the existing `accept(T)`/`acceptReportingDelivery(T)`. Where those
buffer a payload offered while not live, `acceptIfLive` refuses it outright, reporting `false` without ever
touching the buffer. `PushSubscriptionModel.accept(..)` is unchanged and keeps buffering. An in-memory store listener
calls it through `accept(Iterable<CloudEvent>)` after the store has kept the event, so refusing would only make the
write call throw, without protecting anything. A new `PushSubscriptionModel.acceptOrDefer(CloudEvent)`
is for a caller that can redeliver, a broker source, and routes to `acceptIfLive` instead. It refuses rather than
buffers, returns `DEFERRED`, and lets the caller ask again. It returns every outcome routing decides, a refusal made
before dispatch included, and throws only for a filter or handler failure, so a source decides on the returned value
alone. `CatchupThenPushSubscriptionModel`'s own public surface,
every constructor and `subscribe`, does not change at all. Only which method its internal registration calls on the
underlying handover does, chosen by which public entry point the caller used.

`RabbitMqCloudEventSource` and `KafkaCloudEventSource`, and their domain-event equivalents, route
`RoutingOutcome.DEFERRED` around `DeliveryFailurePolicy` entirely rather than through it. RabbitMQ holds the message
unacknowledged and negatively acknowledges it with requeue on its next poll, Kafka seeks back reusing the same per-partition throttle the earlier readiness gate
already relied on, and neither ever parks. Nothing here is broken or wrong, so parking it would be the exact
avoidable dead-lettering `DEFERRED` exists to rule out.

`isReadyForLiveDelivery(String)` and `readinessSource(Predicate<String>)` stay, but nothing about correctness
depends on them any more. `DEFERRED` is what keeps a source correct with no `readinessSource` configured at all,
refusing and redelivering safely until catch-up finishes, and `readinessSource` only cuts down on how often that
refuse-and-redeliver round trip happens. The RabbitMQ and Kafka Spring Boot starters now wire it
automatically, deferring to whichever `CatchupThenPushSubscriptionModel` bean, if any, owns a source's subscription
id, so a zero-config Spring application gets the quiet path during a replay without naming `readinessSource` itself.

At the time this amendment was first written, it closed the gap for the blocking stack only, CloudEvent-level and
domain-level alike. The reactor stack carried the identical shape of defect in its own
`RegisteringSubscribable.routeReportingMatch` and `DomainEventFeed.acceptOrDeferCloudEvent`, worse in one respect: the
reactor `DomainEventFeed` had never received even the readiness-gate half-fix this amendment replaces, so it
reported `DELIVERED` for a buffered-not-applied event unconditionally. No reactor broker source existed yet to need
the `DeliveryFailurePolicy` bypass half of this fix, but the correctness half did not depend on one existing, and
was tracked as a follow-up in this same epic. See below: that follow-up has since landed.

Closes [#885](https://github.com/johanhaleby/occurrent/issues/885) as rejected. The wrapper-as-push-target design
that issue proposed, and this amendment's own predecessor line of investigation considered again under a different
name, is rejected a second time, for a different reason than decision 1's original one. `CatchupThenPushSubscriptionModel`'s
public constructors shipped in 0.33.0, so giving it a `Pushable` shape would require changing released API, not
merely revisiting a design choice. The fix that actually closes the gap needed no new push target at all.

The reactor follow-up promised above has landed. `RegisteringSubscribable.routeReportingMatch` on the reactor stack
now reports from a new `Mono<Boolean>`-returning `RoutingAction`, run before the report rather than after, and
`subscribe(...)` keeps its released `Function<CloudEvent, Mono<Void>>` signature by wrapping every event it delivers
as `DELIVERED`. `ReactiveHandover` gains `acceptIfLive(T)` beside `accept(T)`/`acceptReportingDelivery(T)`, refusing
a payload outright rather than buffering it while not live, behind a dedicated
`ReactiveHandover.PreDispatchRefusalException` mirroring the blocking one. `DomainEventFeed.acceptOrDeferCloudEvent` and
`CatchupProjectionFeed.acceptOrDefer` report `DEFERRED` instead of `NOT_DELIVERABLE` for an event that arrives before
the registered projection is live, through that same `acceptIfLive`, closing the gap this amendment left open for the
reactor `DomainEventFeed`.

Both projection feeds, on both stacks, make that refusal public as `acceptOrDefer(E)` and
`acceptOrDefer(EventMetadata, E)`, which return `DELIVERED` or `DEFERRED` without waiting for a catch-up. The
`accept` they shipped with in 0.33.0 is renamed `acceptAndWait`, which waits for the catch-up instead, and `accept`
stays as a deprecated method that calls it. The push models' method has the same name. The two domain sources call
`DomainEventFeed.acceptOrDeferCloudEvent`, which matches and decodes the event first and then answers as
`acceptOrDefer` does, or `FILTERED` for an event the registered filter does not match.

`DELIVERED` from either feed means the event's fold, the projection function that applies it, has completed before the
answer, in this call or in an earlier delivery of the same event. On the reactor stack it also means every event fed
from that fold has been folded, which
[ADR 137](0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md) defines. When a replay holds one
of those back, the call reports `DEFERRED` instead of waiting, and the event is recorded as folded once they are. When
one of them fails or is refused, the call errors, or on the reactor `CatchupThenPushSubscriptionModel` reports the
refusal as `NOT_DELIVERABLE` or `REFUSED`, even though the event's own handler ran.

On the reactor stack a call from inside the projection's own fold could only answer once the event is queued, because
the feed folds one event at a time. `ReactiveHandover.acceptIfLive` therefore refuses any call from its own code with
`ReactiveHandover.PreDispatchRefusalException`, live or not, and the reactor `CatchupThenPushSubscriptionModel` reports
that refusal as `NOT_DELIVERABLE`. The refusal goes to that call only, and the event whose fold made the call is not
failed with it. `refusesPermanently()` stays false, so neither a source that stops on `REFUSED` nor a
domain source that stops on a feed refusing permanently stops for it. The blocking feed folds such a call on the calling
thread before it returns, so it needs no refusal.

Without waiting means the call never waits for a replay and never runs one itself. A replay can start between
the reactor live check and the hand-over, or after the event was queued and before its fold started. The reactor
handover checks for a replay under the same lock it queues under, and a replay that starts takes every event from
`acceptIfLive` that is not being folded yet back out of the queue and answers it as not live, so the call reports
`DEFERRED`. The replay then runs on a scheduler thread, and does not start on the thread that folded an event inline for
the call until that inline fold has returned. On the blocking stack a fold that asks for a catch-up during `acceptIfLive`
used to have that replay run on the calling thread before the call returned. That call no longer runs it.
`BlockingHandover.catchUp` says which thread runs it instead, and when it does not run at all.

## Amendment (2026-08-21): a permanent catch-up refusal stops a source, and a lifecycle `NOT_DELIVERABLE` is paced, not failed

A fixpoint review of the blocking sources found two gaps this ADR's design left open, both on the same four sources
(`RabbitMqCloudEventSource`, `KafkaCloudEventSource`, `RabbitMqDomainEventSource`, `KafkaDomainEventSource`).

**A permanently failed catch-up was routed through `DeliveryFailurePolicy` like an ordinary failure.**
`BlockingHandover.acceptIfLive`/`acceptReportingDelivery` throw `PreDispatchRefusalException`, unwrapped, once
`catchUpFailure` is set, and that field is never cleared. A source's generic `catch (RuntimeException | AssertionError)`
caught it indistinguishably from a handler that merely threw once, so under `DeliveryFailurePolicy.PARK` every later
message parked and acknowledged, forever, the exact loss decision 1's "never acknowledge a message nothing
consumed" rests on. Each source now catches `BlockingHandover.PreDispatchRefusalException` by type ahead of the
generic branch and treats it as permanent, the same shape `UnreadableLiveFilterException` already gets: log at
error once, stop consuming, and negatively acknowledge (RabbitMQ) or seek back leaving the offset uncommitted
(Kafka) rather than ever parking or committing into the same refusal. `BlockingHandover` is an internal type. A
source importing it for this one `catch` is judged acceptable, narrower than either matching on the exception's
message or treating every `NOT_DELIVERABLE`-shaped failure as potentially permanent.

**`NOT_DELIVERABLE` conflates a failure with a lifecycle state, and the coarse poll can hand a source one mid-batch.**
`routeReportingMatch` reports `NOT_DELIVERABLE` with no exception for a paused subscription or a model that is not
running, which the source cannot tell apart from `NOT_DELIVERABLE` with no exception for... nothing else, in fact:
every other `NOT_DELIVERABLE` case comes with a thrown exception (the matcher failing, or the refusal above), so a
normal-return `NOT_DELIVERABLE` is *always* a lifecycle state today, never a failure. The coarse poll only notices a
`pauseSubscription`/`stop()` called from inside a handler up to one `pollInterval`/`pollTimeout` later, so a message
already queued behind that call can still reach the source before the poll cancels consumption. Routed through
`DeliveryFailurePolicy` as it was, `PARK` would park and acknowledge a message nothing is actually wrong with. Each
CloudEvent-level source bypasses `DeliveryFailurePolicy` the same way `DEFERRED` already does: Kafka seeks back and
throttles the partition, reusing the mechanism it already has. *(RabbitMQ's own fix here, a re-read plus an
immediate consumer cancel, is superseded by the amendment below. This sentence is kept only as the historical record
of what shipped first.)* The domain sources need no equivalent change: `DomainEventFeed.acceptOrDeferCloudEvent` has no
pause concept and never returns `NOT_DELIVERABLE` at all (see the amendment above).

*(Done by the 2026-08-22 amendment below, which adds `UNAVAILABLE` and `REFUSED`. The paragraph is kept as the
record of why it was deferred at the time.)* **The cleaner long-term shape is a distinct `RoutingOutcome` value for a lifecycle refusal**, the same reasoning
that gave `DEFERRED` its own value rather than overloading it onto `NOT_DELIVERABLE` in the first amendment above:
one value, one meaning, and a source that does not have to re-derive a state `routeReportingMatch` already decided
and then discarded. That was not done here. It is a wider, three-module change (a new public `RoutingOutcome`
constant, threaded through `RegisteringSubscribable`, `PushObserver`, and every existing caller that switches on the
enum) for a defect fully closed by a narrower, source-local re-read using API `RegisteringSubscribable` already
exposes publicly (`subscriptionIds()`, `isRunning(String)`). The narrower fix ships the correctness fix now without
reopening a settled outcome shape. Widening the enum is tracked as a follow-up rather than bundled in.

## Amendment (2026-08-22): the RabbitMQ lifecycle re-read above is itself removed, held tags carry their own generation, and a permanent stop closes the channel

A Copilot review of the fixpoint round above found the RabbitMQ-specific fix in the previous amendment traded one
race for another, plus two smaller defects on the same sources. All four apply to `RabbitMqCloudEventSource` and
`RabbitMqDomainEventSource`. The third also touches both starters' `CatchupThenPushReadiness`.

**The lifecycle re-read raced `stopPermanently()` for the same delivery tag.** The previous amendment's RabbitMQ fix
re-read the model's running state after a `NOT_DELIVERABLE` report and, when it was the lifecycle case, cancelled
the consumer and negatively acknowledged immediately rather than waiting for the next poll. That immediate action
and a concurrent permanent stop (a `PreDispatchRefusalException` arriving on the very next delivery, say) could both
be deciding the same tag's fate at once, with no lock ordering between them. The fix widens the safe direction instead of trying to close that race.
A lifecycle `NOT_DELIVERABLE` is now paced exactly like `DEFERRED`, unconditionally, with no re-read at all. It costs the immediate-visibility guarantee the re-read bought (a paused
message can now sit unacknowledged for up to one `pollInterval` instead of being requeued at once), a cost already
paid, and accepted, everywhere `DEFERRED` itself applies. `isLifecycleNotDeliverable()` and the RabbitMQ-only
`cancelConsumingNow()` are removed as dead code.

**A held delivery tag's `channelGeneration` was checked once, at hold time, not again at release.** Both sources
already tracked a generation counter, bumped on an automatic connection recovery or a consumer shutdown, to stop a
stale tag from being acknowledged after the channel that tag belonged to is gone. The check ran when a tag was
first captured, not when it was later acted on, so a bump landing between the two left a window where a stale tag
could still be acted on. Each held-tag deque now stores a `HeldDelivery(deliveryTag, generation)` record instead of
a bare `long`, and every release revalidates the tag's own generation against the current one immediately before
acting, dropping rather than redelivering a mismatch (the dead channel it belonged to already redelivered it by
itself). `channelGeneration`'s own bump, and every immediate acknowledgement, negative acknowledgement or park this
source issues, now take the same lock, so the bump can never land inside that window either.

**A permanent stop left an already-held tag stuck until an operator called `close()`.** `stopPermanently()` cancelled
the consumer and stopped the poll for good, but left the channel open with no way for a tag already held (from
before the stop) to ever be released again, the very poll that would have released it now gone. It now releases
every held tag, generation-safely, and then closes the consume channel itself, in that order, under the lock,
rather than waiting for `close()`. Closing the channel also requeues the triggering delivery for a permanent catch-up
refusal, RabbitMQ's own guarantee for a closed channel with an unacked delivery on it, so the explicit negative
acknowledgement the previous amendment described for that case is no longer needed either. `stopPermanently()`'s own
`catch` widens from `IOException` to `IOException | RuntimeException`, since `basicCancel` on an already-closed
channel throws the latter.

**`CatchupThenPushReadiness.memoized(...)`'s cache could lock in a wrong answer taken before the framework registrar
had published anything for this source's own live feed.** The registrar publishes its shared identity-registry bean
lazily, on its first registration, so a source's own poll can run before that bean exists at all, and separately,
before this specific live feed's own entry lands in it once it does. Either "not found yet" answer used to fall
through to an id-only scan across every wrapper bean in the context and, if that scan found an unrelated wrapper
sharing the subscription id (ADR 102 permits exactly that), cached it as if it were the true identity match, forever.
The fix separates the two. The id-scan fallback runs only when the registry bean is absent from the context
outright, and once the bean exists, only a positive identity match from it is ever cached. "Not (yet) wrapped"
re-resolves fresh, from one cheap map lookup, on every later poll instead.

**Parking and redelivering a genuine failure both logged twice.** A source's own generic failure branch logged the
cause at `warn` before routing to `DeliveryFailurePolicy`, and `RabbitMqDeliveryFailureAction`/`KafkaDeliveryFailureAction`
also logged their own `park`/`redeliver` outcome, two lines for one event under `PARK`, and, once `redeliver` gained
its own log line here too, under `REDELIVER` as well. The source-side cause logs move to `debug`. The action's own
`park`/`redeliver` log is the one `warn` line an operator sees, in all four sources and both actions. A permanent
stop stays logged at `error`, unaffected, since it is a distinct, more serious event than an ordinary delivery
failure.

## Amendment (2026-08-22): a routing outcome says which of six things happened, and a stale catch-up cannot act on the id it lost

The follow-up the 2026-08-21 amendment above named as "the cleaner long-term shape", a distinct `RoutingOutcome`
value for a lifecycle refusal, is done here, along with a second value that the same review round showed was needed
for the split to be worth anything. The epic's own fixpoint round found three more defects on the shared
catch-up-then-live files, which are in the same change because they are the same code paths.

**`NOT_DELIVERABLE` meant three different things, and a source told them apart by whether an exception came with
the outcome.** That rule was true, but it was written down in two source class javadocs and in the amendment above,
describing another module's control flow, and nothing in the type said it. The enum now has six values.
`UNAVAILABLE` is the lifecycle answer, nothing registered, the model not running, or the sole subscription paused,
and it never comes with an exception. `NOT_DELIVERABLE` narrows to two things, both of which do come with one from
`accept(...)`. `acceptOrDefer(...)` returns a refusal without throwing, so there only the filter's failure does.
The filter itself failing to answer is one. A registered action refusing before it attempted any dispatch, without
promising that refusing is permanent, is the other, which is what a full live buffer during a replay gets.
`REFUSED` is the same kind of refusal with that promise attached.

**A source cannot decide on `REFUSED` alone unless the action says whether refusing is permanent.** A
catch-up-then-live engine refuses for two reasons. Its catch-up has failed, which never clears, and its live buffer
is full while a replay is still running, which clears when the replay drains. Both used to arrive as the same
exception type. `RoutingAction.Refusal` now records the action's own promise, and the two push models set it from
their engine, so a full buffer reports `NOT_DELIVERABLE` and goes through `DeliveryFailurePolicy` while a failed
catch-up reports `REFUSED` and stops the source.

That is what lets all four sources stop importing `BlockingHandover` from its `internal` package. The amendment
above judged that import acceptable for one `catch`. It is no longer needed. The two CloudEvent sources read the
outcome, and the two domain sources ask their feed, since `DomainEventFeed.acceptOrDeferCloudEvent` delivers inline and
reports no routing outcome of its own. `DomainEventFeed.refusesPermanently()` is the accessor for that, and it only
ever goes from false to true, which is what makes it safe to read after catching a refusal rather than at the
moment the refusal was thrown.

**A refusal that escaped a handler stopped a healthy source.** A handler that reaches into a second engine whose
catch-up has failed lets that engine's refusal out through the first. Both throw the same type, so the first
engine wrapped it as its own refusal and reported a handler that genuinely ran as not having run. The refusal now
records the engine that threw it, and each engine compares identity before claiming it.

**A cancelled catch-up could still act on the id it lost, on the reactor stack.** The blocking model has compared
each attempt against the id's current owner since ADR 104's own follow-ups. The reactor model compared by key, so
after a cancel and a fresh subscribe the old attempt kept working through a history nobody was listening to, wrote
the marker that makes the next catch-up skip its history, evicted the replacement's launcher, and handed the live
feed a pause meant for the replacement.

It cannot reuse the record that says a replay is running. `ReactiveHandover` releases that at the drain so
`isCatchingUp` stays true while the events buffered during the history read are delivered (ADR 132 decision 6), and
for a catch-up with nothing buffered the release happens before the catch-up reports done. A check against that
record would be true for a catch-up that buffered something and false for one that did not. The reactor model keeps a separate record
of which attempt owns each id, written only under its own monitor.

The relaunch check reads that record too. It used to read the running one, which is already gone in the window
between the drain and the launcher being dropped, so a resume landing there took a catch-up that had just succeeded
for one a stop had interrupted, and replayed its whole history again over a handover that was already live.

**Subscribing was not one step against cancelling.** Registering on the live feed, keeping the handover, keeping the
launcher and starting the replay happened one after another with nothing holding them together, so a cancel
arriving part way through left some of them behind for a subscription that no longer existed. Both models hold
their monitor across the whole of it, and cancelling takes the same monitor. Pausing and resuming take it too, so a
pause can no longer be recorded and ignored at once.

The relaunch a stopped replay owes itself runs after that monitor is released. Deciding under it and acting outside
it is what keeps the replay it starts free to take the monitor for its own completion.

**A concurrent producer was told the live buffer had overflowed.** `ReactiveHandover`'s sink comes from the safe
spec, so a second thread offering at the same time is rejected rather than corrupting the queue. That rejection was
reported as an overflow, with the advice to rebuild the read model offline. It is retried briefly instead, since
the claim clears as soon as the thread holding it finishes its own offer. A failure in the live phase also logs at
error now, because the catch-up signal has already completed by then and nothing else tells anyone.

## Amendment (2026-08-22): a catch-up marker means the id's history has been read, and every later attempt trusts it

The marker `CatchupThenPushSubscriptionModel` writes when a catch-up finishes had two meanings at once, and they
disagreed.

Across a restart it meant what its constructor documentation says, that this subscription id has read its history
and the next process can skip it. In one process it meant something narrower. A replacement attempt taking an id
whose previous attempt was still writing its marker distrusted that marker and read the whole history again. That
distrust rested on a map this model keeps in memory, so it did not survive a restart. Same durable state, two
different answers, decided by whether the process happened to stay up.

Closing that by making the distrust durable is not available. A checkpoint write can only be refused against
something already stored, and the losing case starts with nothing stored at all. An attempt reads the whole
history, loses the id to a cancel, and its write reaches an empty storage, which `notOlderThan` and `ifAbsent`
both accept by design (ADR 116). For a condition to refuse it, the replacement would have to record a
version first, and the replacement does not exist yet when that write is already in flight. Recording one at the
start of every attempt needs a way to store a version without storing a checkpoint, which no `CheckpointStorage`
offers, and `delete` clears the version along with the checkpoint rather than raising it. So the fence would be a
new durable claim operation on both `CheckpointStorage` interfaces, in every implementation, with
`cancelSubscription` making a store call it can fail. That is a lot of public surface for one window, and it buys
an answer the marker was never asked for.

**So the per-id meaning is the only meaning.** A marker is written only by an attempt that read the whole history
and still owned the id when the write began, and a marker that is there is trusted by every later attempt, in this
process and after a restart.

Two things already made the first half true and stay as they are. The replay stops at its next event once the id
moves, so an attempt that loses the id part way through never reaches the marker step. And the marker step asks
whether it still owns the id before it writes, so an attempt that lost the id between its last event and that step
writes nothing. The blocking model asks and writes under one monitor, which is why a cancel there waits for the
write rather than racing it. The reactor model asks the same question and then writes outside the monitor, because
a checkpoint store can take as long as it likes and every lifecycle call on that model takes the same monitor. A
cancel landing during that write no longer needs to stop it, since what the write claims is true whatever happens
next.

What goes is the reactor model's record of which attempt was writing a marker, and the distrust that read it.

A caller that wants an id to read its history again deletes its checkpoint, which is the recovery ADR 116 already
documents for a subscription that must start over. That is now the only way to ask for it, in process as well as
after a restart, rather than a cancel and a fresh subscribe sometimes meaning the same thing. The 2026-09-30 amendment
below reverses this paragraph, and a cancel now deletes the marker.

Two things about that write turned out to need saying, both found while implementing the amendment above.

**The write no longer holds the model monitor.** The blocking model asked its ownership question and wrote the
marker inside one `synchronized` step on the model itself, which is what made the answer and the write one step.
It also meant a checkpoint store that took seconds to answer held every other lifecycle call on that model for as
long as the write ran, and the replay runs on a virtual thread, so blocking inside `synchronized` held the platform
thread underneath it too. ADR 131 decided that same tradeoff the other way for the catch-up models, and the same
reasoning applies here. The ownership question and the write now happen under a lock for that subscription id.
`cancelSubscription` and `subscribe` take the same lock, since those are the two calls that move an id out from
under a write, so the atomicity is unchanged. `stop`, `start`, `pause` and `resume` do not, so they no longer wait
for a store, with one exception. A `cancelSubscription` for the same id waits for the write by design, and it is
holding the model monitor while it does, so a lifecycle call arriving behind such a cancel waits for that store
call after all. Removing that too means taking the per-id lock before the monitored section rather than inside it,
in both `cancelSubscription` and `subscribe`, which is recorded on
[#893](https://github.com/johanhaleby/occurrent/issues/893) rather than done here. The model monitor is always taken before that lock and never after it, which is what keeps the two
from deadlocking.

A registration is the only thing that creates a lock. `launchReplay` makes it under the same monitor that
publishes the id and before it publishes it, so a cancel for a registered id always finds one, and the write takes
only that lock and never the monitor. Creating it at the first write instead does not work, and it is worth writing down
why, because it looks like it should. A lifecycle call that finds no lock runs its work without one, and a
`ConcurrentHashMap` get can return null while a `computeIfAbsent` for that key is still in flight, so a cancel can
read no lock, run its removal unlocked, and return while the write it should have waited for is starting. That one
is a loss rather than an untidiness, through the recovery this model documents. The cancel returns, the caller
deletes the checkpoint to force a replay, and the write nobody waited for puts a marker back, so the next
subscription skips its history. Creating the lock at registration is what makes a missing lock proof that the id
was never registered, which is the reading the unlocked branch depends on, and it is what ADR 131 does. A
lifecycle call still takes a lock only if it finds one, so an id this model never registered, an arbitrary one
passed to `cancelSubscription` for instance, adds nothing to the registry.

**A stop refuses a marker write that has not started, and cannot refuse one that has.** The replay is asked
whether to keep going before every event and never after the last one, so a stop arriving after that reaches the
marker step with the replay already finished. `BlockingHandover` asks once more right before it hands over, which
covers the gap after the last event, and the ownership question the amendment above introduced asks only who owns
the id. Both marker steps now ask whether the model is stopped as well.

That is as far as a stop can reach, and `stop()` says so on both stacks rather than promising more. A write that
has already begun is not called off, because calling it off would mean either waiting for a checkpoint store
inside `stop()`, which is what taking the write off the monitor exists to avoid, or abandoning a store call whose
outcome nobody can then know. Such a marker stands, and it is entitled to, since the attempt that made it had
read the whole history and held the id when it began, which is all a marker claims.

Each stack ends up somewhere different, because the two order the write differently against the drain of the
events buffered during the replay. The blocking handover drains and then writes, so a stop arriving during the drain is
refused. The reactive one writes and then drains, so by the time a buffered event is being delivered its marker is
already written and there is nothing left to refuse. Neither is wrong under the contract above, but they are not
the same answer, and the reactive ordering is recorded on [#893](https://github.com/johanhaleby/occurrent/issues/893)
rather than changed here, since moving that write past the drain rearranges the pipeline rather than
changing this one step.

## Amendment (2026-08-22): the RabbitMQ channel-generation fence is removed, because the client already refuses to act on a stale delivery tag

The fence the first 2026-08-22 amendment above describes is gone from `RabbitMqCloudEventSource` and
`RabbitMqDomainEventSource`. That paragraph stays as the record of what was built and why it looked right at the
time. This amendment records why it had to go.

**It caused the failure it was written to prevent.** amqp-client re-issues `basic.consume` inside its own
`recoverTopology`, which runs before `notifyRecoveryListenersComplete`. The broker therefore hands the recovered
consumer the requeued message before any `RecoveryListener` has run, `handleDelivery` reads the generation from
before the bump, and the bump happens while that delivery is still being processed. Both drop sites then abandoned
the delivery unacknowledged, `handleDelivery` with a `warn` and `releaseHeldDeferredDelivery` with nothing at all.
At the default `prefetchCount` of 1 the broker sends nothing more on that consumer, so the source stopped consuming
and stayed stopped until someone closed it. That is
[#922](https://github.com/johanhaleby/occurrent/issues/922), seen four times in CI before it was understood.

**The premise it rested on was false.** The class javadoc claimed delivery tags restart at 1 on a fresh channel.
They do not, on the only kind of connection the fence was ever registered for.
`RecoveryAwareChannelN.inheritOffsetFrom` gives a recovered channel an offset equal to the dead channel's highest
seen tag, and `basicAck`, `basicNack` and `basicReject` return without transmitting anything when a tag minus that
offset is zero or below. Every channel an `AutorecoveringConnection` hands out is one of those, behind an
`AutorecoveringChannel` that delegates the three calls straight through. Acting on a tag from the dead channel was
already a no-op inside the client, decided by the one component that knows the offsets. A connection with automatic
recovery turned off gets a plain `ChannelN` that nothing ever replaces, so no delivery can arrive on it once it
dies and there is no stale tag there either.

**What the sources do now.** A held or in-flight delivery tag is acknowledged or negatively acknowledged like any
other, whatever happened to the connection underneath it, and no delivery is ever abandoned unacknowledged. The
generation counter, the `RecoveryListener` registration, the consumer shutdown callback, `isStaleGeneration`,
`logStaleGeneration` and the generation field of `HeldDelivery` are all gone, and both held-tag deques hold plain
tags again.

**One duplicate is the price, under `PARK` only.** A delivery that fails while the connection is recovering is
published to the parking destination, and the acknowledgement that normally follows the park does nothing, so
RabbitMQ requeues the message as well. The result is a parked copy plus a copy still on the original queue. That sits
inside the at-least-once delivery these sources promise everywhere else, and the alternative was keeping the whole
counter, its listener and its lock coupling alive for one branch, to remove a duplicate nothing else here offers.

The unit tests that asserted the drop,
`a_tag_from_a_generation_that_has_since_moved_on_is_dropped_rather_than_redelivered` in both
`RabbitMqCloudEventSourceReleaseHeldDeferredDeliveryTest` and its domain twin, are deleted rather than replaced.
Nothing in this repository decides whether a stale tag is safe any more, the client does, so no test with a stubbed
release call can check it. `RabbitMqCloudEventSourceConnectionRecoveryTest` and the new
`RabbitMqDomainEventSourceConnectionRecoveryTest` are what cover the behaviour now. Each has a test that delays
every recovery listener on the connection past the first delivery after the recovery, against a real broker. Both
fail against the fence and pass without it, and the domain one is there so that restoring the fence in one source
alone cannot leave the suite green.

## Amendment (2026-09-09): the binding filter and the subscription's filter stay two declarations, because nothing hands the subscription's filter back

A design review since 0.33.0 asked about the gap decision 5 already names, which is that a binding filter handed to a
source and the filter its subscription registered with are two separate declarations, and nothing compares them. A
binding narrower than the subscription's filter stops events reaching a matcher that would have accepted them, and by
`AGENTS.md` that is a loss rather than a misconfiguration to warn about.

**What the review settled is that no code changes now, and not that the gap is closed or acceptable as an end state.**
The isolation rule has no severity ladder, so a loss that only a misconfiguration reaches is still a loss, and the
gap stays recorded as open with the path below rather than signed off. What was deliberate is the choice not to build
a check that cannot be built from inside a broker module today. This amendment records the alternative, because
decision 5 states the gap and its cause without saying what the other option was or why it was not taken.

**The alternative was to derive the bindings from the subscription's own filter, or to check the supplied one against
it.** Either would close the gap by construction, since a binding derived from the subscription's filter is by
definition as inclusive as it, and a check would refuse a narrower one at startup rather than losing events at
runtime. Both need the same thing, which is a way to read back the `SubscriptionFilter` a subscription was registered
with.

**Nothing gives it back today, and the change to make it do so reaches further than the broker modules.**
`RegisteringSubscribable` builds a `Predicate<CloudEvent>` in `doSubscribe` and keeps that in its `Registration`
record, so the `SubscriptionFilter` is gone by the time anything could ask. `PushSubscriptionModel` exposes neither.
`ProjectionAnnotationRegistrar` derives the filter for `@Projection(source = PUSH)` and calls `register` itself, so
the filter never passes through the source at all. Adding an accessor for it means putting a new member on the
subscription API that every model has to answer, for one consumer, and a source is not the caller that justifies
that.

**The catch-all topology is what is safe, rather than the absence of a binding filter.** Bindings are a topology
decision and the filter is a delivery decision, and the bindings default to `catchAllDestination()`, which narrows
nothing. A deployment that keeps that default cannot reach this gap. What reaches it is any narrowing the source
cannot compare against the subscription's filter, and there are three ways to ask for one. A `bindingFilter` is the
one decision 5 describes. An explicit `bindings(...)` set is a second, and `RabbitMqTopology.destinationsToBind` and
`KafkaTopology.topicsToSubscribe` both return that set as given, without a resolver and without looking at any filter.
RabbitMQ's `declareTopology(false)` is a third, where a platform team owns the queue and its bindings and nothing here
sees them at all.

All three hold the same rule and none of them is checked, which is that whatever the queue or the topic subscription
ends up matching is at least as inclusive as the subscription's filter. That is the open half.

**The path to closing it is the one the domain level already took.** The same unchecked rule sat one level down,
where a domain source that filtered on its own would acknowledge an event the projection's replay contract says was
its own. Decision 5 held the domain source until
[#848](https://github.com/johanhaleby/occurrent/issues/848) removed the need for it to filter at all, and that is
done, so `RoutingOutcome.FILTERED` reports a non-match and both domain sources ship with `DomainEventFeed` doing the
matching. The domain half is closed and the CloudEvent half is not, so the CloudEvent half no longer waits on that
work and needs its own.

Recording the gap is the whole of what this amendment does about it. A later ADR that adds the accessor is what would
close it.

## Amendment (2026-09-15): each RabbitMQ source handles its deliveries on a thread of its own

A second design review since 0.33.0 found that giving each source its own channel and its own acknowledgements does
not stop one source from holding up another. amqp-client calls every consumer on a connection from one shared pool,
`Math.max(1, availableProcessors)` threads in 5.33.1 unless the `ConnectionFactory` was given an executor of its own.
Both sources ran the whole delivery inside that callback, including the model or the feed, the handler and the
acknowledgement. A handler waiting on a store that is down therefore kept one of those threads for as long as it
waited, and with one available processor a single such handler stopped every other source on the same `Connection`
from receiving anything. Both starters hand every source the one `Connection` bean, so that is the default
deployment. `AGENTS.md` does not allow one consumer to be blocked by another being faulty, so this is a defect
rather than a tuning question. See [#1045](https://github.com/johanhaleby/occurrent/issues/1045).

**What the sources do now.** Each source owns one worker thread, through `RabbitMqDeliveryWorker`. The client
callback hands the delivery to that thread and returns. The worker runs what the callback used to run, unchanged, so
the outcome routing, the held-tag pacing and the permanent stop behave as before. An acknowledgement or negative
acknowledgement from the worker takes `consumeLock` like every other call on the consume channel, the same lock the
poll thread already took when it released a held tag.

Anything escaping that call stops the source and closes its channel, which puts the delivery back on the queue. That
is an `Error` a handler threw, a checked exception it threw, or an acknowledgement the source could not issue, since
a handler's own `RuntimeException` and `AssertionError` go through the delivery failure policy instead. The client
used to do the same, because the delivery ran on its callback thread and its exception handler closes a channel for
anything that escapes. Without it the delivery would sit unacknowledged on a consumer the broker sends nothing
further to at the default `prefetchCount` of one, which is a source that has stopped without saying so.

The checked exception is why the worker's own catch is `Throwable` rather than the types javac allows a `Runnable` to
throw. Java will not throw one out of `handleDelivery`, and a handler written in Kotlin has no checked exception to
declare, so it throws one straight through the Java interface the source calls it behind. `SagaExecution` catches
`Throwable`, and when it does not quarantine the instance the checked exception can come back out of it, so a saga is
one way it arrives. Caught, it stops the source like an `Error`.
Uncaught, it ended the worker's task with the delivery unacknowledged on a source that still counted itself as
running, which is the state this catch exists to prevent, reached without a log line. See
[#1086](https://github.com/johanhaleby/occurrent/issues/1086). Routing it through the delivery failure policy was the
other option and is not what happened, because both Kafka sources catch `RuntimeException | AssertionError` around
their own handler call too, and widening what the policy covers in one transport and not the other means the four
sources no longer agree about which failures a configured `REDELIVER` or `PARK` applies to.

The lifecycle poll in both sources catches `Throwable` for the same reason and a different consequence. It used to
catch `IOException | RuntimeException`, and anything else cancelled the scheduled task for good, so the source never
started or cancelled a consumer again and never released a held delivery. Two things reach that. A `readinessSource`
written in Kotlin throws a checked exception through the `Predicate` the CloudEvent source calls it behind, and an
`Error` out of anything either poll calls does the same. An `OutOfMemoryError` is caught with the rest, which is what
`SagaExecution.pollTimers` already does around its own scheduled work, since a poll that keeps running and logs is
worth more here than handing a failure to a scheduled task that does nothing with it.

A poll that survives an `Error` needs the held-tag release to survive one as well, which a Copilot review of this
change is what found. `releaseHeldDeferredDelivery` takes a tag out of the deque before the release and used to put
it back only for a `RuntimeException`, so an `Error` out of `basicNack` dropped the tag. The poll then came back on
the next tick with nothing left to release that delivery, and at the default `prefetchCount` of one the broker sends
that consumer nothing further. The restore is for any `Throwable` now, so the tag goes back at the front and the next
poll retries it, which is what the `RuntimeException` case already had.

Stopping or closing a source has to end in a channel close whatever throws before it, since the close is what puts a
held delivery back on the queue and the release in front of it only does that sooner. `stopPermanently()` and
`close()` released each held delivery inside a catch for `RuntimeException`, with a comment saying the channel close
that followed requeues whatever the release could not. An `Error` out of `basicNack` skipped that close, and so did an
`Error` out of the consumer cancel before it, which `close()` caught only as an `IOException`. The held deliveries then
stayed unacknowledged on a channel nobody closed, and RabbitMQ redelivers them only once that channel or its
connection goes away. See [#1090](https://github.com/johanhaleby/occurrent/issues/1090). The channel close now runs in
a `finally` in both methods of both sources, and so does what follows it, the parking publisher's close in `close()`
and the shutdown of the poll and the worker in `stopPermanently()`. The `Error` still propagates once that is done,
unless something in that teardown throws too, such as the channel close or the parking publisher's close, since what a
`finally` throws replaces what was propagating.
Nothing is caught that was not caught before, so whether to exempt an `OutOfMemoryError`, which the poll and the saga
timer poller each had to decide, does not come up.

A failed acknowledgement is not always the source failing, though. A handler that finishes after the connection has
dropped, and before its recovery has started, acknowledges on a closed channel, and `basicAck` throws
`AlreadyClosedException`. Stopping for that closed the channel, and closing an `AutorecoveringChannel` takes it out
of the connection's recovery for good. The connection came back and every other source on it kept consuming, but the
source that stopped never consumed again. See [#1060](https://github.com/johanhaleby/occurrent/issues/1060). So the
worker does not stop the source when `RabbitMqDeliveryFailureAction.isLostToConnectionRecovery` says the client is
going to recover the connection under it. That is a `ShutdownSignalException` for the whole connection that the
client's default recovery condition recovers from, or an `IOException` from writing to the socket, which makes a
recovering connection close and recover itself. The source logs it at `warn` and keeps its channel, and RabbitMQ,
which put the delivery back on the queue when the connection dropped, delivers it again on the recovered channel once
the recovery has registered the consumer on it. That takes topology recovery, which a `ConnectionFactory` has on by
default and the client gives no way to check. With it turned off nothing registers the consumer again, after this or
any other recovery, so the source stops consuming whether or not a handler was running. A connection without
automatic recovery never comes back, so a failure on one of those still stops the source, the same as an `Error`
other than an `AssertionError`, a channel the broker closed on its own, or a connection the application closed.

The decision sits in the worker's wrapper rather than in `ack` and `redeliver`. Those two keep throwing, so a caller
never logs a park as acknowledged when it was not, and a source on a connection without recovery still stops. A
`ConnectionFactory` given its own recovery condition is judged by the client's default one, since the connection does
not expose the condition it was built with.

One thread per source keeps deliveries handled one at a time and in the order the broker sent them, which is what the
callback gave each channel before. The worker's queue holds at most `prefetchCount` deliveries from the current
channel. The broker sends no more than that many unacknowledged deliveries to one consumer, but it counts them per
consumer, and a source cancels its consumer and starts a new one whenever the subscription pauses and resumes. So a
source starts a new consumer only once the worker has finished everything the previous one sent. A recovery drops the
rest, as described below. The count behind that is of deliveries handed to the worker, so one the client has taken
but not yet handed over does not hold a consumer back, and the queue can hold a little more than `prefetchCount` for
as long as that takes.

**Shutdown.** `close()` cancels the consumer, then stops the worker without starting any delivery still queued for
it, and waits up to a new `closeTimeout(Duration)` on both builders for the one being handled. Thirty seconds is the
default, the same as the Kafka sources, and both starters set it from `occurrent.broker.rabbitmq.source.close-timeout`.
A handler still running after that is interrupted and logged at `warn`. The deadline itself is what fences the
acknowledgement, published before `close()` starts waiting and read under `consumeLock`, so a handler finishing
around it either acknowledges before it or does not acknowledge at all, rather than racing a flag `close()` would
set afterwards. Closing the channel then puts that delivery back on the queue. A park or acknowledgement already
under way at the deadline still finishes, since the handler had returned before it started.
Closing the channel under it gives at worst a parked copy plus the original back on the queue. Every step of
`close()` shares that one deadline, since the worker holds the source's lock while a park waits up to five seconds for
its confirm, and closing the channel cancels the consumer and requeues whatever a skipped step would have released.
The deadline bounds the waiting rather than the method, since closing the channel and the parking sink happens after
it. A handler that ignores its interrupt also keeps running after `close()` returns, so whatever it writes is written
whenever it finishes, which for a source built again on the same queue in the same process can be after events that
later source has already handled. A permanent stop runs on the worker itself, so it stops the worker the same way but
without waiting.

**A connection recovery drops what the dead channel left waiting.** The amendment above that removed the
channel-generation fence still holds, and the fence stays gone. The client ignores an acknowledgement for a tag from a
dead channel, so the sources act on every tag they handle. What the worker adds is a queue of deliveries not yet
handled, and RabbitMQ puts every one of them back on the queue when their channel dies. Left alone, a handler blocked
across several recoveries would find a copy of the same message waiting for it from each one. So once a recovery of
the consume channel starts, the worker starts no delivery from the dead channel.

The client calls the channel's `handleRecoveryStarted` after it has created the replacement channel and before
`recoverTopology` registers the consumer on it again. The replacement numbers its deliveries after every tag the dead
channel issued, and `RecoveryAwareChannelN.getActiveDeliveryTagOffset()` on the replacement is that last tag. The
worker drops every delivery up to it, both those already waiting and any callback from the dead channel the client
only runs later, and nothing from the replacement is ever dropped. That getter is public but sits in the client's
`impl.recovery` package, and a channel that is not one of those classes says nothing about how it numbers deliveries
after a recovery, so for such a channel the worker drops nothing at all. This is where it differs from
the fence, which bumped its counter from `handleRecovery`, after the consumer was already back, and so dropped a
delivery from the new channel in [#922](https://github.com/johanhaleby/occurrent/issues/922). The delivery being
handled when the connection drops still finishes and is delivered once more, the one duplicate the sources already
had.

**Two alternatives were not taken.** A `Connection` per source would isolate the sources too, but it changes both
builders to take a `ConnectionFactory` instead of a `Connection`, multiplies the connections every application opens
against the broker, and still lets an executor the user shares between factories bring the problem back. Documenting
that the `Connection` needs an executor with at least one thread per source was the other option. The source cannot
check that anyone followed it, so isolation would rest on a setting nobody finds out about until it fails.

`RabbitMqCloudEventSourceWorkerThreadTest` and `RabbitMqDomainEventSourceWorkerThreadTest` build two sources on a
connection whose shared executor has one thread, block the handler in one source, and assert that the other source's
event arrives before the block is released. Both fail against the old callback, where the healthy source never
receives its event. `RabbitMqCloudEventSourceConnectionRecoveryTest` blocks a handler across two forced recoveries and
asserts the message is handled twice rather than three times, and `RabbitMqDomainEventSourceRecoveryDiscardTest` calls
the domain source's recovery listener by hand to check the same thing, including a callback from the dead channel that
arrives after the recovery started. `RabbitMqCloudEventSourceWorkerThreadTest` also checks that under `PARK` a
delivery whose handler `close()` interrupted is neither parked nor acknowledged.
`RabbitMqCloudEventSourceConnectionRecoveryTest` and `RabbitMqDomainEventSourceConnectionRecoveryTest` each give a
connection a recovery interval of five seconds, let a handler finish after the connection drops and before the
recovery starts, and assert that a message published after the recovery is still handled. Both fail when a failed
acknowledgement stops the source.

Both worker-thread tests also throw a checked exception from a handler and assert that both published messages are
back on the queue, which only a closed channel does, next to the `Error` test each already had. All four wait for the
handler to fail before reading the queue, since both messages are ready on it until the source takes the first one,
and a count of two read before that is the state before anything happened. Against a catch of
`RuntimeException | Error` the checked-exception ones find one message rather than two, the first held unacknowledged
by a worker whose task ended and the second never sent to that consumer.
For the poll, `RabbitMqCloudEventSourceReadinessTest` gives a source a `readinessSource` that throws a checked
exception on its first tick and an `Error` on its second, then answers true, and asserts the message is handled, and
`RabbitMqDomainEventSourcePollFailureTest` throws an `Error` from a mocked feed's `isReadyForLiveDelivery` on the
first tick and asserts the consumer still starts. Both release-helper tests have a release that fails with an
`Error` and assert the tag is back at the front of the deque. Each fails against the catch it was written for.
`RabbitMqCloudEventSourceTeardownTest` and `RabbitMqDomainEventSourceTeardownTest` throw an `Error` against a mocked
`Channel` from each step ahead of a close, both releases on a permanent stop and on `close()`, the consumer cancel on
`close()`, and the consume channel's own close ahead of the parking publisher's, and assert that the close still
happens. One more gives `close()` a `closeTimeout` of 300 years, which the builder accepts and which overflows the
nanosecond deadline `close()` computes first, so the `finally` has to start at the top of the method. Each fails on that assertion without the `finally`. A `RuntimeException` from a release, which was always
caught, passes with and without it.

## Amendment (2026-09-26): only the in-memory event store may feed `accept(..)` from its write path

`PushSubscriptionModel` keeps no record of which events its subscription has handled. Fed through `accept(..)` from
the write path of a durable event store, such as MongoDB, it never sees an event when the
application crashes after the write has committed but before the handler has run, since nothing hands the event over
again after the restart. A catch-up model in front can lose one in other ways too. The reactor model, for example,
records its catch-up-complete marker before it applies the events it buffered during the replay, and a second instance
sharing the same marker storage can record the marker first, so the next start skips the replay. See
[#1140](https://github.com/johanhaleby/occurrent/issues/1140).

`InMemoryEventStore` is the only event store in Occurrent with a listener on its write path. That listener takes a
`List<CloudEvent>`, so `new InMemoryEventStore(pushModel::accept)` calls `accept(Iterable<CloudEvent>)`. A crash empties
that store too, so after a crash it never holds an event the subscription missed. Without a crash the push model keeps
no record of what it delivered, and on its own it holds nothing back, so an event it did not hand to the handler when
the event arrived, whatever the reason, is never handed over later. A catch-up model in front can hold back an event
that arrives during its replay and hand it over after the replay. Without a crash an event the push model did not hand
over stays in the in-memory event store, where a blocking catch-up replay that runs later can still read it. Nothing in
Occurrent runs a durable subscription over the in-memory event store.

There is no reactive in-memory event store. The reactor push model can be fed from the blocking `InMemoryEventStore`
only by a listener that subscribes to the `Mono` from `accept(..)` and waits for it, since that `Mono` does nothing
until something subscribes. `new InMemoryEventStore(reactorPushModel::accept)` compiles but delivers nothing.

The RabbitMQ and Kafka sources call `acceptOrDefer(CloudEvent)`, and no Spring Boot starter configures a push
model fed from a write path.

So Occurrent narrows what it supports instead of changing the engine. Feeding `accept(..)` from a write path is
supported only for the in-memory event store. A durable event store uses a durable subscription, which records the
position it has handled and resumes from it, or forwards its events to a broker whose listener calls
`acceptOrDefer(CloudEvent)`. The reactor marker order and the shared marker storage only lose an event in a setup
that is no longer supported, so neither changes.

This narrows a released contract. Up to 0.33.0 the javadoc of both push models named a RabbitMQ or Kafka listener, a
Spring application event and an HTTP endpoint as sources that feed `accept(..)`, and called the write path one where
the event is already durably stored, with an `InMemoryEventStore` listener only as an example on the blocking side.
The unreleased 0.34.0 javadoc then said such a feed was supported and could lose an event on a crash. The upgrade
guide for 0.34.0 tells a caller on 0.33.0 what to use instead, and names the two sources that have no supported
replacement, an HTTP endpoint whose caller does not retry and a Spring application event for an event that no event
store holds.

## Amendment (2026-09-30): a cancel deletes the catch-up marker

`cancelSubscription(..)` discards the stored checkpoint of a subscription, and the catch-up marker is one. The
2026-08-22 amendment above kept the marker on a cancel, so a subscription made with the same id afterwards went
straight to live delivery without the history, in this process and after a restart. 0.32.0 and 0.33.0 kept it too.

Both stacks now delete the marker in `cancelSubscription(..)`, so a subscription made with a cancelled id reads the
history the way the first one did, in this process and after a restart. A marker still means what the amendment above
says, that the id's history has been read, and every later attempt trusts a marker that is there, except one whose
delete this process has not seen succeed.

The delete has to run after any marker write already running for that id, or the write puts the marker back. The
blocking model deletes under the id's lock, the one the write takes, so a cancel waits for a write that has begun,
and a write that starts after the cancel finds the id gone and writes nothing. It deletes before it cancels anything
else, so after a delete that throws the subscription still runs and the cancel can be called again.

The reactor model's `cancelSubscription(..)` returns before its delete runs. That model runs the marker writes and
deletes for one id one after the other, and a marker read waits for the last of them, so a `subscribe(..)` right after
a cancel finds no marker. A delete that fails there is logged as a warning, and the model remembers the id until a
delete of its marker succeeds or a new marker is written for it. A `subscribe(..)` for a remembered id tries the delete
again and reads the history whether or not that works.

A process that ends between a reactor `cancelSubscription(..)` returning and its delete succeeding keeps the marker,
and after a restart a subscription made with that id goes straight to live delivery. So the reactor
`CancellableSubscriptions.cancelSubscription(String)` now returns a `Mono<Void>` where it returned `void`. The cancel
still takes effect when the method is called, whether or not anything subscribes to the `Mono`, so a caller that ignores
it gets the same cancel as before. The `Mono` of `CatchupThenPushSubscriptionModel` completes once the delete of the
marker has succeeded and fails when that delete fails. A caller that waits for it knows the marker is gone, which is
what the blocking `cancelSubscription(..)` returning tells its caller. A process that ends before the `Mono` completes
never told its caller the cancel was done, and calling the method again after the restart deletes the marker, also for
an id the new process has never subscribed.

The reactor model cancels before it deletes, the other way round from the blocking model. When the delete fails, the
reactor subscription stays cancelled with its marker stored, and calling the method again deletes the marker. Deleting
first would mean keeping the replay from writing a new marker while the delete runs, which the blocking model gets from
the id's lock, and the caller learns about a failed delete either way.

The `Mono` is on `CancellableSubscriptions` rather than on a second method of `CatchupThenPushSubscriptionModel`.
`ReactorDurableSubscriptionModel` deleted its stored position after `cancelSubscription(..)` returned in the same way,
so it had the same gap across a restart. A caller can also hold a model that wraps the catch-up model rather than the
catch-up model itself, and a second method would reach that caller only if every wrapping model had a copy of it too.
Every reactor model that wraps another now returns a `Mono` that completes once its own delete and the wrapped model's
cancel have both completed.

The durable model's `Mono` completes once the stored position is deleted, or, where a `subscribe(..)` of the id took
the delete over, as section 23 of the upgrade guide to 0.34.0 describes. Unlike the catch-up model's, it doesn't fail
at the first failed delete. The model tries the delete again until it succeeds, a `subscribe(..)` of the id takes it
over or the model is shut down, and the `Mono` doesn't complete until then, as described below. It fails earlier only
when the cancel in the model it wraps fails, and the delete is still tried again after that. A position save that the cancelled subscription
sent just before the cancel can reach the store after a delete sent just after it, and put the position
back. So the delete runs after every position write the cancelled subscription had already started, and a write it had
not started by then never runs, even when the wrapped model runs an event through the action after the cancel.

A caller that wants the id to start clean waits for that `Mono` before subscribing the id again. A `subscribe(..)` of
the id in the same process that comes before the delete is taken out, which happens before that `Mono` completes, takes
the delete over. Where the durable model drives the subscription itself and is stopped at the `subscribe(..)`, or a
pause of the subscription or a `stop()` comes before the `subscribe(..)` has taken the delete over, the `start(..)` or
`resumeSubscription(..)` that runs the subscription takes it over instead, if the delete has not been taken out by then.
The delete makes no further try, and the call that took it over writes back the position that a try of the delete
read, also once that try has deleted it or failed after the store applied it, so the store holds what it held before
the cancel. A subscription from the subscription-model default then resumes from the position of the cancelled
subscription. A dynamic `StartAt` is asked on a thread of the durable model's own once the store holds that position
again, so `ResumeStartPositions.replayThenResume(..)` and the Spring Boot starter's `BEGINNING` start with the default
resume behaviour, which read the stored position themselves to choose between replaying and resuming, resume from it
too, as described below. A first position that fails or is refused ends the subscription as it does with no delete
running, except that a subscription handed to a wrapped model can get the failure on `waitUntilStarted()`, as described
below. The position goes back also for a `subscribe(..)` with a `StartAt` of its own, so the store holds what it would
hold had the cancel not deleted anything.

When a `subscribe(..)`, `resumeSubscription(..)` or `start(..)` fails once it has taken the delete over, no subscription
needs the position any more, so the delete goes ahead and removes it, as in 0.33.0. A `subscribe(..)` that Reactor
refuses because it would block a thread that may not block is such a call. The delete that goes ahead is a new one,
which runs after the deletes taken over and their write back. It doesn't start while another subscription of the id is
starting or registered, while a newer delete of the id runs, or once the model is shut down. When the call fails before
the delete has ended, the `Mono` of the cancel ends only once the delete that goes ahead has ended. On a storage that
evaluates no condition on a delete, the write back waits for the try under way, and it isn't made when every call that
took the delete over has failed by the time that try ends, since what the try removed is then what the cancel asked
for.

A subscription that took the delete over and ends before it started, as one whose start position cannot be read does,
counts as such a call too, unless it wrote a position by then. A subscription has started once it subscribed to the
feed, which completes its `waitUntilStarted()`. Whatever ends it after that, it keeps the delete taken over, since it
may have delivered events whose position the store holds. When the durable model drives the feed and runs, a subscribe
from the subscription-model default or a dynamic `StartAt` takes the delete over twice, once at the call before it reads
the store and once when its subscription reads where to start, and both go back together. One that a pause ended before
it started keeps both for the resume, and the resumed subscription gives them back with its own when it ends the same
way. A cancel of the id gives back what the subscriptions it ends took over, since its own delete removes the position
whatever they held.

Apart from a dynamic `StartAt` that waits for a write back, the `subscribe(..)` reads the store at the call and waits
neither for the delete nor for the position writes the delete runs after, so it starts as it would with no delete
running. When the store holds nothing, the subscription starts from the position that the newest of those writes is
writing, and with none of them from where the feed is at the call. A write that reaches the store after that read makes
the subscription start from an earlier position than the last one the cancelled subscription wrote, so it delivers those
events again. Waiting for the writes would hold up the call for as long as the store takes to answer them, and starting
from where the feed is would skip the events after the position of the cancelled subscription. The subscription writes a
position only once those writes have ended.

When they have not ended at the call, or on a storage of your own the write back described below has not, a subscription
handed to a wrapped model that manages named subscriptions is still handed its position at the call. Recording that
position waits for them, and an event the wrapped model delivers before the position is recorded waits until it is. When
the store records an earlier position than the one handed over, as `resolveFirstCheckpointRace(..)` answers when
another node recorded one first, the durable model cancels the subscription in the wrapped model and subscribes it there
again from the earlier position, so it delivers the events between the two. It is the position the subscription would
have started from had the race been settled before the hand-over. A later position recorded in its place only makes the
subscription deliver events again, so it keeps the position it was handed. When the position cannot be recorded, or the
second subscribe fails, the durable model cancels the subscription in the wrapped model and its `waitUntilStarted()`
fails with that error, since the `subscribe(..)` has returned by then. With no delete running, and with one whose writes
have ended, the `subscribe(..)` fails with it.

Between that cancel and the second subscribe the wrapped model has no subscription for the id. A pause, a resume, a
`stop()` or a `start(..)` passed to it then would fail or reach nothing, and a pause made just before the cancel would
be lost with the first subscription. So from the moment the durable model decides to start the subscription again, it
keeps the state those calls ask for and passes none of them on. It puts that state in place in the wrapped model once
the second subscribe has returned, and an event the wrapped model delivers to a subscription kept paused waits until it
is resumed. A call made just before that moment passes to the wrapped model, and the durable model reads the state the
call left only once it has returned. Nothing here waits on the calling thread.

The wrapped model refuses a `subscribe(..)` of the same id only while it has a subscription for it, which it does not
between the cancel and the second subscribe. So the durable model refuses such a `subscribe(..)` itself with
`DuplicateSubscriptionIdException` from the moment it decides to start the subscription again. Before the cancel it
waits for a `subscribe(..)` of the id already being handed over, which the wrapped model refuses as a duplicate.

The wrapped model also pauses and resumes by id, so every call of that kind the durable model sends it for one
subscription reaches whichever subscription of the id it holds when the call runs. Those calls are the cancel of a
`cancelSubscription(..)`, a pause or a resume the caller makes, the cancel before the second subscribe, the pause or
resume that puts the kept state in place, and the cancel that ends a handed-over subscription that a cancel, a shutdown
or a failure ended before it started. The
durable model counts each such call per id from the moment it decides to send it until it ends, and refuses a
`subscribe(..)` of the id with `DuplicateSubscriptionIdException` while the count is above zero. A pause or a resume
ends when the wrapped model returns or throws. A cancel ends when the wrapped model throws or the `Mono` it returned
signals. The `Mono` of `cancelSubscription(..)` completes only once the count for the id is zero, so a caller that waits
for it never meets the refusal, and no call sent for an earlier subscription reaches the one it subscribes. In 0.33.0 a
pause, a resume and a cancel took the durable model's monitor, so a cancel returned only after a pause under way had.
They no longer take it, since a slow wrapped model would hold the monitor for every other id, and the count gives the
caller who waits for the cancel's `Mono` the same order. A wrapped cancel that never completes keeps the id refused.

When the position cannot be recorded, or the second subscribe fails, the durable model cancels the subscription in the
wrapped model only if no later `subscribe(..)` of the id has registered one there or is handing one over. A later one
that starts its hand-over after that check is refused until the cancel has ended, as described above.

How the position goes back depends on the storage. The reactor `CheckpointStorage` gains `delete(id, condition)`, which
takes the `CheckpointWriteCondition` that `save(..)` takes and evaluates it against the same stored version, and
`evaluatesDeleteConditions()`, which says whether a storage evaluates it. The in-memory and MongoDB reactor storages do,
MongoDB with one remove filtered on the id and the version. On such a storage each try reads the version, then the
position, and deletes on `notOlderThan` that version. A `subscribe(..)` that takes the delete over writes the position
back at once, on `notOlderThan` one version higher. Whichever reaches the store first, the try is refused or the
position it deleted is back. The subscription writes its own positions at once too, on `notOlderThan` the version above
the write back, so neither the try nor the write back removes or replaces them. Neither the `subscribe(..)`, the
delivery of an event, a read of the store nor a position write waits for the try or for the write back. Each position
the subscription writes is then a save on that condition, where it is an unconditional save with no delete running.

A read of the store can then answer the position the try is about to delete, or nothing once the try deleted it and
before the write back reached the store. So a subscription from the subscription-model default writes the position it
read, or the one written back when it read nothing, on the condition of its own position writes, before it starts. When
that write is refused, the store holds a position at a higher version, which neither the try nor the write back removes,
and the subscription reads the store again and starts from it. A subscription handed to a wrapped model makes that write
after the `subscribe(..)` has returned, as when the writes the delete runs after have not ended, so the call doesn't
wait for the store. A refused write keeps it at the position it was handed. When the write fails, the `subscribe(..)`
fails to start, as it does when its first position fails. A write back that fails is logged as a warning and tried again
with the backoff of the delete, until it succeeds, every call that took the delete over has given it back or the model
is shut down. It fails no subscription. A pause or a `stop()` doesn't end the tries, since a resume or a start begins
from what they write. The delete of a later cancel of the id runs only once that write back has ended, so the write back
cannot put the position back after that delete.

A storage of your own keeps compiling, since both methods have defaults. The default `evaluatesDeleteConditions()`
answers false, also when `evaluatesWriteConditions()` answers true, and on such a storage nothing stops a try under way
from deleting what is stored. So the write back of a `subscribe(..)` that takes the delete over waits for that try to
end, and then writes the position on `ifAbsent()`, or unconditionally when the storage evaluates no write condition. The
`subscribe(..)` doesn't wait for it. It reads the store at the call, and when a try has already deleted the position,
the subscription starts from the position that try read. Its position writes wait for the write back, and a
`resumeSubscription(..)` or `start(..)` of the id that comes before then takes the delete over too. When the durable
model drives the feed itself, a subscription that starts from a position opens the feed once the write back has ended,
and one that starts from where the feed is opens it at the call. The delete of a later cancel of the id runs only once
that write back has ended. A write back that fails is tried again as above, so a subscription that starts from a
position, and the first position write of any other subscription of the id, wait until one succeeds, since starting from
what the store holds without it could skip the events after the position of the cancelled subscription. Waiting for the
delete without writing anything back would lose events. `ResumeStartPositions.replayThenResume(..)` reads the stored
position at the call and resumes from the position of the cancelled subscription. The delete then removes it, and a
process that ends before the subscription writes a position of its own restarts from the subscription-model default and
skips the events in between.

A function that reads the store itself finds nothing while the position is away, between a try that deleted it and the
write back. On either storage a try can reach the store before the write back does. `replayThenResume(..)` would then
replay from its own start position, which skips every event after the position of the cancelled subscription when that
start is later, and delivers every event before it again when it is the beginning. So while a position that a try read
waits to be written back, by this takeover or by an earlier takeover of the id, the call returns without asking a
dynamic `StartAt`, on any thread. The durable model asks it on a `boundedElastic` thread once the write back has ended,
and on a storage that evaluates no condition on a delete once that try has ended too. When the durable model drives the
subscription itself, a `resumeSubscription(..)` and a `start(..)` do the same. A subscription handed to a wrapped model
is resumed and started by that model, which asks no function of the durable model then. With nothing to write back, the
call asks the function at once, as with no delete running, since a try that read nothing removes nothing.

The position a try read is written back until the delete is taken out. That covers the try while it is under way, once
it has succeeded, and once it failed after the store applied it, while the delete waits to try again. The delete is
taken out before the cancel's `Mono` completes. A try stops counting as under way before the delete learns that it
ended, so a call made once that `Mono` completed doesn't write back what the try read, also while a delete of a later
cancel of the id runs.

A cancel of the id or a `shutdown()` ends that wait without asking the function, and the subscription doesn't start.
When the durable model drives the subscription itself, a pause of the id and a `stop()` end it the same way. A write
back that fails is tried again, and the function is asked once one succeeds. What the function throws then is logged as
an error, since no call is left to throw from. It fails `waitUntilStarted()` of the subscription the `subscribe(..)`
returned, and keeps a subscription that a `resumeSubscription(..)` or `start(..)` began paused, so it can be resumed. A
write back that never answers keeps that subscription from starting until one of those calls ends the wait, and holds up
no call and no other subscription. A function that answers `StartAt.now()` there starts from where the feed was at the
call, as `globalCheckpointAsOfNow()` of the wrapped model answers it.

Two earlier versions of this change asked the function elsewhere. One waited for the write back on the caller's thread
when that thread may block, and asked the function there, so the call was held up for as long as the write back took,
where 0.33.0 waits for nothing. The one before it moved the wait and the function to another thread only on a thread
where Reactor refuses to block and for every `start(..)`. A function that answered `StartAt.now()` then opened the feed
only once the write back had ended, so the subscription skipped every event written between the return of the call and
the end of the write back. Now it starts from where the feed was at the call. A function asked at the call, with nothing
to write back, that blocks on a thread where Reactor refuses to block is refused, and the call throws, as in 0.33.0.

I rejected two other designs for the delete. A delete on the condition that the stored position equals the one the try
read would also remove the position written back, since the two are equal. Queuing the positions of the new subscription
behind the delete, which an earlier version of this change did, left the store empty whenever the process ended after
the delete and before the queued write. On a storage that evaluates a condition on a delete, neither the write back nor
a position the subscription writes waits for the delete. A pause or a stop of a subscription that the durable model
drives also dropped what was queued, so a restart could start from where the feed was and skip events.

The cancel ends every subscription of the id that it finds, and stops their position writes and no others. When the
durable model drives the subscription itself, it finds a `subscribe(..)` as soon as that call has taken the id. When it
hands the subscription to a wrapped model that manages named subscriptions, it finds a `subscribe(..)` before the call
reads its start position, so it also ends one that is still reading or that the wrapped model is still taking.
Starting such a call again after the delete would run its action after the cancel completed. The cancel does not wait
for a wrapped model that is taking a subscribe of the id when the cancel comes. The durable model cancels that
subscription in the wrapped model once the wrapped model has taken it, and the cancel's `Mono` completes only after
that. When that cancel fails, the subscription can still be in the wrapped model, so the cancel's `Mono` fails with
that error, and a `shutdown()`, which returns nothing that could fail, logs it as an error. The durable model doesn't
run the action of that subscription for anything the wrapped model delivers after the cancel or the `shutdown()`
returned.

After a delete that fails, that position is still stored, and a later `subscribe(..)` that the store answers with it
resumes from the position of the cancelled subscription. So the model tries the delete again until it succeeds, a
`subscribe(..)` of the id takes it over or the model is shut down. The wait before a try starts at 100 milliseconds and about doubles after each
failure, never past 5 seconds, with some randomness so that deletes failing together are not tried again together.
Every failure is logged as a warning. A store that fails for a few seconds should not keep a stale position stored, and
a caller that ignores the `Mono` would never learn that the delete has to be made again. Until a try succeeds, a
`subscribe(..)` of the id takes the delete over or the model is shut down, the cancel's `Mono` doesn't complete. It fails earlier only when the
cancel in the model it wraps fails, and the delete is still tried again after that.

A `shutdown()` stops the model's own tries, also one waiting to be tried again. A try already under way runs to its end,
and so does one that checked for a shutdown just before the `shutdown()` came, which then calls the store after it. The
`Mono` ends as that try does. Otherwise the `Mono` fails with the error of the last try. A storage can retry within one
try, and `ReactorCheckpointStorage` for MongoDB does by default, up to 5 times with a backoff from 100 milliseconds, so
such a try can still reach the store after the `shutdown()`. This change does not touch that retry. When the position
stays stored, the caller calls `cancelSubscription(id)` again once a model runs.

None of these waits has a time limit. A store can apply a write or a delete after its caller stopped waiting for it,
so a delete that went ahead of a slow save could still have the save put the position back, and a subscription that
stopped waiting for a slow try could still have the try remove the position it went on to read. Calling off the write or
the delete would not help either, for the same reason. So the model waits until the store answers.

That has a cost next to 0.33.0, where neither the cancel nor a later `subscribe(..)` waited for the store. A
subscription that takes a delete over waits for the position writes of the cancelled subscription that the delete runs
after before it writes a position, and one that starts from a position handles no event before then. On a storage that
evaluates a condition on a delete, a subscription that reads the store to start makes one write more than 0.33.0 before
it starts, when the store answers a position, since 0.33.0 writes a position before it starts only when the store holds
none. On a storage that evaluates no condition on a delete, its position writes, and the first event of one that starts
from a position, also wait for the try under way and for the write back, so on such a store whose deletes hang, a
subscription of the id made right after the cancel writes no position until the store answers. No call for another id
waits for any of them. The cancel itself returns once it has stopped the subscription and started the delete.

The property I hold the durable model to has four parts. Each compares a `subscribe(..)` of an id whose delete, asked
for by an earlier cancel, is still under way, with the same `subscribe(..)` in 0.33.0.

1. It delivers every event that 0.33.0 delivers, also when the process ends and the id is subscribed again after the
   restart, where the wrapped model's `globalCheckpointAsOfNow()` answers with a position no later than the call, as
   that method requires. On a storage that evaluates no condition on a delete, a process that ends between a try deleting the
   position and the write back reaching the store is the exception, which the rule that a subscription is durable once
   its start position is stored covers, described below.
2. It waits nowhere that 0.33.0 doesn't. Where the durable model hands the subscription to a wrapped model, 0.33.0
   waited on the caller's thread for the read of the subscription-model default, and that read no longer holds up the
   caller. No `subscribe(..)`, resume or start waits for the
   storage calls the takeover makes, and on a storage that evaluates a condition on a delete, no `subscribe(..)`,
   resume or delivery waits for a delete.
3. It refuses only where 0.33.0 refuses, apart from a write of the position read to start from that fails on a storage
   that evaluates a condition on a delete.
4. Once the subscription has started, the delete never removes the position it started from or a position it wrote.

The takeover keeps the fourth part. On a storage that evaluates no condition on a delete, the subscription writes
positions only once the try under way has ended and the position is back, and one that starts from a position handles no
event before then. On a storage that evaluates one, it writes its positions at a version that neither the try nor the
write back removes or replaces, and that includes the position it read to start from, which it writes before it starts.
The write back keeps the first part. A start position resolved at the call can rest on the position of the cancelled
subscription. On a storage that evaluates no condition on a delete, the subscription starts from it also when its read
at the call comes after the try deleted it, and the store holds it again before the subscription handles an event or
writes a position, and on one that does, a subscription from the subscription-model default writes it itself before it
starts. The write back never replaces a position the subscription wrote, so a restart resumes from the position of the
cancelled subscription until the subscription writes one of its own, and from the last one the subscription wrote after
that.

An earlier version of this change ran a dynamic `StartAt` only once the delete had ended and counted the store as
empty meanwhile, so that a `subscribe(..)` right after a cancel started clean without waiting for the `Mono`. That
needed a read of where the feed is at the call for every dynamic `StartAt`, held up a call whose function answered
`StartAt.now()`, which needs no read, and refused a subscription that 0.33.0 started when that read failed. Waiting for
the `Mono` gives the clean start without any of that.

A process can still end after a try deleted the position and before the write back reached the store. The rule there is
that a subscription is durable once its start position is stored. Unless `startWhenNoStartPositionCanBeRecorded(true)`
is configured, a subscription from the subscription-model default stores its start position before it handles its first
event, on either storage. A process that ends before then ends as if the `subscribe(..)` never ran, so the next
`subscribe(..)` of the id starts as a new subscription, from where the feed is then. A `subscribe(..)` of the id that
comes once the cancel's `Mono` has completed starts as a new subscription too.

On a storage that evaluates a condition on a delete, a subscription keeps every position the store applied, since
neither the try nor the write back removes or replaces one, so its next run resumes from the last of them. 0.33.0 keeps
no more, since its delete removes any position the store applied before it.

On a storage that evaluates no condition on a delete, the position writes of the subscription that took the delete over
wait for the write back, so nothing is stored when the process ends before the write back reached the store. That
includes a subscription with a `StartAt` of its own that has delivered events by then. In 0.33.0 the next run starts
from the same place when its delete reaches the store after the last position the new subscription wrote, which a slow
delete does. When the delete reaches the store before such a write, 0.33.0 keeps that position and its next run resumes
from it, where this change keeps nothing. Implementing `delete(id, condition)` and `evaluatesDeleteConditions()` closes
that.

A subscription registered on a stopped model reconciles the stored position with where the feed was at
its registration, through `resolveFirstCheckpointRace(..)` when the storage can. On a storage that evaluates no
condition on a delete, that reconciling runs once the takeover has ended, as it would with no delete running. On a
storage that evaluates one, the subscription first writes the position it read, or the one written back when it read
nothing, on the condition of its own position writes, the same write a subscription from the subscription-model
default makes before it starts. Without it, a write back that reached the store after `resolveFirstCheckpointRace(..)`
could replace the earlier position that call kept with the position of the cancelled subscription, and a restart would
skip the events between the two.

When the durable model drives the subscription itself, `subscribe(..)` and `resumeSubscription(..)` ask where the feed
is for a subscription from the subscription-model default or a dynamic `StartAt`, on a running and on a stopped model. A
`start(..)` awaits no read, as in 0.33.0, so a read that never answers holds up neither the start nor the other
subscriptions it starts. A write back that a dynamic `StartAt` waits for holds up only that subscription, as described
above. When the durable model hands subscriptions to a wrapped model that manages named subscriptions, a `subscribe(..)`
from the subscription-model default asks, whether that model runs or not. I don't hold a lock across a hand-over, or
across any read or call to the wrapped model, so a `start(..)` never waits for a read or a wrapped model on another
thread.

When the durable model drives the subscription itself, no call waits for its read of where the feed is, on any thread. A
`subscribe(..)` from the subscription-model default, or from `StartAt.now()`, asks `globalCheckpointAsOfNow()` of the
wrapped model at the call, which answers with a position no later than where the feed was at that call, however late it
answers, within the limits that model documents, as that method requires. The subscription starts from that answer whenever it starts. An earlier version of this change waited for that read on a
thread that may block, since 0.33.0 started the default from an answer that could come after the return. A Netty event
loop thread that the reactive MongoDB driver is given is not one where Reactor refuses to block, so a `subscribe(..)`
made inside a callback of the driver on its only event loop thread waited there for a read that needed that thread, and
never returned. On a running model that `subscribe(..)` asks storage first and asks the wrapped model only when storage
holds nothing, so a stored checkpoint never waits for the wrapped model. So does one that takes over the delete of an
earlier cancel of the id, since its read of storage waits neither for that delete nor for the position writes the delete
runs after.

A `subscribe(..)` with a dynamic `StartAt` on a stopped model that the durable model drives runs its function only once the model is started, as
in 0.33.0. When it answers the subscription-model default, the subscription starts from where the feed was at the
`subscribe(..)`, which reads that in case it does, and when it answers `StartAt.now()`, from where the feed was at its
first start. For `StartAt.now()`, and for a dynamic `StartAt` that answers it, a read that answers nothing makes the
subscription open its feed at `StartAt.now()` each time it starts, as in 0.33.0. A read that fails is read again after a
delay that about doubles, with a warning for each attempt. A read that is slow to answer is waited for however long it
takes, and the subscription logs a warning every 10 seconds that it still waits. Where the durable model drives the
subscription, one from `StartAt.now()`, or from a dynamic `StartAt` that answers it, has at most one such read running,
and every start and resume of it waits for that read instead of asking again. Its retries end when the read answers or
the subscription is cancelled, paused, stopped or shut down. A pause or a stop does not cancel a read that runs, and a
resume waits for it. Where the durable model hands the subscription to a wrapped model, a registration from
`StartAt.now()` is not read for. A dynamic `StartAt` that answers `StartAt.now()` is read for only when its
`subscribe(..)` comes after a try of a cancel's delete of the id read a stored checkpoint and before that checkpoint is
written back, and then has one such read running. Its retries end only when the read answers or the subscription is
cancelled or the model is shut down, and a stop of the model or a pause of the subscription does not end them. A
subscription from any dynamic `StartAt` whose `subscribe(..)` comes in that window reaches the wrapped model only once
the checkpoint is written back and its start position is known. Where the durable model drives a subscription with a
dynamic `StartAt`, it can read where the feed is twice, once at the `subscribe(..)` for the subscription-model default
in case the function answers it, and once at the first start when the function answers `StartAt.now()`. On both paths a
cancel of the subscription or a shutdown cancels the read and ends its warnings. Where the durable model drives the
subscription, the read for the subscription-model default warns the same way. Without the warning a wrapped model that
never answers would keep the subscription from starting with nothing in the log. None of these reads holds up a call or
another subscription. Where the durable model hands the subscription to a wrapped model, the wait for the read of the
subscription-model default, described below, logs a warning every 10 seconds too.

Until the wrapped model has a subscription that waits for the write back, a pause or a resume of it is kept, and the
wrapped model gets it once it has the subscription, so a subscription paused meanwhile delivers nothing until it is
resumed. A `stop()` or a `start(..)` reaches the wrapped model at once, and only its effect on the waiting subscription
is kept, a pause for `stop()` and a resume for `start(true)`. `start(false)` records no resume. When it finds the
wrapped model stopped, the waiting subscription stays paused after it, as `ReactorMongoSubscriptionModel` keeps a
subscription it registered while stopped paused through such a start. Until a call asks for a state, the durable model
answers for the waiting subscription as `ReactorMongoSubscriptionModel` will once it has it, paused while that model is
stopped and running otherwise, since that model registers a subscription made while it is stopped as paused. So
`isPaused(..)`, `isRunning(..)`, a pause and a resume answer as they will after the hand-over. A wrapped model of your
own that registers such a subscription as running pays more. Until it has the subscription, `isPaused(..)` answers
`true` and a pause throws `SubscriptionNotRunningException`, where that model would not. A `start(false)` while that
model is stopped keeps the subscription paused there after the hand-over, where 0.33.0 left it running, so it delivers
nothing until it is resumed. The durable model cannot ask a model that does not know the id yet how it will register
it. While the subscription waits, a `subscribe(..)` of the id throws `DuplicateSubscriptionIdException` at the call, as
the wrapped model throws for a subscription it has, since a call kept for the waiting subscription would not reach a
second one. In 0.33.0 the wrapped model got the subscription at the call, so such a `subscribe(..)` threw there too. The
durable model checks that no other subscription of the id is registered, being taken by the wrapped model or waiting
itself, checks that no cancel or shutdown ended the subscription, and starts keeping the calls for the id in one step
under one lock. It keeps them until the wrapped model has the subscription and the state kept for it, or until the
subscription ends before then, so the refusal also lasts while the function runs and while a read of where the feed
was retries, which has no time limit. A
`subscribe(..)` of the id that is still under way at that step, and doesn't wait itself, is refused at the next of its
two checks, the one before it reads its start position or the one after, so the wrapped model never gets it, since a
pause kept for the waiting subscription would not reach it. A call for the id therefore comes before that step or after
it. Before it, a pause or a resume
finds the id unknown in the wrapped model, and while that call is still under way there the `subscribe(..)` itself
throws `DuplicateSubscriptionIdException`, as point 1 of
[section 23 of the 0.34.0 upgrade guide](../../migration/upgrading-to-0.34.0.md#23-a-reactor-cancelsubscription-returns-a-mono-that-completes-once-the-stored-state-is-deleted)
describes. After it, the call is kept.

A `subscribe(..)` of the id is refused at the call in four more cases. The wrapped model refuses one that doesn't wait
while it has a subscription of the id or is taking one. The durable model refuses one that would wait while it still
records a subscription of the id that it handed over or is handing over. The record ends when the durable model cancels
that subscription, when it can't record where that subscription starts, when its hand-over or a start again of it
fails, when a later subscription of the id replaces it, and at shutdown. It stays when the wrapped model fails or drops
the subscription by itself, as it does after an error there, also when that error fails `waitUntilStarted()`. The
durable model refuses it while it starts a subscription of the id again in the wrapped model, and while
a cancel, a pause or a resume it sent the wrapped model for the id is under way, as described above. A `subscribe(..)`
that waits is checked again before the hand-over, and the wrapped model checks it at the hand-over. A refusal there
fails `waitUntilStarted()` and is logged as an error, since the call has returned. A wrapped model that has a
subscription of the id that the durable model doesn't record refuses it there, as after a cancel that failed there.

In every other case the durable model accepts a `subscribe(..)` of the id, also while another `subscribe(..)` of it still
reads where to start, and hands both to the wrapped model. Over `ReactorMongoSubscriptionModel` only one of them starts
there, since that model refuses any `subscribe(..)` of an id it has. The durable model refuses neither of them.

This amends a sentence of [ADR 89](0089-manual-subscription-mode-on-the-reactive-stack.md), which shipped in 0.33.0 and
says a registration naming its own `StartAt` is not read for, `StartAt.now()` included. Where the durable model drives
the subscription itself, a `subscribe(..)` from `StartAt.now()` is now read for, at the call, so that the subscription
starts from where the feed was then. The caller has still said where to begin, so the model records no position for it.
Where the durable model hands the subscription to a wrapped model that manages named subscriptions, a registration from
`StartAt.now()` is still not read for.

When the durable model hands the subscription to a wrapped model, the hand-over of a subscription from the
subscription-model default, or from a dynamic `StartAt` that answers it, waits for its read of where the feed is however
long that read takes, and `subscribe(..)` returns without waiting for it. Handing the subscription over after a time
limit would start it from a position read after the call returned and skip what was written in between, so the
hand-over has no time limit. A cancel of that id or a `shutdown()` ends the wait. No call for another id waits
for it.

The cancel subscribes to the wrapped model's cancel itself, once, and returns that same cached `Mono` to the caller. A
wrapped model whose cancel does nothing until its `Mono` is subscribed to, as one built with `Mono.fromRunnable(..)`
does, is then cancelled whether or not the caller subscribes, and a failure the caller never looks at is logged as a
warning.

A function that runs at the call and throws makes `subscribe(..)` throw, as in 0.33.0. A `shutdown()` that ends a
subscription before it starts fails its `waitUntilStarted()` with `SubscriptionModelShutdownException`. In 0.33.0 that
wait never ended when the durable model drove the subscription itself. A subscription from the subscription-model
default, on a durable model that wraps a model that manages named subscriptions, no longer reads where to start on the
caller's thread. 0.33.0 read there, so a `subscribe(..)` on a thread where Reactor refuses to block threw, and one on a
Netty event loop thread of the MongoDB driver could wait for good for a read that needed that thread. Now the call
doesn't wait for storage, and the subscription is handed to the wrapped model once the read answers. The read of where
the feed is starts at the call. A subscription with nothing stored starts from what `globalCheckpointAsOfNow()`
answers, which is no later than where the feed was at the call, within the limits the wrapped model documents, so it
skips nothing the caller writes after the return.
`ReactorMongoSubscriptionModel` answers for the call within the limits that section 21 of the 0.34.0 upgrade guide
describes.

An earlier version of this change kept a default `globalCheckpointAsOfNow()` that returned `globalCheckpoint()`, which
works out where the feed is only when that read runs. A wrapped model that kept the default could then skip what the
caller wrote after the return, where 0.33.0 waited for the read. I removed the default, so a reactor
`CheckpointAwareSubscriptionModel` of your own stops compiling until it implements the method, where with the default it
compiled and could skip those events at runtime. The default was added after 0.33.0, so no code written against a
released version relies on it, and section 21 of the 0.34.0 upgrade guide describes what to implement.

The read of where the feed is is subscribed to on the caller's thread, so the call returns at once only where the
wrapped model's `globalCheckpointAsOfNow()` doesn't block when subscribed to, as with `ReactorMongoSubscriptionModel`. The start position is stored only once the wrapped model has taken the subscribe, so a
subscribe it refuses, as a duplicate or over a filter it doesn't support, stores nothing for the id. Such a refusal
fails `waitUntilStarted()` and is logged as an error, since the call has returned by then. A duplicate that the wrapped
model reports as running or paused at the call is still refused there. When asking the wrapped model fails, the
subscribe throws what the wrapped model threw, at the call, and the wrapped model doesn't get it, since a wrapped model that replaces a
subscription it holds would otherwise end the running one. Only an `UnknownSubscriptionException` from `isRunning(..)`
or `isPaused(..)` counts as the id being free.

When the durable model drives the subscription itself, no lifecycle call holds its monitor while it calls the storage,
the wrapped model or a function the caller supplies, or while it cancels the feed of a subscription. Each call decides
under the monitor what to start or stop, and starts or stops it after releasing the monitor. So a storage read or a
function slow to answer for one id, or a wrapped model slow to cancel the feed of one id, holds up no call for another
id, where 0.33.0 held the monitor across all of them.

A lifecycle call can come in between a decision and the start it leads to, and one rule covers that on both paths. Each
run of a subscription is a generation with a position writer of its own, and an id has at most one live generation. A
cancel, a pause, a `stop()`, a `shutdown()`, or a later generation of the same id that takes its place, retires a
generation in the same step that publishes the change, under the lock that every step toward starting checks. A retired
generation writes no position and signals no error to a subscriber that the retire disposed. A position write checks its
generation and records itself in one step under that lock, so it either began before the retire, and the cancel's delete
waits for it, or never begins. On the hand-over path the last check marks the generation as being handed over in that
same step, and the durable model checks the generation again under that lock once the wrapped model has taken the
subscribe. A cancel or a `shutdown()` that retired it in between does not wait for the wrapped model. The subscribe
cancels the subscription the wrapped model made instead, and the cancel's `Mono` completes only after that. A shutdown
retires the generations it handed over as well, so an action the wrapped model is still running starts no position save
after it, and the durable model skips the action for an event the wrapped model delivers to a retired generation. A step
that passed its check just before the retire, resolving a dynamic `StartAt`, reading the stored position, subscribing to
the feed or handing the subscription to the wrapped model, can still begin after the retiring call returned, since no
lifecycle call waits for a function the caller supplies or for the wrapped model. It runs to its end, and the model
discards its result. When the durable model drives the subscription itself, a registration with the subscription-model
default or a dynamic `StartAt` asks where the feed is before any other lifecycle call can find the registration, on a
running model and on a stopped one. Whichever generation starts it, after a pause, a `stop()`, a resume or a
`start(true)`, begins from that position when no position is stored. The read is made before the monitor is taken, since
the monitor is never held while calling the wrapped model. Its `waitUntilStarted()` completes if it had started, and
otherwise fails with `SubscriptionModelShutdownException` after a shutdown, or with `CancellationException` after a
cancel, a pause or a `stop()`. A registration made while the model was stopped is the one exception. The handle it
returned keeps waiting once a resume or `start(true)` has taken the registration over, as in 0.33.0. On the hand-over
path only a cancel and a shutdown retire a generation, since the wrapped model keeps the subscription across a pause.

A `subscribe(..)` with an id already in use is refused under the monitor, before its function runs. `start(true)` starts
the paused subscriptions one after another on the calling thread, so a slow function delays the ones after it in that
call. A function whose subscription waits for a write back is asked after `start(true)` returned, delays none of them,
and its subscription counts as running meanwhile. One whose function throws stays paused while the others start, and
`start(true)` throws the first error once it has tried them all.

A reactor catch-up model that is cancelled before its replay handed the id over to the wrapped model now passes the
cancel on to the wrapped model too, the way the blocking `StreamCatchupSubscriptionModel` always has, since the wrapped
model can hold what an earlier process stored for that id.

Once the `Mono` from `cancelSubscription(id)` completes, no store holds a marker or a position that the cancelled
subscription wrote, unless a `subscribe(..)` of the id took the durable model's delete over, and a subscription made
after the cancel stores its own. A process that ended before the `Mono`
completed finishes the cancel by calling `cancelSubscription(id)` again.

That costs a breaking change to a released interface. A class that implements `CancellableSubscriptions` or the reactor
`DcbSubscriptionModel` has to return `Mono<Void>`, and code compiled against 0.33.0 that calls the method has to be
recompiled. `UpgradeToOccurrent_0_34` changes a Java implementation that returns `void`, and an abstract or interface
declaration of the method. An implementation that deletes stored state in the background has to be changed by hand. So
does a class that implements the blocking `CancellableSubscriptions` as well, since the two methods now differ only by
return type and no one method implements both. It has to be split into a blocking and a reactor adapter. The second
method I rejected kept the interface as it was, but it left `cancelSubscription(..)` itself with the gap, and every
wrapping model would have had two cancel methods.

A caller no longer deletes the checkpoint by hand to have an id read its history again, since a cancel does it.
