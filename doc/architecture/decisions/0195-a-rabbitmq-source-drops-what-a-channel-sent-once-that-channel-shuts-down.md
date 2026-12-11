# 195. A RabbitMQ source drops what a channel sent once that channel shuts down

Date: 2026-12-11

## Status

Accepted. Part of [#1635](https://github.com/johanhaleby/occurrent/issues/1635), for 0.35.0. Supersedes the passage
"A connection recovery drops what the dead channel left waiting" in the 2026-09-15 amendment of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md). Supersedes points 1 to 3
of the decision in [ADR 153](0153-a-rabbitmq-source-registers-a-new-consumer-when-a-recovery-leaves-it-without-one.md)
where they keep a consumer across a recovery of the client's own `AutorecoveringConnection`, and its consequences
about topology recovery and `ConsumerRecoveryListener`.

**Scope.** `RabbitMqDeliveryWorker`, `RabbitMqConsumerRecovery`, `RabbitMqCloudEventSource` and
`RabbitMqDomainEventSource`.

## Context

ADR 133 had the worker drop a delivery from a dead channel once an automatic recovery of the consume channel started.
`discardOnRecovery(Channel)` did that, and only for the client's own `AutorecoveringChannel` over a
`RecoveryAwareChannelN`. For any other channel it dropped nothing.

In 0.34.0 a source acknowledged or returned every delivery as soon as its handler finished. In 0.35.0 it keeps a
failed delivery unacknowledged at the head of the worker, and every delivery after it waits behind it (#1648). When
the channel shuts down, RabbitMQ puts all of them back on the queue and can hand them to another consumer. A waiting
delivery the worker then starts gets handled twice, once here and once by that other consumer. So the worker has to
drop what a channel sent as soon as that channel shuts down, on every channel type, and not only when a recovery
starts.

The hard part is telling which channel a delivery came from. `handleDelivery` names no channel. When a connection
drops, the client (amqp-client 5.37.0) runs each channel's shutdown listeners after it has queued the consumer's
`handleShutdownSignal`, and it calls the consumer with the deliveries it had already buffered before that signal. So
a delivery from the closed channel can reach the consumer after the worker's shutdown listener has run.

With topology recovery on, the client also registers the same consumer object again on the channel that replaces the
closed one, and may call it back from both channels at once. An earlier version of this decision told the two apart
by delivery tag on the client's own `AutorecoveringChannel`, and by the order of the callbacks on any other channel.
A `Channel` that wraps the client's own, for metrics or tracing, defeats both. It hides the tags, and its consumer
hears from two channels, so the order says nothing. A recovered delivery that came before the closed channel's
`handleShutdownSignal` was dropped and stayed unacknowledged. At `prefetchCount` 1 the source then received nothing
until the channel closed again.

I checked that the client runs the channel shutdown listeners before a recovery starts, both when the connection
drops and when the broker closes it. `ChannelManager.handleSignal` calls each channel's listeners on the thread that
shuts the connection down, and the recovery starts later on that thread, from `doFinalShutdown`.

## Decision

The client's own `AutorecoveringConnection`, with its `AutorecoveringChannel`, gets points 1 to 3. Every consumer a
source registers there hears from one channel instance only. Any other connection gets point 4 or 5, and every
connection gets points 6 to 8.

1. **The shutdown listener cancels the consumers.** The source's shutdown listener on the consume channel calls
   `basicCancel` for the consumer it holds and every consumer it retired, before a recovery starts.
   `AutorecoveringChannel.basicCancel` deletes the client's record of the consumer before it sends anything, so the
   cancel fails on the closed channel and the recovery still doesn't register the consumer again. The source logs the
   failure at `debug`.
2. **The source registers a new consumer.** Once the channel is open again and the worker is idle, the poll registers
   a new consumer with a new `Intake`, with topology recovery on or off. While a recovery runs, the poll waits for it
   to end first. The source calls `basicConsume` on the channel underneath, `getDelegate()`, the way
   `RabbitMqDeliveryWorker` already reads it. The client never records that consumer, so no recovery registers it
   again. Acknowledgements and cancels sent on the `AutorecoveringChannel` go to the same channel underneath. The
   shutdown listener doesn't wait for a `basicConsume` still running, since the client may call it on the thread that
   reads the connection's frames, and the reply to `basicConsume` needs that thread. The source cancels the consumer
   such a call returns on the closed channel underneath instead.
3. **A shutdown ends every intake of its channel.** `intake(Channel, true)` hands out intakes that share one flag
   per channel instance, and the worker's shutdown listener sets it. An ended intake drops every delivery it gets, however
   late the client calls it, and so does the worker for each delivery it holds or has queued from that channel. A
   delivery tag or the order of the callbacks no longer decides anything.
4. **Any other `Recoverable` connection keeps its consumer as 0.34.0 did.** A `Channel` wrapper may record a consumer
   with the client before its `basicConsume` returns, and the client copies the consumers it registers again at a
   moment the source can't see or stop. So a source that cancels at a shutdown can't keep the client from registering
   that consumer again. The source adds a `RecoveryListener` to the connection and registers and cancels nothing while
   a recovery runs, so the client never closes the connection with `530 NOT_ALLOWED` for a tag registered twice. It
   doesn't cancel its consumer at a shutdown, the consumer's intake lasts across shutdowns, and a second
   `handleConsumeOk` is the client registering it again. Two cases retire the consumer, and the poll cancels it once
   the recovery has ended and registers a new one:
   - a `basicConsume` that a shutdown overlapped, since the client may or may not have registered that consumer again.
     Until the cancel, the source handles and acknowledges what the client calls that consumer back with.
   - the consumer the source holds after a recovery that ended without `handleTopologyRecoveryStarted`. The client
     calls that listener only when it runs topology recovery, so it registered nothing, and with topology recovery off
     the source still consumes again.
5. **A connection that isn't `Recoverable` gets 0.34.0's behaviour.** The source can't see when a recovery of such a
   connection ends, so it can't tell when registering a consumer is safe. It doesn't cancel its consumer at a shutdown
   and lets the client recover it, and a second `handleConsumeOk` doesn't stop it. Its intake lasts across
   shutdowns. A shutdown drops what waited or was held, and the deliveries after it go through, except that on the
   client's own `AutorecoveringChannel` a late one the closed channel sent is dropped by its tag, as `submit(long,
   Runnable)` below does. The source logs a `warn` when it's built on such a connection with a channel that recovers.
6. **A consume still running after a recovery is logged.** When a recovery ends while a `basicConsume` the source
   started before the shutdown hasn't returned, the source logs a `warn` with its queue and the channel number. It
   registers no consumer until that call returns, which takes as long as the channel's RPC timeout, 10 minutes by
   default, and has no end when that timeout is 0.
7. **The source keeps the client's record of its queue as the client does for a consumer it records.** On the
   client's own `AutorecoveringConnection` the client has no record of the source's consumer, so it does neither of
   two things it did in 0.34.0. It doesn't drop its record of an auto-delete queue when the source's consumer, the last
   one on it, is cancelled, and it doesn't rename the source's consumer when a recovery declares a server-named queue
   again under a new name. The source does both. A static map keeps, per connection, the sources on it from
   `attachTo` until `detach`, under one lock. When a source stops and no other source on the connection consumes its
   queue, it drops the record of an auto-delete queue with `excludeQueueFromRecovery(queue, true)`, which keeps the
   record while the client still has a consumer recorded on the queue. A source that stops while a recovery runs drops
   the record again once that recovery has ended, since the client may have copied its queues before. A
   `QueueRecoveryListener` on the connection gives every source on it the new name of its queue, and the source's next
   `basicConsume` uses it.
8. **`discardOnRecovery(Channel)` stays.** It shipped in 0.34.0, and it stays as a deprecated method that calls
   `discardOnShutdown(Channel)`.

A handler already running when its channel shuts down still finishes. The client sends nothing for its acknowledgement
on the recovered channel, and RabbitMQ delivers the message again, as before this decision.

`RabbitMqConsumerRecovery`, `RabbitMqTeardown` and `RabbitMqSourceListenerCalls` move to
`org.occurrent.broker.rabbitmq.blocking.internal`. None of them shipped in 0.34.0.

## Consequences

- On the client's own `AutorecoveringConnection`, a delivery from a closed channel is never handed to the model or
  feed, however late the client calls it back.
- On the client's own `AutorecoveringConnection` with topology recovery on, the source no longer keeps the consumer
  the client registered again. Each recovery cancels the old consumer and the poll registers a new one, so the queue
  gets one consumer either way. The source no longer uses `ConsumerRecoveryListener`, which the client marks as not
  part of its public API.
- While a handler is blocked across a recovery, the source registers no new consumer until the handler returns, since
  the worker isn't idle. With topology recovery on the client used to give the consumer it registered again a new
  `prefetchCount` of deliveries. On the client's own `AutorecoveringConnection` they now stay on the queue, where
  another consumer can take them.
- On any other connection, a delivery from the closed channel that reaches the source after the shutdown is handled
  unless the channel is the client's own `AutorecoveringChannel`, and RabbitMQ delivers that message again, so it's
  handled twice, as in 0.34.0. Nothing waits for a `basicConsume` and nothing stops the source when the client
  registers its consumer again. A `Channel` wrapper that drops `basicCancel` leaves a retired consumer registered next
  to the new one, and the source handles and acknowledges what both get.
- On a `Connection` that wraps the client's own and isn't `Recoverable`, with topology recovery off, the source
  consumes nothing after a recovery, as in 0.34.0. A wrapper that is `Recoverable` and passes `addRecoveryListener` on
  gets a new consumer.
- The client's record of the source's queue follows 0.34.0 on every connection. A recovery no longer declares an
  auto-delete queue after its last source stopped, and a source consumes a server-named queue under the name a
  recovery gave it. Three orders of events end as they did in 0.34.0, where the client's own cancel dropped the record at the
  same point. A record dropped after the recovery copied its queues still declares the queue once, with no consumer,
  and a record dropped between that copy and the copy of the bindings declares it without its bindings. The source
  drops the record again once that recovery has ended, so the next one doesn't. An application that declares the
  same queue while the source stops decides by the order of the two calls whether the record stays.
- One case differs from 0.34.0. When the application's own consumer on the same auto-delete queue, on the same
  connection, is cancelled while a source still consumes the queue, the client drops the record, because it doesn't
  see the source's consumer. After the next drop of the connection the broker deletes the queue, the recovery doesn't
  declare it, and the source's `basicConsume` fails with `404 NOT_FOUND`, which stops it with a line at `error`. In
  0.34.0 the source's recorded consumer kept the record.
- `submit(long, Runnable)`, which shipped in 0.34.0 and which neither source calls, keeps its 0.34.0 contract. It drops
  what it queued before a shutdown. On the client's own `AutorecoveringChannel` over a `RecoveryAwareChannelN`, the
  worker's shutdown listener reads the last tag the closed channel issued, and `submit` drops a callback whose tag is
  at or below it, also one that reaches the worker after the recovery. The replacement numbers its deliveries after
  that tag, so none of its deliveries is dropped. On any other channel it can't tell a late callback from the closed
  channel, so it starts one.
- Code that calls `discardOnRecovery(Channel)` compiles and links unchanged. It now drops deliveries on every shutdown
  of any channel, which is what the upgrade guide for 0.35.0 says.
- Tests on a RabbitMQ 4.1 broker with a quorum queue, unless they say otherwise:
  - `RabbitMqCloudEventSourceUnrecordedConsumerTest` checks that the client records no consumer of a source on its own
    `AutorecoveringChannel`, before or after a recovery, and that the source consumes again afterwards and stays open.
  - `RabbitMqCloudEventSourceWrappedConnectionRecoveryTest` and its domain twin close the connections under a `Proxy`
    over a real `AutorecoveringConnection`, with topology recovery on and slower than the poll. Over a proxy that isn't
    `Recoverable` they check for one recovery and no `530`. Over one that is, they check that the source calls
    `basicConsume` once and the client registers that consumer again. Both check that the queue drains with nothing
    left unacknowledged.
  - `RabbitMqCloudEventSourceRecoverableWrapperRecoveryTest` keeps a `basicConsume` behind a `Recoverable` wrapper
    blocked across a recovery, and checks that the recovery takes less than 2.5 seconds and the queue drains. With
    topology recovery off, it checks that the source registers a new consumer.
  - `RabbitMqRetiredConsumerDeliveriesTest` checks that the deliveries of a retired consumer whose intake lasts across
    shutdowns are handled once and acknowledged.
  - `RabbitMqCloudEventSourceAutoDeleteQueueRecordTest` checks, on a classic queue, that a recovery doesn't declare an
    auto-delete queue again after its last source stopped, and does while another source still consumes it.
    `RabbitMqCloudEventSourceServerNamedQueueRecoveryTest` checks that a source consumes a server-named classic queue
    under the name a recovery gave it.
  - `RabbitMqCloudEventSourceSharedConnectionRecoveryTest` keeps one source's `basicConsume` blocked across a
    recovery, and checks that a second source on the same connection receives a message within 25 seconds.
  - Without a broker, `RabbitMqConsumerRecoveryTest` checks points 1, 2, 4 and 6, and
    `RabbitMqCloudEventSourceConsumerKeptOnRecoverableWrapperTest` and its domain twin check that a second
    `handleConsumeOk` on a `Recoverable` wrapper keeps the source consuming.
  - `RabbitMqDeliveryWorkerTagCutoffTest` checks the tag cutoff of `submit(long, Runnable)` on a real
    `AutorecoveringChannel`.
