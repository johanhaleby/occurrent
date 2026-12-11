# 195. A RabbitMQ source drops what a channel sent once that channel shuts down

Date: 2026-12-11

## Status

Accepted. Part of [#1635](https://github.com/johanhaleby/occurrent/issues/1635), for 0.35.0. Supersedes the passage
"A connection recovery drops what the dead channel left waiting" in the 2026-09-15 amendment of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md). Supersedes points 1 to 3
of the decision in [ADR 153](0153-a-rabbitmq-source-registers-a-new-consumer-when-a-recovery-leaves-it-without-one.md)
where they keep a consumer across a recovery of a `Recoverable` connection, and its consequences about topology
recovery and `ConsumerRecoveryListener`.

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

On a connection that is `Recoverable`, as the client's own `AutorecoveringConnection` is, every consumer a source
registers hears from one channel instance only. The source adds a `RecoveryListener` to any such connection, and points
1 to 4 apply there.

1. **The shutdown listener cancels the consumers.** The source's shutdown listener on the consume channel calls
   `basicCancel` for the consumer it holds and every consumer it retired, before a recovery starts.
   `AutorecoveringChannel.basicCancel` deletes the client's record of the consumer before it sends anything, so the
   cancel fails on the closed channel and the recovery still doesn't register the consumer again. The source logs the
   failure at `debug`.
2. **The source registers a new consumer.** Once the channel is open again and the worker is idle, the poll registers
   a new consumer with a new `Intake`, the same way it does after a recovery with topology recovery off. While a
   recovery runs, the poll waits for it to end first. On the client's own `AutorecoveringChannel` the source calls
   `basicConsume` on the channel underneath, `getDelegate()`, the way `RabbitMqDeliveryWorker` already reads it. The
   client never records that consumer, so no recovery registers it again and the recovery listener never waits.
   Acknowledgements and cancels sent on the `AutorecoveringChannel` go to the same channel underneath.

   A channel that isn't the client's own `AutorecoveringChannel` keeps a bounded wait. The shutdown listener doesn't
   wait for a `basicConsume` still running, since the client may call it on the thread that reads the connection's
   frames, and the reply to `basicConsume` needs that thread. The source cancels the consumer such a call returns
   instead, and the recovery listener waits in `handleTopologyRecoveryStarted` until that cancel is done, for at most 5
   seconds after the client told the source the recovery started. Sources on one connection count from that start, so
   their waits overlap instead of adding up. The client copies the consumers it registers again right after
   `handleTopologyRecoveryStarted`, so the copy doesn't hold that consumer unless the wait ran out. The source holds its
   lock only around bookkeeping in memory, never across a call to the channel, so no thread that reads a live
   connection's frames waits for a call the source made.
3. **A shutdown ends every intake of its channel.** `intake(Channel, true)` hands out intakes that share one flag
   per channel instance, and the worker's shutdown listener sets it. An ended intake drops every delivery it gets, however
   late the client calls it, and so does the worker for each delivery it holds or has queued from that channel. A
   delivery tag or the order of the callbacks no longer decides anything.
4. **A consumer registered twice stops the source.** A second `handleConsumeOk` on one consumer object means a
   recovery registered the consumer again. On the client's own `AutorecoveringChannel` that can't happen, since the
   client never recorded the consumer. On a wrapper it happens when the wrapper dropped the cancel, or when the poll
   thread stalled past the end of the wait in point 2 after the client recorded the consumer and before the source
   cancelled it. The next poll logs that at `error` and stops the source, and closing the channel puts every delivery
   it had not acknowledged back on the queue.
5. **A connection that isn't `Recoverable` gets 0.34.0's behaviour.** The source can't see when a recovery of such a
   connection ends, so it can't tell when registering a consumer is safe. It doesn't cancel its consumer at a shutdown
   and lets the client recover it, and a second `handleConsumeOk` doesn't stop it. Its intake lasts across
   shutdowns. A shutdown drops what waited or was held, and the deliveries after it go through, except that on the
   client's own `AutorecoveringChannel` a late one the closed channel sent is dropped by its tag, as `submit(long,
   Runnable)` below does. The source logs a `warn` when it's built on such a connection with a channel that recovers.
6. **`discardOnRecovery(Channel)` stays.** It shipped in 0.34.0, and it stays as a deprecated method that calls
   `discardOnShutdown(Channel)`.

A handler already running when its channel shuts down still finishes. The client sends nothing for its acknowledgement
on the recovered channel, and RabbitMQ delivers the message again, as before this decision.

`RabbitMqConsumerRecovery`, `RabbitMqTeardown` and `RabbitMqSourceListenerCalls` move to
`org.occurrent.broker.rabbitmq.blocking.internal`. None of them shipped in 0.34.0.

## Consequences

- On a `Recoverable` connection, a delivery from a closed channel is never handed to the model or feed, on any channel
  type and however late the client calls it back.
- On a `Recoverable` connection with topology recovery on, the source no longer keeps the consumer the client
  registered again. Each recovery cancels the old consumer and the poll registers a new one, so the queue gets one
  consumer either way. The source no longer uses `ConsumerRecoveryListener`, which the client marks as not part of its public API.
- While a handler is blocked across a recovery, the source registers no consumer until the handler returns, since the
  worker isn't idle. With topology recovery on the client used to give the consumer it registered again a new
  `prefetchCount` of deliveries. They now stay on the queue, where another consumer can take them.
- On a `Connection` that wraps the client's own and isn't `Recoverable`, the source behaves as in 0.34.0. With
  topology recovery on, the client recovers the consumer. With it off, the source consumes nothing after a recovery.
  Unless the channel is the client's own `AutorecoveringChannel`, a delivery from the closed channel that reaches the
  source after the shutdown is handled, and RabbitMQ delivers that message again, so it's handled twice. A wrapper
  that is `Recoverable` and passes `addRecoveryListener` on avoids both.
- A `Channel` wrapper that drops `basicCancel` stops the source after its first recovery with topology recovery on, on
  a `Recoverable` connection. The source can't keep apart the deliveries of a consumer that hears from two channels.
- On a channel that isn't the client's own `AutorecoveringChannel`, a `basicConsume` the client never answers holds up
  the recovery of every consumer on the connection, those of other sources included, for at most 5 seconds after the
  client told the source the recovery started. Sources on one connection count from that start, so their waits
  overlap instead of adding up. The client's own `AutorecoveringChannel` never waits. 5 seconds is the client's default
  delay before a recovery,
  `ConnectionFactory.DEFAULT_NETWORK_RECOVERY_INTERVAL`. The source then logs a `warn` with its queue and the channel
  number of the call, and the client goes on with the recovery. The client never answers one when it gives up waiting
  on a configured `shutdownExecutor`, and when code outside the source makes a call on the source's channel and the
  broker closes the channel before answering it. No live connection waits meanwhile.
- The client records a consumer only once its call on the closed channel underneath has returned, so when the wait
  ends it has no record of a call still waiting there. On a wrapper, a poll thread stalled past the end of the wait,
  after the client recorded the consumer and before the source cancelled it, lets the client register that consumer
  again, and the source stops as point 4 says. That is a known gap on wrappers, and a later change before 0.35.0 is
  released closes it. The client's own `AutorecoveringChannel` records nothing to register again.
- A `Recoverable` wrapper that passes the source's `RecoveryListener` on through an adapter without
  `handleTopologyRecoveryStarted` skips the wait in point 2. The client may then register a consumer whose
  `basicConsume` returned after a shutdown a second time, and the source stops as point 4 says.
- On the client's own `AutorecoveringChannel` the source's consumer is never recorded, so cancelling it never deletes
  the client's record of an auto-delete queue either. The sources declare a durable queue that isn't auto-delete, so
  this only matters for a queue declared auto-delete through the same connection, which a recovery then declares
  again. On a wrapper, `basicCancel` on an `AutorecoveringChannel` still deletes that record once the queue's last
  recorded consumer is gone.
- `submit(long, Runnable)`, which shipped in 0.34.0 and which neither source calls, keeps its 0.34.0 contract. It drops
  what it queued before a shutdown. On the client's own `AutorecoveringChannel` over a `RecoveryAwareChannelN`, the
  worker's shutdown listener reads the last tag the closed channel issued, and `submit` drops a callback whose tag is
  at or below it, also one that reaches the worker after the recovery. The replacement numbers its deliveries after
  that tag, so none of its deliveries is dropped. On any other channel it can't tell a late callback from the closed
  channel, so it starts one.
- Code that calls `discardOnRecovery(Channel)` compiles and links unchanged. It now drops deliveries on every shutdown
  of any channel, which is what the upgrade guide for 0.35.0 says.
- `RabbitMqCloudEventSourceCancelOnChannelShutdownTest`, `RabbitMqCloudEventSourceRegisteredAgainTest` and their
  domain twins run the shutdown, a recovery and a late `handleShutdownSignal` on a fake channel behind a `Proxy`
  wrapper. `RabbitMqCloudEventSourceWrappedConnectionRecoveryTest` and its domain twin close the connections of a
  RabbitMQ 4.1 broker under a `Proxy` over a real `AutorecoveringConnection`, with a quorum queue, topology recovery
  on and a topology recovery slower than the poll. Over a proxy that isn't `Recoverable` they check for one recovery,
  no 530, every later message received and none left unacknowledged. Over one that is, they check that the source
  calls `basicConsume` nowhere between the start of the recovery and its end, and that the queue drains.
  `RabbitMqConsumerRecoveryTest` checks that a consumer a `basicConsume` returns after a shutdown is gone from the
  client's records when topology recovery copies them, and `RabbitMqDeliveryWorkerTagCutoffTest` checks the tag
  cutoff of `submit(long, Runnable)` on a real `AutorecoveringChannel`. `RabbitMqCloudEventSourceSharedConnectionRecoveryTest`
  keeps one source's `basicConsume` blocked across a recovery of a RabbitMQ 4.1 connection with quorum queues, and
  checks that a second source on the same connection receives a message within 25 seconds. With two sources whose
  `basicConsume` is blocked behind a wrapper on one connection, it checks that the recovery takes less than 8 seconds.
  `RabbitMqCloudEventSourceUnrecordedConsumerTest` checks that the client records no consumer of a source on its own
  `AutorecoveringChannel`, before or after a recovery, and that the source consumes again afterwards and stays open.
