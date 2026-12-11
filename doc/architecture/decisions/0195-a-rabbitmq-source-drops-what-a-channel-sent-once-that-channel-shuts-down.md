# 195. A RabbitMQ source drops what a channel sent once that channel shuts down

Date: 2026-12-11

## Status

Accepted. Part of [#1635](https://github.com/johanhaleby/occurrent/issues/1635), for 0.35.0. Supersedes the passage
"A connection recovery drops what the dead channel left waiting" in the 2026-09-15 amendment of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md). Supersedes points 1 to 3
of the decision in [ADR 153](0153-a-rabbitmq-source-registers-a-new-consumer-when-a-recovery-leaves-it-without-one.md)
where they keep a consumer across a recovery, and its consequences about topology recovery and
`ConsumerRecoveryListener`.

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

Every consumer a source registers hears from one channel instance only.

1. **The shutdown listener cancels the consumers.** The source's shutdown listener on the consume channel calls
   `basicCancel` for the consumer it holds and every consumer it retired, before a recovery starts.
   `AutorecoveringChannel.basicCancel` deletes the client's record of the consumer before it sends anything, so the
   cancel fails on the closed channel and the recovery still doesn't register the consumer again. The source logs the
   failure at `debug`.
2. **The source registers a new consumer.** Once the channel is open again and the worker is idle, the poll registers
   a new consumer with a new `Intake`, the same way it does after a recovery with topology recovery off. On the
   client's own `AutorecoveringConnection` the poll waits for the recovery to end first. A consumer whose
   `basicConsume` a shutdown overlapped is cancelled as soon as the call returns, and the poll registers another.
3. **A shutdown ends every intake of its channel.** `intake(Channel)` hands out intakes that share one flag per
   channel instance, and the worker's shutdown listener sets it. An ended intake drops every delivery it gets, however
   late the client calls it, and so does the worker for each delivery it holds or has queued from that channel. A
   delivery tag or the order of the callbacks no longer decides anything.
4. **A consumer registered twice stops the source.** A second `handleConsumeOk` on one consumer object means a
   wrapper dropped the cancel and the recovery registered the consumer again. The next poll logs that at `error` and
   stops the source, and closing the channel puts every delivery it had not acknowledged back on the queue.
5. **`discardOnRecovery(Channel)` stays.** It shipped in 0.34.0, and it stays as a deprecated method that calls
   `discardOnShutdown(Channel)`.

A handler already running when its channel shuts down still finishes. The client sends nothing for its acknowledgement
on the recovered channel, and RabbitMQ delivers the message again, as before this decision.

`RabbitMqConsumerRecovery`, `RabbitMqTeardown` and `RabbitMqSourceListenerCalls` move to
`org.occurrent.broker.rabbitmq.blocking.internal`. None of them shipped in 0.34.0.

## Consequences

- A delivery from a closed channel is never handed to the model or feed, on any channel type and however late the
  client calls it back.
- With topology recovery on, the source no longer keeps the consumer the client registered again. Each recovery
  cancels the old consumer and the poll registers a new one, so the queue gets one consumer either way. The source no
  longer uses `ConsumerRecoveryListener`, which the client marks as not part of its public API.
- While a handler is blocked across a recovery, the source registers no consumer until the handler returns, since the
  worker isn't idle. With topology recovery on the client used to give the consumer it registered again a new
  `prefetchCount` of deliveries. They now stay on the queue, where another consumer can take them.
- On a `Connection` that wraps the client's own, the source can't see a recovery, so it registers a new consumer as
  soon as the channel is open. With topology recovery on, that can come while the client registers its recorded
  consumers, and the client can then register the new consumer a second time under its tag. RabbitMQ closes the
  connection with a 530, a second recovery follows, and no event is lost. That is the same race ADR 153 accepts and
  [#1354](https://github.com/johanhaleby/occurrent/issues/1354) tracks. With topology recovery off, such a source
  now consumes again after a recovery, where it used to stop.
- A `Channel` wrapper that drops `basicCancel` stops the source after its first recovery with topology recovery on.
  The source can't keep apart the deliveries of a consumer that hears from two channels.
- `basicCancel` on an `AutorecoveringChannel` also deletes the record of an auto-delete queue once its last recorded
  consumer is gone. The sources declare a durable queue that isn't auto-delete, so this only matters for a queue
  declared auto-delete through the same connection.
- `submit(long, Runnable)`, which shipped in 0.34.0 and which neither source calls, has no consumer behind it. It drops
  what it queued before a shutdown, and it can't tell a late callback from the closed channel, so it starts one.
- Code that calls `discardOnRecovery(Channel)` compiles and links unchanged. It now drops deliveries on every shutdown
  of any channel, which is what the upgrade guide for 0.35.0 says.
- `RabbitMqCloudEventSourceCancelOnChannelShutdownTest`, `RabbitMqCloudEventSourceRegisteredAgainTest` and their
  domain twins run the shutdown, a recovery and a late `handleShutdownSignal` on a fake channel behind a `Proxy`
  wrapper. `RabbitMqCloudEventSourceWrappedConnectionRecoveryTest` and its domain twin close the connections of a
  RabbitMQ 4.1 broker under a `Proxy` over a real `AutorecoveringConnection` with a quorum queue, and check that the
  old consumer is gone from the client's records when the recovery starts and that the queue drains.
