# 195. A RabbitMQ source drops what a channel sent once that channel shuts down

Date: 2026-12-11

## Status

Accepted. Part of [#1635](https://github.com/johanhaleby/occurrent/issues/1635), for 0.35.0. Supersedes the passage
"A connection recovery drops what the dead channel left waiting" in the 2026-09-15 amendment of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md).

**Scope.** `RabbitMqDeliveryWorker`, `RabbitMqCloudEventSource` and `RabbitMqDomainEventSource`.

## Context

ADR 133 had the worker drop a delivery from a dead channel once an automatic recovery of the consume channel started.
`discardOnRecovery(Channel)` did that, and only for the client's own `AutorecoveringChannel` over a
`RecoveryAwareChannelN`. For any other channel it dropped nothing.

In 0.34.0 a source acknowledged or returned every delivery as soon as its handler finished. In 0.35.0 it keeps a
failed delivery unacknowledged at the head of the worker, and every delivery after it waits behind it (#1648). When the channel shuts down, RabbitMQ puts all of them back on the queue and can hand them to another
consumer. A waiting delivery the worker then starts gets handled twice, once here and once by that other consumer.
So the worker has to drop what a channel sent as soon as that channel shuts down, on every channel type, and not only
when a recovery starts.

The hard part is telling which channel a delivery came from. When a connection drops, the client (amqp-client 5.37.0)
runs each channel's shutdown listeners after it has queued the consumer's `handleShutdownSignal`, and it calls the
consumer with the deliveries it had already buffered before that signal. So a delivery from the closed channel can reach the consumer after the
worker's shutdown listener has run. A worker that counts a delivery toward whatever channel is open when the callback
reaches it counts that late delivery toward the next channel and starts it.

## Decision

The worker tracks each channel instance, from when it opens until it shuts down, and starts a delivery only while the
instance that sent it is still open.

1. `discardOnShutdown(Channel)` adds a shutdown listener to the consume channel. Each shutdown ends the current
   instance. The listener drops the deliveries of that instance still waiting for the worker, and the worker drops the
   held head and every delivery behind it before its next attempt.
2. A source asks the worker for a new `Intake` through `intake(Channel)` for every consumer it registers, and hands
   that intake every delivery the consumer gets. The consumer's `handleShutdownSignal` calls
   `Intake.channelShutDown()`.
3. On any channel but the client's own `AutorecoveringChannel`, an intake counts a delivery toward the instance its
   consumer is called back from. That is the instance the consumer was registered on, or the next one after each
   `handleShutdownSignal`. The client calls `handleShutdownSignal` after the last delivery the closed channel sent, so
   a late callback still counts toward the closed instance and is dropped.
4. On the client's own `AutorecoveringChannel` over a `RecoveryAwareChannelN`, delivery tags decide instead. The
   channel that replaces a closed one numbers its deliveries after every tag the closed one issued, so the shutdown
   listener reads that last tag off the closed channel. A delivery at or below it is dropped, and one above it counts
   toward the instance that is open when it arrives. The client registers the same consumer again on the replacement,
   and it may call that consumer back from both channels at the same time, so the order of the callbacks can't tell
   the two apart there.
5. `discardOnRecovery(Channel)` shipped in 0.34.0. It stays as a deprecated method that calls
   `discardOnShutdown(Channel)`.

A handler already running when its channel shuts down still finishes. The client sends nothing for its acknowledgement
on the recovered channel, and RabbitMQ delivers the message again, as before this decision.

## Consequences

- A delivery from a closed channel is never handed to the model or feed, on any channel type and however late the
  client calls it back.
- On a channel other than the client's `AutorecoveringChannel` that registers the same consumer again after a
  recovery, the replacement can deliver to that consumer before the closed channel's `handleShutdownSignal` reaches
  it. Such a delivery is dropped as well, and it stays unacknowledged on the
  replacement until that channel closes. The source then holds back its handling rather than running it twice.
- `submit(long, Runnable)`, which shipped in 0.34.0 and which neither source calls, has no consumer behind it. It still
  counts a delivery toward the instance open when it reaches the worker, so on any channel but the client's
  `AutorecoveringChannel` it starts a late delivery from a closed channel.
- Code that calls `discardOnRecovery(Channel)` compiles and links unchanged. It now drops deliveries on every shutdown
  of any channel, which is what the upgrade guide for 0.35.0 says.
- `RabbitMqCloudEventSourceChannelShutdownTest` and `RabbitMqDomainEventSourceChannelShutdownTest` run the shutdown
  listener on a mocked channel, call the consumer back with a delivery afterwards, and assert the handler never sees
  it. `RabbitMqDeliveryWorkerHeldHeadTest` checks that an intake starts the next channel's delivery once its consumer
  got `handleShutdownSignal`.
