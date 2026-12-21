# 153. A RabbitMQ source registers a new consumer when a recovery leaves it without one

Date: 2026-10-25

## Status

Accepted. Resolves [#1066](https://github.com/johanhaleby/occurrent/issues/1066),
[#1106](https://github.com/johanhaleby/occurrent/issues/1106),
[#1112](https://github.com/johanhaleby/occurrent/issues/1112),
[#1094](https://github.com/johanhaleby/occurrent/issues/1094) and
[#1287](https://github.com/johanhaleby/occurrent/issues/1287), and takes the two RabbitMQ points of
[#1107](https://github.com/johanhaleby/occurrent/issues/1107) that are about a negative acknowledgement and a stopped source. Applies to
`RabbitMqCloudEventSource`, `RabbitMqDomainEventSource` and `RabbitMqCloudEventSink`. Amends
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md) on consumer registration
after recovery and on which connection closes stop the source.

## Context

ADR 133 records that a RabbitMQ source keeps its channel when the connection under it drops, and that it consumes
again after the recovery only if topology recovery registers the consumer on the recovered channel. A
`ConnectionFactory` has that on by default. With it turned off the source stops consuming for good, and ADR 133
records that.

It is a limit the source can remove. The source holds the tag of its consumer, and its poll starts a consumer only
while it holds none. After a recovery without topology recovery the tag names a consumer that no longer exists, so the
poll never starts another. Nothing else was wrong with that source.

I checked the order of a recovery in amqp-client 5.36.0 and in 5.37.0, the version the project builds with, and
against a broker. The client calls these in turn:

1. `handleRecoveryStarted` on the connection's recovery listeners.
2. The recovery of each channel, which calls the channel's own `handleRecovery`.
3. The recovery of the topology, if it is turned on, which registers each consumer again under its old tag and then
   calls `consumerRecovered(oldTag, newTag)`.
4. `handleRecovery` on the connection's recovery listeners.

So a channel's recovery listener runs before the consumer is registered again and can't tell the two cases apart. The
connection's `handleRecovery` runs after, and it is the first place where a consumer that is still missing is
missing for good.

Step 3 copies the client's records of the connection's consumers before it registers any of them again. A consumer
the source cancels after that copy is registered again, under the tag it was recorded with. A consumer the source
registers after step 1 has a tag the source didn't hold when the recovery started, so step 4 can't tell whether that
consumer survived.

In amqp-client 5.37.0, `AutorecoveringChannel.basicConsume` reads the current delegate and adds a consumer record
after the delegate returns. If the poll calls it after the client swaps the delegate in step 2, the client can
include that registration in the copy it takes in step 3. `RecordedConsumer.recover()` sends the recorded tag to
the current delegate, even when the poll already installed it there. A quorum queue can respond by closing the
connection with 530.
[Issue #1354](https://github.com/johanhaleby/occurrent/issues/1354) describes that race.

Reviewing the failure paths of the same classes for 0.35.0 turned up five more defects of the same kind, where the
source believes something that stopped being true.

- **A failed cancel leaves the tag.** `basicCancel` throws `IOException` with "Unknown consumerTag" for a tag the
  channel doesn't have, and the source kept the tag, so it believed it was consuming. After a recovery that left the
  tag stale this was the second way to the same stuck source.
- **A second nack closes the channel.** A nack is a negative acknowledgement with requeue. `releaseHeldDeferredDelivery` put a tag back in its queue when the release
  threw anything. `ChannelN.basicNack` sends the frame and then calls the application's `MetricsCollector`, so a
  collector that throws makes the release fail after the nack was sent. The next poll nacked the tag again, and the
  broker closed the channel with `406 PRECONDITION_FAILED` on RabbitMQ 4.1. I ran this against the Testcontainers
  image of that version.
- **A cleanup replaces the failure.** `close()`, `stopPermanently()` and `build()` ran their cleanup steps from a
  `finally`, and a step that threw replaced the exception already leaving. Java discards the replaced one.
- **The close deadline overflows.** `close()` read `closeTimeout.toNanos()` first, and `Duration.toNanos()` throws
  `ArithmeticException` beyond about 292 years. The builder refuses only a negative timeout, so `close()` failed
  before it cancelled the consumer.
- **A publisher keeps a closed channel.** A repair of `RabbitMqConfirmPublisher` that failed to open a new channel
  left the closed one in place, and every later publish failed on it, also after the connection was back.

## Decision

1. **A source registers a new consumer after recovery if the client didn't restore it.** `RabbitMqConsumerRecovery` adds a
   connection-level `RecoveryListener` and a `ConsumerRecoveryListener` when the source starts on the Java client's
   own `AutorecoveringConnection`. It takes the tag the source holds when the recovery starts. If the client reports
   that consumer as registered again, the source holds the tag the client reports. If the connection's `handleRecovery`
   runs without that report, the source clears the tag, logs it at `info`, and the poll registers a new consumer on its
   next tick. The listeners come off when the source closes, stops for good or fails to build.
2. **Automatic recovery requires passing the Java client's own `AutorecoveringConnection` directly to the builder.**
   `Channel.getConnection()` on an `AutorecoveringChannel` returns the plain connection underneath it. For a wrapped
   connection, if the connection or its channel implements `Recoverable`, the builder closes the channel and throws
   `IllegalArgumentException` before declaring topology, installing listeners or consuming.

   A wrapper that exposes only `Connection` and supplies wrappers that expose only `Channel` passes the check
   even when the client underneath recovers. The source starts without consumer recovery listeners.

   With topology recovery off, the client reopens the channel without its consumer, and the source stops consuming
   after a recovery. With topology recovery on, the client can replay a consumer tag the recovered channel already
   accepted. RabbitMQ can close the shared connection with 530 and disconnect every consumer on it.
3. **The poll starts registrations and cancels between recoveries.** `RabbitMqConsumerRecovery` counts each
   recovery that starts and each that ends. A consumer the source no longer wants is retired, which means the source
   stops holding its tag and keeps it for the next cancel. When the client reports a retired consumer registered
   again, the new tag replaces the old one, and the next poll cancels it. A consumer the poll registered while a
   recovery started is retired the same way instead of held. When a recovery ends without the client having
   registered the consumer again, the source retires its tag, and the cancel removes the client's record of that
   consumer before the poll registers a new one. The recovery callbacks take only a short lock of their own and never
   wait for the poll's blocking calls. The source keeps its tag in an `AtomicReference`, and the callbacks compare a
   reported tag with it by value and write it by compare-and-set, so a report about another source's consumer on the
   same connection doesn't match it. A tag the client decodes from a frame can equal the one the source holds
   without being the same `String`. A consumer the broker cancels, for example because its queue was deleted, is
   retired too, since the client keeps its record and a recovery with topology recovery on would register it again.

   On the client's own recovering connection and channel, the source calls `basicConsume` on a captured delegate.
   When the call returns, the source adds a `RecordedConsumer` to the connection's consumer map with that delegate
   and the original delivery callback. Replay uses that record to send the same tag and callback to a replacement
   delegate. When the current delegate already accepted the tag, replay returns the tag without sending another
   request. The client then reports recovery through its usual consumer listener.

   Each replay sends the tag at most once to a delegate. If the attempt fails with no confirmed reply, the source
   can retire the tag and cancel it after the client finishes recovery. Cancelling removes the record through the
   wrapper's `basicCancel`. Closing the source removes its records before closing the channel, including records
   for retired consumers, since the wrapper didn't add those tags to its close list.
4. **A cancel forgets a consumer only when the client no longer has it.** A cancel that returns, or fails with a
   `ShutdownSignalException`, with an `IOException` that wraps one, or with the `IOException` "Unknown consumerTag",
   means the channel has no such consumer or no longer works. Any other failure says nothing about the consumer. A
   `ChannelContinuationTimeoutException` means the reply didn't come, and an `IOException` from an application's
   `TrafficListener`, or NIO's "Frame enqueuing failed", can come before the frame was written. In those cases the consumer may still exist, so the next poll cancels it again and registers no new one
   until a cancel shows the consumer is gone. A cancel that a recovery overlapped is made again after the recovery.
5. **A release that may have sent its nack stops the source, unless the connection dropped.** The release puts a tag
   back only for a `ShutdownSignalException` on a channel the connection is going to recover. `AMQChannel.transmit`
   throws it when the channel is closed, before it writes anything, and the next poll releases the tag again. A channel
   the broker closed on its own, for example with `406 PRECONDITION_FAILED`, and a channel on a connection without
   automatic recovery never reopen, so the poll stops the source instead of trying again on every poll. Closing the
   channel already put the delivery back on the queue. Any other failure can come from the application's
   `TrafficListener`, which `AMQChannel.quiescingTransmit` calls before it writes the frame, or from its
   `MetricsCollector`, which `ChannelN.basicNack` calls after. A collector written in Kotlin can throw a checked
   `IOException` there, and `RabbitMqDeliveryFailureAction` wraps it in a `RabbitMqSourceException` like any other
   `IOException`, so neither that nor an `Error` shows that the nack wasn't sent. A second nack makes the broker close
   the channel, and no nack leaves the delivery unanswered, so at the default `prefetchCount` of one the broker sends
   nothing further. The poll logs the failure at `error` and stops the source, and the channel close requeues the
   delivery without a second nack. The stop takes no new work into the worker from the start, as `close()` does, so a
   delivery the client dispatches after the channel close starts no handler.

   A socket write that fails also throws an `IOException`. At the throw the source can't tell it from a collector that
   threw, but a poll interval later it can. In amqp-client 5.37.0 a failed flush of the socket on an
   `AutorecoveringConnection` starts a thread that shuts the connection down, then rethrows. The channel closes within
   milliseconds with a reason the connection recovers from, and the broker puts every unacknowledged delivery on that
   connection back on the queue. A write that fails before the flush, while the frame is copied into the socket's
   buffer, starts no such thread. A collector that threw leaves the channel open, and so does NIO's "Frame enqueuing
   failed" on a connection a memory alarm has blocked.

   The source counts each connection drop that can start recovery. The client adds the channel shutdown listener to
   each replacement channel. The count moves when a connection drops. The client's recovery outcome determines
   separately whether the source stops.

   The source reads the count after a delivery arrives and before its ack or nack. Each release of held deliveries reads
   it after it takes its snapshot of the held tags, so every tag it finds arrived before the read. The failed deliveries
   are released after the deferred ones, with a snapshot and a read of their own, so a drop counted while a deferred
   delivery was released can't explain a failure for a failed delivery that arrived after that drop. After an
   `IOException` on a recovering connection the release doesn't put the tag back and doesn't stop the source yet. The
   first poll at least a poll interval after the oldest unresolved failure keeps the source when the count has moved
   since the highest read before a failure's call, since that drop came after every one of those deliveries and put them
   back on the queue. Otherwise it stops the source as above. A later failure with the same read doesn't put that poll
   off, and the source never sends a second nack. A later failure with a higher read starts the interval again, since
   the drop counted in between put every earlier delivery back on the queue. A delivery waits up to about two poll
   intervals for an answer, since the failure can come just after a poll.

   A connection that closes more than a poll interval after the failed write, because the thread that shuts it down
   starts late, say, stops the source as well, and the source doesn't consume again. Nothing is lost, since the stop
   closes the channel and that puts the delivery back on the queue.

   A count of recovery starts and ends would misjudge two cases. A whole recovery can finish between the failure and a
   read taken after it, and a failure on a channel a recovery has already reopened is followed by the end of that
   recovery, which is no drop.

   An acknowledgement that fails with an `IOException` on a recovering connection is judged the same way, and so is
   the acknowledgement or nack of a park. In 0.34.0 the source kept running after one. When the frame never went out
   and the connection stayed up, the delivery sat unanswered on a live consumer, and at the default `prefetchCount` of
   one that consumer got nothing further.

   The same listener stops the source on its next poll after a close that no recovery reopens. The broker closes the
   channel after a delivery outlived `consumer_timeout`, say. Without the stop, a source with nothing held would
   consume nothing and log nothing. The stop is logged at `warn` when the application closed the channel or its
   connection, and at `error` otherwise.

   A channel close by itself is final. A connection without automatic recovery also leaves its channel closed.
   On an automatically recovering connection, the source waits for the client's recovery attempt to end before
   checking whether it still has a closed channel.

   If both wrappers hide `Recoverable`, the source can still follow the client's close decision when it receives the
   client's shutdown signal. It has no consumer recovery listeners in that setup, as described in decision 2.

6. **A failure after a permanent stop doesn't stop the source again.** It is logged at `debug` when the handler was
   interrupted or `close()` has stopped waiting for it, and at `warn` otherwise, since nothing else reports an
   `Error`, a checked exception thrown from Kotlin or a failed acknowledgement then. An interrupt is passed on to the
   thread.
7. **A cleanup step never replaces the failure that is leaving, and a failed step skips none of the others.**
   `close()`, `stopPermanently()` and a failed `build()` run each step through `RabbitMqTeardown`, so a recovery
   listener whose removal throws no longer skips the consumer cancel, the wait for a running handler, the fence on
   acknowledgements or the interrupt before the channel closes. `RabbitMqDeliveryWorker.stop` waits for a running
   handler even when that removal throws, and throws once the wait is over. `RabbitMqTeardown` adds a failure from a
   later step to the one already leaving as suppressed, or throws the first failed step when nothing was leaving. A
   failure that is the leaving one, or one of its causes, isn't added, since `addSuppressed` refuses it. A checked
   exception that a step written in Kotlin throws counts as a failed step too. After a step throws an
   `InterruptedException`, `RabbitMqTeardown` sets the interrupt status of the thread again before the next step
   runs.
8. **A close timeout longer than about 146 years counts as that long.** The deadline is `System.nanoTime()` plus the
   timeout, and half the longest span a nano time difference can express is the longest timeout that can't make the
   comparison wrong. The builder keeps accepting what it accepted, since refusing a value that worked until `close()`
   changes a contract released in 0.34.0.
9. **A publish replaces a closed channel first.** `RabbitMqConfirmPublisher` checks `isOpen()` under its lock before
   it sends and retires the channel if it is closed, so a repair that failed once is made on the next publish. After
   `close()` a publish fails instead, so it opens no channel that nothing would close.
10. **Two log lines claim what the code did.** The park line says a copy was parked and the acknowledgement for the
    original was sent, and the failure line says a negative acknowledgement was sent. After a recovery the client
    ignores an acknowledgement for a tag from before it, and neither line claims more than that.

### The client's connection recovery decision

The RabbitMQ client evaluates the condition set on its connection factory. A source keeps its channel while the
client decides and while recovery is running. The poll stops the source if the client finishes and the same
connection close still applies to its channel.

In amqp-client 5.37.0, the underlying connection runs its shutdown listeners before its
`RecoveryCanBeginListener` callbacks. The source registers a callback when either its channel or its connection
reports the close. The client's callback comes first and runs any recovery before returning. The shutdown signal
names the underlying connection. Decorators must forward shutdown listeners and the client's shutdown signals for
close detection. That gives the source the client's close decision. Consumer recovery requires the direct
`AutorecoveringConnection` described in decision 2.

Closing the underlying connection can start a recovery even when the signal says the application started the close.
Calling `close()` or `abort()` on the outer connection leaves the channel closed even when the predicate accepts.
The same callback covers both cases. Calling the predicate from the source could spend the only recovery a
stateful predicate allows before the client asks it.

With NIO, the broker can close the channel before `NioLoop` submits the connection shutdown task. If the executor
rejects the task, the client closes the socket and never calls the connection shutdown or recovery listeners. The
source then keeps reporting `AWAITING_SHUTDOWN` while its channel stays closed.

A queued task can also leave the source waiting. The connection shutdown listener runs before the client starts
recovery, so `status()` can report `OPEN` once the listener runs, however long that recovery takes. Registering a
listener on an already closed delegate can call it immediately, so that call does not count as a notification.

Both builders take a connection the application has already opened. Source health reflects the shutdown and recovery
information the client exposes. In amqp-client 5.37.0, `ConsumerWorkService` can leave delivery callbacks queued on
an open channel when the shared executor rejects a worker's next task. A rejected NIO shutdown task after an I/O
error or a missed heartbeat can also leave the channel open because the client has yet to record the close.

The Spring Boot source health indicator reports `UP` when the source is `OPEN` and the connection still reports itself
open, even if delivery has stalled. It reports `DOWN` while the source is `AWAITING_SHUTDOWN`.
The [upgrade guide](../../migration/upgrading-to-0.35.0.md#stalled-rabbitmq-delivery) covers the queue and executor
checks and when to recreate the connection and sources for both states.

Every executor the application supplies to the client must accept tasks while the connection is in use. This includes
the shared consumer executor, shutdown executor, the NIO I/O and connection shutdown executors, topology recovery
executor, heartbeat executor, and any Netty event loop. Use the client's defaults unless you need your own executors.

## Consequences

A source on the Java client's own `AutorecoveringConnection` consumes again after a recovery with topology recovery
turned off. RabbitMQ requeues the delivery that was in flight, and the new consumer receives it with the same
at-least-once delivery as with topology recovery.

On that connection with topology recovery on, the source keeps a consumer the client recovered unless the poll has
retired it. The tests check that the broker shows exactly one consumer after recovery and any replacement registration.

The source relies on three details in amqp-client 5.37.0. `getRecordedConsumers()` returns the live map,
`AutorecoveringConnection` calls the record's `recover()` during topology replay, and the connection notifies
`ConsumerRecoveryListener` after that call returns. The broker tests exercise both topology settings and the
registration that reaches the recovered channel during replay.

The poll waits out a recovery before it registers or cancels a consumer. A source paused while a recovery runs keeps
the consumer the recovery registers again until its first poll after the recovery, and a source that should resume
during one starts consuming on that poll. The poll doesn't hold a lock while it registers. When the connection drops,
the client can fail to tell the `basicConsume` call that is waiting for its reply, and the call then waits for the
RPC timeout, ten minutes by default and forever with none. A recovery that needed the lock would wait just as long,
and so would every other channel on the connection.

The source relies on the client calling the connection's `handleRecovery`. The client calls its recovery listeners
one after another, and one that throws from `handleTopologyRecoveryStarted` or `handleRecovery` keeps the client from
calling `handleRecovery` on the listeners after it. The source then
neither registers nor cancels a consumer until the next recovery ends. It can't tell such a recovery from one that is
still waiting for the broker, and ending the wait on a timer could register a consumer next to one the recovery
registers again. So it logs at `warn` once the channel has been open for a minute during a recovery that hasn't ended.

A cancel that keeps failing in a way that says nothing about the consumer, such as a `TrafficListener` that throws on
every frame, keeps the source from registering a new consumer for as long as it fails. Registering one anyway could
leave two consumers on the queue. The poll still releases a held delivery while the cancel fails.

Nothing persisted changes. No event, checkpoint, header or message body is written differently.

## Alternatives considered

**Register on the delegate without recording the consumer.** Topology replay then has no callback to install on
the replacement channel. A handler still settling a delivery from the old channel can hold up the poll that would
register a new consumer. A topology replay can already receive the requeued delivery while that handler runs.

For a wrapped connection, the channel's recovery listener runs before the client restores queues. If a poll starts
consuming at that point, it can get `404 NOT_FOUND`. That closes the channel and the source stops. The channel
listener gives the source no way to tell when the client finishes restoring queues.

**Remove the wrapper's record after the registration returns.** The client may have copied the record before the
poll gets control back, so topology replay can still send the duplicate registration.

**Ask the broker for the consumer count after each recovery.** A passive `queueDeclare` returns the number of
consumers on the queue, including other applications' consumers on the same queue, so a source can't tell its own from
them. The listener says which consumer was registered again.

**Cancel the old tag after a recovery and register a new consumer every time.** `basicCancel` of the old tag fails
with "Unknown consumerTag" without topology recovery and works with it, which would tell the cases apart using only
public API. With topology recovery on it cancels a consumer the client registered and registers another, so every
recovery restarts consumption. I didn't measure how long that takes.

**A builder option for topology recovery.** The source could be told how its connection was configured. The
`Connection` doesn't expose that, only the `ConnectionFactory` does, and a setting that has to match another one
will be wrong in some deployment.

**Stop the source when the tag is stale.** Closing the channel takes it out of the connection's recovery for good, as
ADR 133 explains for #1060, and the source would never consume again.

**Close only the channel after a release that may have sent its nack, and open a new one.** It keeps the source
consuming, but a new channel numbers its delivery tags from 1 again. A handler still finishing a delivery from the old
channel would acknowledge a different message on the new one under the same number, and that message is lost. Every
acknowledgement, park and held tag would need to check which channel it belongs to.

**Refuse a close timeout beyond what a nano time can express in the builder.** It turns a value that closed cleanly
into an error at startup. The saturating timeout closes the same way for every value.
