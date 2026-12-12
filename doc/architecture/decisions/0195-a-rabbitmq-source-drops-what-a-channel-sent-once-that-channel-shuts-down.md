# 195. A RabbitMQ source drops what a channel sent once that channel shuts down

Date: 2026-12-11

## Status

Accepted. Part of [#1635](https://github.com/johanhaleby/occurrent/issues/1635), for 0.35.0. Supersedes the passage
"A connection recovery drops what the dead channel left waiting" in the 2026-09-15 amendment of
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md). The recovery of the
source's consumer stays as
[ADR 153](0153-a-rabbitmq-source-registers-a-new-consumer-when-a-recovery-leaves-it-without-one.md) decided it. A later
pull request for 0.35.0 adds that recovery to a `Connection` that wraps the client's own and is `Recoverable`. Point 9
replaces what point 4 of ADR 153 said about a cancel whose reply timed out.

**Scope.** `RabbitMqCloudEventSource` and `RabbitMqDomainEventSource`, the worker they run their deliveries on, and
the consumer that `RabbitMqConsumerRecovery` gives them. The public `RabbitMqDeliveryWorker` keeps its 0.34.0
methods.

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

`handleDelivery` names no channel. When a connection drops, the client (amqp-client 5.37.0) runs each channel's
shutdown listeners after it has queued the consumer's `handleShutdownSignal`, and it calls the consumer with the
deliveries it had already buffered before that signal. So a delivery from the closed channel can reach the consumer
after the worker's shutdown listener has run. With topology recovery on, the client also registers the same consumer
object again on the channel that replaces the closed one.

I checked that the client runs the channel shutdown listeners before a recovery starts, both when the connection
drops and when the broker closes it. `ChannelManager.handleSignal` calls each channel's listeners on the thread that
shuts the connection down, and the recovery starts later on that thread, from `doFinalShutdown`.

An earlier version of this decision gave the source a new consumer for every channel instance of the client's own
`AutorecoveringConnection`. It registered the consumer on the channel underneath, `getDelegate()`, so the client kept
no record of it. It cancelled that consumer at every shutdown and registered a new one after every recovery. Without
that record the client dropped its record of an auto-delete queue when the application's own consumer on the queue
was cancelled. After the next drop of the connection the broker deleted the queue, the recovery didn't declare it,
and the source stopped with `404 NOT_FOUND`. Keeping the client's records up from the source needed a registry of
the sources on each connection and a `QueueRecoveryListener`, and every fix to those found another way to lose a
queue or stop a source. The worker already drops a late delivery from a closed `AutorecoveringChannel` by its tag, so
the source doesn't need a consumer per channel instance to tell a late delivery apart there.

## Decision

1. **A shutdown drops what the closed channel sent that waits or is held.** The worker's shutdown listener on the
   consume channel marks every delivery the worker holds or has queued from that channel, and the worker drops a
   marked delivery before it starts it. RabbitMQ has already put it back on the queue.
2. **The client's own `AutorecoveringChannel` drops a late delivery by its tag.** The shutdown listener reads the last
   delivery tag the closed channel issued, and the worker drops a delivery the client calls back later with a tag at
   or below it. The replacement numbers its deliveries after that tag, so none of its deliveries is dropped. On any
   other channel the worker can't tell a late delivery from the closed channel from one the recovered channel sent,
   and handles it.
3. **The source keeps its consumer across a recovery, as 0.34.0 did.** It registers the consumer on the channel it
   was built with, and the client keeps a record of it. With topology recovery on, the client registers that consumer
   again on the recovered channel, and a second `handleConsumeOk` doesn't stop the source. The consumer's intake,
   `intake(Channel)`, lasts across shutdowns.
4. **`RabbitMqConsumerRecovery` decides when the consumer is registered again, as ADR 153 says.** Its listeners,
   its count of recoveries and its checks are the ones ADR 153 describes, and it follows only the client's own
   `AutorecoveringConnection`. With topology recovery off, the source registers a new consumer on its first poll after
   the recovery.
5. **The poll registers a new consumer only once the old one has handed over every delivery.** When the source's
   own cancel of its consumer returns on the client's own `AutorecoveringChannel`, the worker reads the last delivery
   tag the channel issued. The broker sends every delivery for the consumer before its reply to the cancel, so the
   poll registers no new consumer until the worker was handed a delivery with that tag, or a shutdown of the channel
   recorded a tag at or above it. On any other channel the worker has no tag to read. It counts one registration for
   the source's `basicConsume` and one for every later `handleConsumeOk`, and waits until `handleCancelOk`,
   `handleCancel` or `handleShutdownSignal` has ended them all, or the channel open at the cancel shuts down. The poll
   also waits until the worker has no delivery left. Otherwise the deliveries the old consumer still had would wait in
   memory while the new one got a full `prefetchCount` of its own.
6. **`discardOnRecovery(Channel)` stays.** It shipped in 0.34.0, and it stays as a deprecated method that calls
   `discardOnShutdown(Channel)`.
7. **A broker cancel retires the consumer, and the worker still handles what it handed over.** RabbitMQ 4.3 cancels
   a quorum queue consumer whose delivery outlived `consumer_timeout`, keeps the channel open, and puts the consumer's
   unacknowledged deliveries back on the queue, where another consumer can get them. The broker puts them back before
   the client reads its cancel, so no lock in the source can stop the worker before RabbitMQ can hand them out again.
   `handleCancel` retires the tag when the source holds it, and the next poll cancels it. The worker goes on with the
   delivery it holds and every one behind it. The poll registers a new consumer only once the worker has none left, as
   point 5 says, and RabbitMQ then delivers those messages again. So a message can be handled twice, which
   at-least-once delivery allows, as in 0.34.0.
8. **A stopped worker holds no delivery.** Once the worker thread has exited, the worker drops the delivery held at
   the head and every one waiting behind it. A stopped source that stays in a Spring context keeps none of their
   bodies. A delivery still queued for the worker thread when it stops never starts, and the worker counts it as
   finished, so a stopped worker is idle.
9. **A consumer registration or cancel the broker doesn't answer in time stops the source.** The client gives up
   waiting after the channel's RPC timeout, ten minutes by default, and throws `ChannelContinuationTimeoutException`.
   The client may still take the broker's reply after that. After a `basicConsume` the broker then has a consumer the
   source holds no tag for, and the next poll would register a second one. After a `basicCancel` the client has
   forgotten the consumer while the channel still holds its deliveries, and the next cancel fails with
   `Unknown consumerTag`, so the source can't tell whether the broker still has the consumer. So the source logs an error and stops for good, and closing its channel makes the broker forget every consumer on it and
   put back every delivery it hadn't acknowledged. It does the same on the same poll for any other failure of the call
   that doesn't come from a shutdown of the channel, such as an `IOException` from a `TrafficListener` on the
   connection that throws on the write. The client then still treats that call as the one waiting for a reply, so the
   next call on the channel would wait for a reply that never comes. A broker cancel never waits for the source's
   lock, which the poll holds across its `basicConsume` and `basicCancel`, since it runs on the client's consumer
   thread that every channel on the connection shares. It retires the tag under the lock of
   `RabbitMqConsumerRecovery`, which no call to the broker holds. A broker cancel that comes in before `basicConsume`
   returns, or after it returns and before the source holds the tag, retires the tag that call returns. One section
   under that lock marks the call finished and holds or retires its tag, so the cancel can't come in between them.
10. **A delivery to a consumer the client has no record of stops the source.** A `basicConsume` whose reply came after
    the timeout, or a consumer that topology recovery registered again without telling the client, makes the broker
    deliver to a consumer tag the client doesn't know. The client then shuts down the whole connection with
    `Unsolicited delivery`, which stops every other source on that connection too. So the source sets a default
    consumer on its channel before its first `basicConsume`, and again each time the client recovers the channel. The
    default consumer leaves the delivery unacknowledged, the source stops on its next poll, and closing its channel
    puts the message back on the queue. A `basic.nack` with requeue could hand the message straight back to the same
    unknown consumer. A broker cancel for an unknown consumer tag reaches the default consumer too, which ignores it.
11. **A consumer that topology recovery doesn't report registered again stops the source.** Each source consumes on
    a channel of its own, so every consumer the client records on that channel is the source's, whatever its tag. The
    source reads them from `getRecordedConsumers()`, as the records whose `RecordedConsumer.getChannel()` is its
    channel, each time it decides whether it has a consumer. It doesn't follow the tags `consumerRecovered` reports,
    since amqp-client 5.37.0 moves a record to its new tag before it calls the listeners, stops calling them at the
    first that throws, and calls none for a consumer a `topologyRecoveryFilter` leaves out.

    With topology recovery on, the client registers the source's consumer again during a recovery and calls
    `consumerRecovered` once the broker answered. When the recovery ends and the client records a consumer on the
    source's channel that it didn't report under its current tag, the replayed `basicConsume` may have timed out after
    the broker registered it. The source keeps the tag, logs an error and stops on its next poll instead of registering
    a second consumer, and closing its channel ends the replayed one if the broker has it. From the end of that
    recovery until the stop, the poll neither cancels a retired consumer nor registers a new one, also when the
    recovery ends while a poll runs. The client's `basicCancel` deletes its record of a consumer before it writes the
    cancel, and topology recovery registers only the consumers the client has a record of. So a consumer whose cancel
    was still running when the recovery started doesn't count, and after the recovery the poll lets go of its tag and
    registers a new consumer.

    The client records a new consumer before `basicConsume` returns, so a recovery that starts during the source's
    `basicConsume` can register that consumer again too, and the end of the recovery checks it the same way. When a
    recovery started during the call, the source retires the tag the call returns and every consumer the client
    records on its channel once the call returns. The poll registers no consumer while the client records one on the
    source's channel, and stops the source the same way when it finds one there that the source doesn't hold.

A handler already running when its channel shuts down still finishes. The client sends nothing for its acknowledgement
on the recovered channel, and RabbitMQ delivers the message again, as before this decision. A handler already running
when the broker cancels its consumer finishes too, and the source acknowledges its delivery, which RabbitMQ has already
put back on the queue.

`RabbitMqConsumerRecovery`, `RabbitMqTeardown` and `RabbitMqSourceListenerCalls` move to
`org.occurrent.broker.rabbitmq.blocking.internal`. None of them shipped in 0.34.0. The worker that points 1 to 9
describe is `RabbitMqSourceWorker` in the same package. The public `RabbitMqDeliveryWorker` keeps the methods it had
in 0.34.0, adds `discardOnShutdown(Channel)`, and runs them on a `RabbitMqSourceWorker`.

## Consequences

- A delivery the closed channel sent that waits or is held is never handed to the model or feed, on any channel. A
  late one is dropped on the client's own `AutorecoveringChannel`. On any other channel it's handled, and RabbitMQ
  delivers that message again, so it's handled twice, as in 0.34.0.
- The client's records of the source's consumer and queue are the ones 0.34.0 had. An auto-delete queue stays in the
  recovery while the source consumes it, also after the application's own consumer on it was cancelled, and the
  client drops it once the last consumer it recorded on it is cancelled.
- With topology recovery on, the client gives the consumer it registers again a new `prefetchCount` of deliveries,
  also while a handler is blocked across the recovery. The worker queues them behind the blocked one.
- After a broker cancel on RabbitMQ 4.3, the worker handles the deliveries RabbitMQ put back on the queue, and RabbitMQ
  delivers those messages again, so a message can be handled twice. When the worker acknowledges a delivery the broker
  put back, RabbitMQ closes the channel with `406 PRECONDITION_FAILED`, according to its documentation. I haven't
  checked that on RabbitMQ 4.3. The client recovers a channel only when its connection shuts down, so the source stops
  on its next poll, as it does for any channel closed for good.
- A source that stops for points 9 to 11 stays stopped until the application builds it again, also when the broker
  recovers right after. Point 11 also stops it after a recovery whose replay of the consumer failed outright, and after
  every recovery when a `topologyRecoveryFilter` leaves the source's consumer out or a `ConsumerRecoveryListener` that
  the client calls before the source's throws. It stops it too when the client
  recorded the consumer of the source's `basicConsume` after topology recovery had read its records but before the
  recovery ended, although nothing registered that consumer again.
- When closing the channel fails and the channel isn't shut down, for example because a `TrafficListener` throws on
  the `channel.close`, the source logs at `error`. The broker may then never have been told to close the channel.
  Every delivery the source hadn't acknowledged stays unacknowledged until the connection closes or the broker's
  `consumer_timeout` ends it, and RabbitMQ delivers those messages again after that. They come late but aren't lost,
  and no other source on the connection waits for them.
- On a channel that isn't `Recoverable` but recovers underneath, the source can't set its default consumer again
  after a recovery, so a delivery to an unknown consumer there still shuts down the connection.
- A source that owns its connection and turns the client's topology recovery off could answer every unclear reply in
  points 9 to 11 with `connection.abort()` and register its consumer itself after the recovery. No other source would
  share that connection, and the broker would hold no consumer the source doesn't know about. The same source could
  close that connection on a broker cancel, so the worker drops the deliveries of the cancelled consumer it hasn't
  started, as point 1 says for a shutdown, instead of handling them a second time. That needs a new builder option, so
  it's left for a release after 0.35.0.
- On a channel that isn't the client's own `AutorecoveringChannel` but recovers underneath, the wait in point 5 can end
  after the closed channel's `handleShutdownSignal` and before the recovered consumer's `handleConsumeOk`.
- A `Channel` wrapper that drops `basicCancel` keeps a retired consumer registered, and the source registers no new
  consumer while the client still calls the retired one back.
- On a `Connection` that wraps the client's own, with topology recovery off, the source consumes nothing after a
  recovery, as ADR 153 says. The later pull request for 0.35.0 changes that for a wrapper that is `Recoverable`.
- `submit(long, Runnable)`, which shipped in 0.34.0 and which neither source calls, keeps its 0.34.0 contract. It drops
  what it queued before a shutdown, and on the client's own `AutorecoveringChannel` a late callback with a tag at or
  below the one point 2 reads. On any other channel it can't tell a late callback from the closed channel, so it
  starts one.
- Code that calls `discardOnRecovery(Channel)` compiles and links unchanged. It now drops deliveries on every shutdown
  of any channel, which is what the upgrade guide for 0.35.0 says.
- Tests on a RabbitMQ 4.1 broker with a quorum queue, unless they say otherwise:
  - `RabbitMqCloudEventSourceLateDeliveryAfterRecoveryTest` recovers the client's own connection while the source
    holds a failing delivery and the client still has deliveries from the closed channel to call the consumer back
    with. It checks that every message is handled once and acknowledged, and that the client sends no `basic.nack` or
    `basic.reject`.
  - `RabbitMqCloudEventSourceConsumerRecoveryTest` and its domain twin check that the source keeps the consumer a
    recovery registers again with topology recovery on, and registers a new one with it off.
  - `RabbitMqCloudEventSourceRecoveryWhileHeadIsHeldTest` recovers the connection while the worker holds a delivery
    whose handler keeps failing, and while it holds one whose acknowledgement failed, with topology recovery on and
    off. It checks that every message is handled in the order it was published.
    `RabbitMqCloudEventSourcePauseResumeWhileHeldOnAutoDeleteQueueTest` pauses and resumes the subscription while the
    source holds a failing delivery from a classic auto-delete queue. It checks that the source cancels its consumer
    while paused, has exactly one again after the resume, and handles every message in order.
  - `RabbitMqCloudEventSourceWrappedConnectionRecoveryTest` and its domain twin close the connections under a `Proxy`
    over a real `AutorecoveringConnection`, with topology recovery on and slower than the poll. Over a proxy that isn't
    `Recoverable` they check for one recovery and no `530`. Over one that is, they check that the source calls
    `basicConsume` once and the client registers that consumer again. Both check that the queue drains with nothing
    left unacknowledged.
  - `RabbitMqCloudEventSourceRecoverableWrapperRecoveryTest` keeps a `basicConsume` behind a `Recoverable` wrapper
    blocked across a recovery, and checks that the recovery takes less than 2.5 seconds and the queue drains.
  - `RabbitMqCloudEventSourceBrokerCancelWhileHeldTest` deletes the quorum queue while the source holds a failing
    delivery and 4 more wait behind it, so the broker cancels the consumer on a channel that stays open, and then
    declares the queue again. Deleting the queue deletes its messages too. It checks that all 5 reach the handler in
    order, and that a new consumer handles a message published after the cancel. RabbitMQ 4.1 closes the channel on
    `consumer_timeout`, so the test can't use it.
  - `RabbitMqCloudEventSourcePauseResumeWhileCallbacksQueuedTest` keeps the client's consumer callbacks waiting across
    a pause and a resume, and checks that the source calls `basicConsume` once until they have run.
  - `RabbitMqSourceWorkerRetiredConsumerDeliveriesTest` checks that a delivery queued behind the one being handled when its
    consumer is retired and cancelled is handled once and acknowledged, and that the worker then reads as drained.
  - `RabbitMqCloudEventSourceCallbackOrderTest` and its domain twin hold the client's consumer callbacks on the
    client's own connection. They check that a source whose `handleConsumeOk` a connection loss discarded consumes
    again after a recovery with topology recovery off, and that the deliveries a recovered consumer handed over before
    a stale `handleCancel` from the replaced channel are handled, with one consumer left. They also check that a pause
    and a resume register no second consumer while the cancelled one still has deliveries waiting in the client, and
    that after a broker cancel of the live consumer the held delivery and those behind it are handled, and then a
    message published after the cancel.
  - `RabbitMqCloudEventSourceAutoDeleteQueueRecordTest` checks, on a classic queue, that a recovery doesn't declare an
    auto-delete queue again after its last source stopped. It also checks that a recovery declares it again while a
    source still consumes it, also after another source or the application's own consumer on it was cancelled.
    `RabbitMqCloudEventSourceServerNamedQueueRecoveryTest` checks that a source consumes a server-named classic queue
    under the name a recovery gave it.
  - `RabbitMqCloudEventSourceSharedConnectionRecoveryTest` keeps one source's `basicConsume` blocked across a
    recovery, and checks that a second source on the same connection receives a message within 25 seconds.
  - `RabbitMqCloudEventSourceDeliveryLimitTest` and its domain twin check that a handler failing more often than the
    queue's `x-delivery-limit` still applies the message, and that the broker never delivers it again.
  - Without a broker, `RabbitMqConsumerRecoveryTest` checks the points of ADR 153 that point 4 keeps, and which
    that a cancel of the retired consumers reports each consumer it forgot, and that a broker cancel right after
    `basicConsume` returned retires its tag, for point 9,
    `RabbitMqSourceWorkerHeldHeadTest` checks point 8 by stopping a worker that holds a delivery with 2 waiting behind
    it, and one with deliveries still queued behind a running one, both on a plain stop and after an interrupt,
    `RabbitMqSourceWorkerShutdownDuringScanTest` checks that the worker starts the next delivery when a shutdown
    during its scan drops the one it holds,
    `RabbitMqCloudEventSourceChannelShutdownTest` and its domain twin check points 1 and 2, and
    `RabbitMqCloudEventSourceConsumerKeptOnRecoverableWrapperTest` and its domain twin check that a second
    `handleConsumeOk` keeps the source consuming. `RabbitMqCloudEventSourceCancelConsumerTest` and its domain twin
    check point 9 for a cancel, also when the client forgot the consumer before the wait gave up and when the cancel
    throws a `RuntimeException`, by checking that the source stops and closes its channel with the held delivery not
    dropped. They also check that the next poll cancels a consumer the broker cancelled right after `basicConsume`
    returned, and then registers another. `RabbitMqCloudEventSourceUnconfirmedReplayTest` and its domain twin check point 11, that the source
    stops and closes its channel with one `basicConsume`, and that it keeps consuming when the client reported the
    consumer registered again. They also check that the poll cancels nothing and registers no second consumer when the
    recovery ends during that poll, and that a recovery that starts and ends during `basicConsume` without reporting
    its consumer stops the source the same way. `RabbitMqConsumerRecoveryTest` checks that a retired consumer the
    client no longer has a record of doesn't stop the source after a recovery. It also checks that a recovery that
    starts during `basicConsume` and doesn't report the consumer leaves it unconfirmed, also when the recovery ends
    after the call returned, and that a consumer it reported is cancelled under the tag the client reported. It also
    checks the case where two recoveries run during `basicConsume` and the first gives the consumer a new tag. When the
    second gives it another new tag, the source cancels that tag before it registers another consumer. When the second
    doesn't report the consumer, the source stops on the tag from the first. When the second records a tag it doesn't
    report, three polls register no second consumer, both when the recoveries run during `basicConsume` and when the
    source already holds the tag. A consumer that a recovery gives a new tag on another channel is never cancelled,
    and a poll that finds a consumer recorded on the source's channel while the source holds none registers nothing
    and stops the source on that tag.
  - `RabbitMqDeliveryWorkerTagCutoffTest` checks the tag cutoff of `submit(long, Runnable)` on a real
    `AutorecoveringChannel`.
  - `RabbitMqCloudEventSourceUnansweredConsumeTest` and its domain twin hold the broker's `basic.consume-ok` on the
    client's reader thread past a one-second RPC timeout. They check point 9 for a registration, that the source
    writes no second `basic.consume`, stops, and leaves no consumer on the queue.
  - `RabbitMqCloudEventSourceLateConsumeOkWithQueuedDeliveryTest` and its domain twin hold the `basic.consume-ok`
    past a one-second RPC timeout on a queue that already has a message, while a second source consumes on the same
    connection. They check point 10, that the connection doesn't shut down, the second source receives a message
    published after that, and the stopped source's queue keeps its message with no consumer.
  - `RabbitMqCloudEventSourceUnconfirmedReplayDeliveryTest` holds the `basic.consume-ok` of the consumer topology
    recovery registers again, on a queue that has a message by then. It checks that the default consumer is set again
    on the recovered channel, by checking that the connection shuts down only for the forced recovery, the second
    source receives a message, and the stopped source's queue keeps its message.
  - `RabbitMqCloudEventSourceCancelWriteFailureTest` and its domain twin make a `TrafficListener` throw on the
    source's `basic.cancel`. They check point 9 for that failure, that the source stops, `close()` returns within
    4 seconds, and a second source on the same connection keeps consuming.
