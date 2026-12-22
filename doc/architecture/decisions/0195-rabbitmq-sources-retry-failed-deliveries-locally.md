# 195. RabbitMQ sources retry failed deliveries locally

## Status

Accepted. Resolves [#1648](https://github.com/johanhaleby/occurrent/issues/1648) and [#1635](https://github.com/johanhaleby/occurrent/issues/1635).

## Context

On RabbitMQ 4.0 to 4.2, a requeue counts against a quorum queue's delivery limit. A subscription whose store stays down can use up all of a message's attempts before the store comes back.

RabbitMQ also limits how long a delivery can stay unacknowledged, `consumer_timeout`, 30 minutes by default. On RabbitMQ 4.1 and 4.2 the broker closes the channel of a delivery past that limit, and the source stops for good.

## Decision

With `REDELIVER`, both sources keep a failed delivery without acknowledging it and submit it to their delivery worker again on each poll. The same holds for a park that failed with no copy parked, for a park RabbitMQ refused with a negative acknowledgement (nack), and for `DEFERRED` and `UNAVAILABLE`.

While a delivery is held, the source hands no later delivery from the queue to the model or the feed, at any prefetch count. Later deliveries wait unmapped behind the held one in the order they arrived, and the worker handles them in that order once the held one is acknowledged. Without this, a source at a prefetch count above 1 applied later events past a failing one. The cost is that one failing event stops the queue's progress until it succeeds, the window passes or the source stops.

A park whose outcome is unknown, a publish that timed out say, stops the source, since retrying it could park a second copy.

A nack doesn't stop the source, although a parking exchange that routes to several queues can have put the copy in some of them. The copy may also be missing from every queue, so the source parks it again, and each attempt can add one more copy to a queue with room.

Record a broker cancellation under the recovery lock. A cancellation can arrive before the registration call returns, so check for it when deciding whether to keep the returned tag. The poll cancels retired tags and skips tags the client records on another channel.

Each source has a `localRetryWindow`, 15 minutes by default, counted from when a delivery arrived and including the time it waits for the worker. When a held delivery's window has passed, the held delivery and every delivery behind it go back to the broker together. The poll cancels the consumer, and the source waits until every consumer on the current channel has ended. A consumer ends when the worker runs its `handleCancelOk`, or its `handleCancel` once the poll's next `basicCancel` for that tag throws `Unknown consumerTag`. The client calls both after the deliveries it sent that consumer, so none of their deliveries can still arrive. Once a `basicCancel` of the poll's has returned, only the `handleCancelOk` ends the consumer and the poll doesn't cancel that tag again, since the client queues the `handleCancelOk` behind deliveries it hasn't handed to the source yet. The poll then negatively acknowledges the held deliveries with requeue in ascending tag order, and only then registers a new consumer. A probe on a RabbitMQ 4.1.8 quorum queue showed `handleCancelOk` after every earlier delivery in 30 of 30 runs, at prefetch 1 and 3, and the next consumer got the deliveries in order. `Duration.ZERO` switches the window off, for a queue whose consumer timeout is raised with `x-consumer-timeout` or a `consumer-timeout` policy.

A recovery registers the consumer again with the same tag and the same `Consumer`, so a callback can't tell which channel it came from. The source numbers the channel its `AutorecoveringChannel` delegates to, one more when that channel closes and one more when a recovery gives it another, compared by identity. It counts a consumer as registered only if the client reported it under the current number. A channel shutdown therefore ends every consumer of that channel, and `handleShutdownSignal` ends nothing. In amqp-client 5.37.0 the old channel's `handleShutdownSignal` can run after a recovery registered the same tag on the new channel, and it never runs when the client's shutdown wait times out.

The number doesn't come from the source's shutdown listener, because the client can call the old channel's listeners after the recovery. A write failure and a read failure can close the connection at the same time. The write thread closes the old channel and hasn't called its listeners yet, while the read thread runs the final shutdown and the recovery, which puts in the new channel and adds the same listeners to it. For the same reason the worker's shutdown listener reads the channel the `AutorecoveringChannel` delegates to when the listener runs. On the closed old channel it raises the delivery tag cutoff to the last tag that channel issued. On an open one, which is the new channel, it raises the cutoff to the tag the new channel numbers its deliveries after, since a late `handleDelivery` of the old channel can reach the worker before the start of the recovery raises it. A `handleDelivery` that gets its tag after the recovery copied the old highest tag can overlap the new channel's tags, and the cutoff doesn't refuse it. [Issue #1768](https://github.com/johanhaleby/occurrent/issues/1768) tracks that order. A channel that wraps the client's own says nothing about the channel underneath, so on one of those the source still counts the shutdowns its listener reports.

A `handleCancel` alone ends nothing either, since an old channel's `handleCancel` can also run after a recovery. The poll cancels that tag. If the client still has the consumer, the cancel returns and its `handleCancelOk` ends it. If the cancel throws `Unknown consumerTag`, the consumer ends then.

That last case has orderings the source can't tell apart, and this is the first one. An old channel's `handleCancel` runs after the recovery registered the tag again, and then the broker cancels the recovered consumer too, before the poll's cancel reaches the client. The cancel throws `Unknown consumerTag` while the new channel's own `handleCancel` and the deliveries before it are still queued in the client, so the held deliveries can go back to the broker while those deliveries are still on their way to the source. Both `handleCancel` calls reach the same `Consumer` with the same tag, so nothing the client passes tells them apart.

A second ordering starts earlier. An old channel's `handleConsumeOk` and `handleCancel` run after the recovery put in the new channel and before topology recovery registers the tag. The `handleConsumeOk` records the consumer as live and the `handleCancel` as cancelled, and the recovered consumer's own `handleConsumeOk` then keeps it cancelled. If the broker cancels the recovered consumer while a delivery is still queued in the client behind a held one, the poll's cancel can throw `Unknown consumerTag` and end the consumer before that delivery reaches the worker. [Issue #1768](https://github.com/johanhaleby/occurrent/issues/1768) tracks it.

A `basicCancel` that throws after the client handled the broker's `CancelOk` can send the held deliveries back early the same way. In amqp-client 5.37.0 that happens when a configured `MetricsCollector` throws from its `basicCancel`. The source can't tell that from a cancel that threw before it was sent, so it doesn't wait for the `handleCancelOk`. If an old channel's `handleCancel` reported that consumer, the next cancel throws `Unknown consumerTag` and ends it while its `handleCancelOk` and the deliveries before it are still queued in the client.

An old channel's `handleConsumeOk` can also run after a recovery. Once the new channel has registered the tag, it doesn't change a consumer of the new channel that is still retiring or cancelled, so it can't count that consumer as registered again. Before the new channel has registered the tag, it can, as the second ordering above describes.

The poll also cancels every consumer the client reported that the source holds no tag for, such as one whose `basicConsume` threw after the client had registered it.

Each source also has a `stopAtDeliveryCount`, 15 by default. When a held delivery, or one behind it, arrives with an `x-delivery-count` of that or more, the source logs an error and stops, and the channel close puts the held delivery and those behind it back on the queue in order. The close counts as one more return, so the count has to be at most the queue's delivery limit minus 1. On a quorum queue with a delivery limit of 2, a count of 2 let the broker delete the held deliveries when the source stopped, and a count of 1 kept all of them. A stop negatively acknowledges nothing and leaves the return to the channel close. The source declares no queue arguments, so it can't read the queue's delivery limit, whether an `x-delivery-limit` argument or a policy sets it, and doesn't check the count against it.

When the consume channel shuts down, the source drops every delivery that channel issued, including one whose callback the client runs after the shutdown, so no attempt starts for a delivery RabbitMQ has already put back on the queue. The last tag the channel issued is read from the client's own `RecoveryAwareChannelN`, so on any other channel the source only drops the local retries of deliveries it received before the shutdown.

Every attempt gives the inbound mapper its own copy of the properties, their headers and the body. A change the mapper makes to them reaches neither a later attempt nor the copy a parked delivery is published from.

A pause or a broker cancel returns the held delivery and the deliveries behind it the same way. The worker still processes callbacks on the same open channel, including callbacks already queued when the broker cancelled their consumer, and they wait behind the held delivery. Successful deliveries are acknowledged on the channel on which they arrived.

## Consequences

The [upgrade guide](../../migration/upgrading-to-0.35.0.md#a-rabbitmq-source-keeps-the-order-of-a-queue-and-retries-failed-deliveries-locally) describes the retry cadence, the window, the stop and what RabbitMQ counts when a window goes back. The window has to stay below the broker's `consumer_timeout`, with room for the longest handler call and one poll interval, and every window that passes counts once toward a quorum queue's delivery limit for every delivery in it.

With topology recovery off, a `handleConsumeOk` that the client queued before a connection drop and runs after it counts the old consumer as registered on the new channel. The source then registers no consumer again until it is restarted. Nothing is reordered or lost, and no test covers that order. [Issue #1676](https://github.com/johanhaleby/occurrent/issues/1676) tracks registration and cancellation calls that RabbitMQ never answers.
