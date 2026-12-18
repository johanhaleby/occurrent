# 195. RabbitMQ sources retry failed deliveries locally

## Status

Accepted. Resolves [#1648](https://github.com/johanhaleby/occurrent/issues/1648) and [#1635](https://github.com/johanhaleby/occurrent/issues/1635).

## Context

On RabbitMQ 4.0 to 4.2, a requeue counts against a quorum queue's delivery limit. A subscription whose store stays down can use up all of a message's attempts before the store comes back.

RabbitMQ also limits how long a delivery can stay unacknowledged, `consumer_timeout`, 30 minutes by default. On RabbitMQ 4.1 and 4.2 the broker closes the channel of a delivery past that limit, and the source stops for good.

## Decision

With `REDELIVER`, both sources keep a failed delivery without acknowledging it and submit it to their delivery worker again on each poll. The same holds for a park that failed with no copy parked, and for `DEFERRED` and `UNAVAILABLE`.

While a delivery is held, the source hands no later delivery from the queue to the model or the feed, at any prefetch count. Later deliveries wait unmapped behind the held one in the order they arrived, and the worker handles them in that order once the held one is acknowledged. Without this, a source at a prefetch count above 1 applied later events past a failing one. The cost is that one failing event stops the queue's progress until it succeeds, the window passes or the source stops.

A park whose outcome is unknown, a publish that timed out say, stops the source, since retrying it could park a second copy.

Record a broker cancellation under the recovery lock. A cancellation can arrive before the registration call returns, so check for it when deciding whether to keep the returned tag. The poll cancels retired tags and skips tags the client records on another channel.

Each source has a `localRetryWindow`, 15 minutes by default, counted from when a delivery arrived and including the time it waits for the worker. When a held delivery's window has passed, the held delivery and every delivery behind it go back to the broker together. The poll cancels the consumer, and the source waits until every consumer on the current channel has ended. A consumer ends when the worker runs its `handleCancelOk`, or its `handleCancel` once the poll's next `basicCancel` for that tag throws `Unknown consumerTag`. The client calls both after the deliveries it sent that consumer, so none of their deliveries can still arrive. The poll then negatively acknowledges the held deliveries with requeue in ascending tag order, and only then registers a new consumer. A probe on a RabbitMQ 4.1.8 quorum queue showed `handleCancelOk` after every earlier delivery in 30 of 30 runs, at prefetch 1 and 3, and the next consumer got the deliveries in order. `Duration.ZERO` switches the window off, for a queue whose consumer timeout is raised with `x-consumer-timeout` or a `consumer-timeout` policy.

A recovery registers the consumer again with the same tag and the same `Consumer`, so a callback can't tell which channel it came from. The source counts the shutdowns of its channel and counts a consumer as registered only if the client reported it after the last one. A channel shutdown therefore ends every consumer of that channel, and `handleShutdownSignal` ends nothing. In amqp-client 5.37.0 the old channel's `handleShutdownSignal` can run after a recovery registered the same tag on the new channel, and it never runs when the client's shutdown wait times out.

A `handleCancel` alone ends nothing either, since an old channel's `handleCancel` can also run after a recovery. The poll cancels that tag. If the client still has the consumer, its `handleCancelOk` ends it. If the cancel throws `Unknown consumerTag`, the broker's cancel was for the current channel, and the consumer ends then.

The poll also cancels every consumer the client reported that the source holds no tag for, such as one whose `basicConsume` threw after the client had registered it.

Each source also has a `stopAtDeliveryCount`, 15 by default. When a held delivery, or one behind it, arrives with an `x-delivery-count` of that or more, the source logs an error and stops, and the channel close puts the held delivery and those behind it back on the queue in order. The close counts as one more return, so the count has to be at most the queue's delivery limit minus 1. On a quorum queue with a delivery limit of 2, a count of 2 let the broker delete the held deliveries when the source stopped, and a count of 1 kept all of them. A stop negatively acknowledges nothing and leaves the return to the channel close. The source declares no queue arguments, so it can't read the queue's delivery limit, whether an `x-delivery-limit` argument or a policy sets it, and doesn't check the count against it.

When the consume channel shuts down, the source drops every delivery that channel issued, including one whose callback the client runs after the shutdown, so no attempt starts for a delivery RabbitMQ has already put back on the queue. The last tag the channel issued is read from the client's own `RecoveryAwareChannelN`, so on any other channel the source only drops the local retries of deliveries it received before the shutdown.

Every attempt gives the inbound mapper its own copy of the properties, their headers and the body. A change the mapper makes to them reaches neither a later attempt nor the copy a parked delivery is published from.

A pause or a broker cancel returns the held delivery and the deliveries behind it the same way. The worker still processes callbacks on the same open channel, including callbacks already queued when the broker cancelled their consumer, and they wait behind the held delivery. Successful deliveries are acknowledged on the channel on which they arrived.

## Consequences

The [upgrade guide](../../migration/upgrading-to-0.35.0.md#a-rabbitmq-source-keeps-the-order-of-a-queue-and-retries-failed-deliveries-locally) describes the retry cadence, the window, the stop and what RabbitMQ counts when a window goes back. The window has to stay below the broker's `consumer_timeout`, with room for the longest handler call and one poll interval, and every window that passes counts once toward a quorum queue's delivery limit for every delivery in it.

With topology recovery off, a `handleConsumeOk` that the client queued before a connection drop and runs after it counts the old consumer as registered on the new channel. The source then registers no consumer again until it is restarted. Nothing is reordered or lost, and no test covers that order. [Issue #1676](https://github.com/johanhaleby/occurrent/issues/1676) tracks registration and cancellation calls that RabbitMQ never answers.
