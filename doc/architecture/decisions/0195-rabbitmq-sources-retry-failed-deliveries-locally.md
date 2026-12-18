# ADR 195. RabbitMQ sources retry failed deliveries locally

## Status

Accepted. Resolves [#1648](https://github.com/johanhaleby/occurrent/issues/1648).

## Context

On RabbitMQ 4.0 to 4.2, a requeue counts against a quorum queue's delivery limit. A subscription whose store stays down can use up all of a message's attempts before the store comes back.

RabbitMQ also limits how long a delivery can stay unacknowledged, `consumer_timeout`, 30 minutes by default. On RabbitMQ 4.1 and 4.2 the broker closes the channel of a delivery past that limit, and the source stops for good.

## Decision

With `REDELIVER`, both sources keep a failed delivery without acknowledging it and submit it to their delivery worker on a later poll. Pending retries stay separate from the worker queue between polls. The worker can handle later deliveries while a retry waits. The broker still applies the configured prefetch limit to outstanding deliveries.

Record a broker cancellation under the recovery lock. A cancellation can arrive before the registration call returns, so check for it when deciding whether to keep the returned tag. The poll cancels retired tags and skips tags the client records on another channel.

Each source has a `localRetryWindow`, 15 minutes by default, counted from when a delivery arrived and including the time it waits for the worker. A delivery still failing when the window has passed is returned to the broker once with a negative acknowledgement and requeue enabled, instead of being retried again. RabbitMQ then delivers it with a new delivery tag, and the window starts over. A retry already queued for the worker when its window passes doesn't run.

When the consume channel shuts down, the source drops every delivery that channel issued, including one whose callback the client runs after the shutdown, so no attempt starts for a delivery RabbitMQ has already put back on the queue. The last tag the channel issued is read from the client's own `RecoveryAwareChannelN`, so on any other channel the source only drops the local retries of deliveries it received before the shutdown.

Every attempt gives the inbound mapper its own copy of the properties, their headers and the body. A change the mapper makes to them reaches neither a later attempt nor the copy a parked delivery is published from.

The poll returns failed deliveries whose consumer tag has retired with a negative acknowledgement and requeue enabled. The worker still processes callbacks on the same open channel, including callbacks already queued when the broker cancelled their consumer. Successful deliveries are acknowledged on the channel on which they arrived.

## Consequences

The [upgrade guide](../../migration/upgrading-to-0.35.0.md#a-rabbitmq-source-retries-failed-deliveries-locally) describes the retry cadence, the window and what RabbitMQ counts when a retry is interrupted. The window has to stay below the broker's `consumer_timeout`, with room for the longest handler call and one poll interval, and every window that passes counts once toward a quorum queue's delivery limit. [Issue #1676](https://github.com/johanhaleby/occurrent/issues/1676) tracks registration and cancellation calls that RabbitMQ never answers.
