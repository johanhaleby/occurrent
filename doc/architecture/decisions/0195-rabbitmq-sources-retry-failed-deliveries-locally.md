# ADR 195. RabbitMQ sources retry failed deliveries locally

## Status

Accepted. Resolves [#1648](https://github.com/johanhaleby/occurrent/issues/1648).

## Context

On RabbitMQ 4.0 to 4.2, a requeue counts against a quorum queue's delivery limit. A subscription whose store stays down can use up all of a message's attempts before the store comes back.

## Decision

With `REDELIVER`, both sources keep a failed delivery without acknowledging it and submit it to their delivery worker on a later poll. Pending retries stay separate from the worker queue between polls. The worker can handle later deliveries while a retry waits. The broker still applies the configured prefetch limit to outstanding deliveries.

Record a broker cancellation under the recovery lock. A cancellation can arrive before the registration call returns, so check for it when deciding whether to keep the returned tag. The poll cancels retired tags and skips tags the client records on another channel.

The poll returns failed deliveries whose consumer tag has retired with a negative acknowledgement and requeue enabled. The worker still processes callbacks on the same open channel, including callbacks already queued when the broker cancelled their consumer. Successful deliveries are acknowledged on the channel on which they arrived.

## Consequences

The [upgrade guide](../../migration/upgrading-to-0.35.0.md#a-rabbitmq-source-retries-failed-deliveries-locally) describes the retry cadence and what RabbitMQ counts when a retry is interrupted. [Issue #1676](https://github.com/johanhaleby/occurrent/issues/1676) tracks registration and cancellation calls that RabbitMQ never answers.
