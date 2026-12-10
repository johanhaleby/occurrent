# 194. A resume token MongoDB can't find reopens at the time inside the token

Date: 2026-12-10

## Status

Accepted

## Context

MongoDB answers error 280, `ChangeStreamFatalError` with the label `NonResumableChangeStreamError`, when it can't find the
event of the resume token a change stream is asked to resume from. A token whose event the pipeline no longer lets
through gets it, for example after a subscription's filter was narrowed, and so does a token of another collection
(#1407). On MongoDB 8.0 the blocking models see it on the `aggregate` that opens the stream. The reactor model sees it on
the `getMore` after `waitUntilStarted` has completed.

In 0.34.0 every model treated 280 as any other failure and opened the stream at the same token again, with no limit on
the attempts. The subscription kept running and delivered nothing.

The token holds the cluster time of its event. MongoDB doesn't document that, and the driver has no decoder for it.

## Decision

1. When a stream that opened at a resume token fails with 280, and the subscription still holds the position it opened
   at, the model logs one warning and reopens with `startAtOperationTime` at the cluster time inside the token. The
   warning names the subscription, the token, the time and the likely cause. A position the subscription has moved to by
   reading is reopened as it is.
2. The time is the token's exact time and not one increment later. The other events of the token's own write share that
   time and are delivered again, which is at-least-once delivery as in ADR 59.
3. `MongoCommons.clusterTimeOf` reads the time from `_data`, a hex string whose first byte is `0x82` and whose next 8
   bytes are the seconds and the increment, big-endian. A token that isn't that, or has zero seconds, gets no time.
4. A token with no readable time stops the subscription with an error that names the subscription, the token, error 280
   and the remedy of subscribing under a new subscription id, which replays the history. A blocking model refuses the
   start with an `UnsupportedStartAtException` through the path a refused catch-up position takes. A reactor model logs
   the error and fails the subscription.
5. On the reactor, the fallback to the time comes after the give-back of a dynamic position that error 280 already
   triggers, and replaces the position with the fixed time. A start function that answers the same token every time, as
   a durable subscription's does, is therefore asked once and doesn't loop.
6. `canResumeFrom` probes the time inside a token that MongoDB answers 280 for, and still throws when it can't read one.

## Consequences

- A subscription whose filter changed, or whose stored token belongs to another collection, delivers the events its
  filter matches at or after the token's time instead of nothing.
- The events written at exactly the token's time can reach an action twice.
- The model depends on the layout of a field MongoDB doesn't document. A server that changes it makes the token
  unreadable, and the subscription then stops with the error in decision 4 instead of guessing. The decoder is checked
  against the `getClusterTime()` of an event read from MongoDB 8.0 in a test.
- A subscription that falls back doesn't skip any event its filter matches, and nothing before the token's time is
  replayed, which a new subscription id would do.
