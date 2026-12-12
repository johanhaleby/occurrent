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
   start with an `UnsupportedStartAtException` through the path a refused catch-up position takes. A reactor model
   refuses it with an `UnsupportedStartAtException` too, the way it refuses a start position it can't open. A `Flux`
   fails with it, and a subscription with an id logs it as an error and stops.
5. On the reactor, a 280 for the token a dynamic position answered doesn't give that position back to its function. The
   model replaces it with the fixed time under the run's lock, in the same step that gives the position back after error
   9 or 286 before the first document. A pause therefore never finds the function's position back in place, and a
   start function that answers the same token every time, as a durable subscription's does, is asked once and doesn't
   loop. Reading the token of a caller's checkpoint calls its `asString()`, so the model decodes the token when it
   prepares the change stream, before it takes the lock, and only compares positions under the lock. A pause or a
   cancel from a thread that holds a lock the caller's `asString()` waits for therefore still returns, and a pause
   can't come between reading the token and moving the position.
6. `canResumeFrom` probes the time inside a token that MongoDB answers 280 for, and still throws when it can't read one.
7. `subscribeFailingIfStartLost` treats a lost history as a lost start until its `Flux` has read a document, and no
   longer by whether the position is still the one it subscribed at. The fallback moves the position to the time before
   any document is read, so a 286 at that time still fails with a `HistoryLostException` naming the checkpoint the
   caller subscribed at.
8. Every model records the token it fell back from. Until the subscription reads a document after the fallback, a 286
   at the time is reported as history lost from that token. The `HistoryLossListener` is asked with the token, the
   `HistoryLostException` of `subscribeFailingOnHistoryLoss` names it, and so does the refusal of a blocking subscription
   with no listener. A catch-up subscription compares the lost position with the live start it handed over as a string,
   so a lost position named by the time never matched the token and the catch-up failed where it should replay again.
   A model names the token after a pause too, when the resume, at a fixed or a dynamic position, opens the change
   stream at that time again, as a resume at a catch-up's position does. The model compares the position it would
   report with the time by the operation time the change stream opens at, since a resume opens at a `StartAt` of its own
   and can hold the time as a string instead of a `MongoOperationTimeCheckpoint`. Decoding a custom `Checkpoint` calls
   its `asString()`, which is application code that can wait on a lock a pausing thread holds. So the model decodes the
   position while it prepares the change stream, before it takes the lock of the run, and compares two operation times
   under the lock. It decodes there whether the change stream opens at the present too, which it reads under the lock
   when it records where a dynamic position opened, so none of the caller's code runs while it holds that lock. It
   drops the record once a document or a position no document matched moves the subscription on, once a restart after a loss of history moves it to the
   present, and once the change stream opens at any other position.
9. A blocking model moves the position to the time as the first step after the 280, before it logs the warning. It
   does so also when a pause closed the run or a resume replaced it meanwhile, since the run that opens next reads the
   same position. It compares and sets the position the run held when it failed, so a resume that gave a position of
   its own keeps it. It then opens the change stream again at once, without the `RetryStrategy`. The fallback isn't a
   failure to retry, and with `RetryStrategy.none()`, a strategy that doesn't retry 280 or one out of attempts, the
   model would otherwise stop reading while it still reported the subscription as running. A failure of that second
   opening goes to the `RetryStrategy` like any other.

## Consequences

- A subscription whose filter changed, or whose stored token belongs to another collection, delivers the events its
  filter matches at or after the token's time instead of nothing.
- The events written at exactly the token's time can reach an action twice.
- The model depends on the layout of a field MongoDB doesn't document. A server that changes it makes the token
  unreadable, and the subscription then stops with the error in decision 4 instead of guessing. The decoder is checked
  against the `getClusterTime()` of an event read from MongoDB 8.0 in a test.
- A subscription that falls back doesn't skip any event its filter matches, and nothing before the token's time is
  replayed, which a new subscription id would do.
- A pause, a resume, or a stop and a start of the model between the 280 and the next opening doesn't change where
  that opening reads from. On the reactor, a pause that closed the run before it read the 280 sends MongoDB the token
  once more, and that opening falls back the same way.
