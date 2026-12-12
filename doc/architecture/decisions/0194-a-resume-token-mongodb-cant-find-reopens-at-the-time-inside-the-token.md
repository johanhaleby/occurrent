# 194. A resume token MongoDB can't find reopens at the time inside the token

Date: 2026-12-10

## Status

Accepted

## Context

MongoDB answers error 280, `ChangeStreamFatalError` with the label `NonResumableChangeStreamError`, when it can't find the
event of the resume token a change stream is asked to resume from. A token whose event the pipeline no longer lets
through gets it, for example after a subscription's filter was narrowed, and so does a token of another collection
(#1407). The 280 can come on the `aggregate` that opens the stream or on a later `getMore`. With a token of another
collection and nothing written to the watched collection, a test of the native blocking model got it on the first
`getMore` after a write to that collection.

In 0.34.0 every model treated 280 as any other failure and opened the stream at the same token again, with no limit on
the attempts. The subscription kept running and delivered nothing.

The token holds the cluster time of its event. MongoDB doesn't document that, and the driver has no decoder for it.

## Decision

1. When a change stream that opened at a resume token fails with 280 before it has returned an event or a later
   position, the model adds the token and the cluster time inside it to a record it keeps for the subscription,
   `MongoCommons.RefusedResumeTokens`. It logs one warning when it adds a token. The warning names the subscription,
   the token, the time and the likely cause. A 280 after the change stream returned an event or a later position goes
   to the `RetryStrategy`, or on the reactor to its backoff, as in 0.34.0.
2. The time is the token's exact time and not one increment later. The other events of the token's own write share that
   time and are delivered again, which is at-least-once delivery as in ADR 59.
3. `MongoCommons.clusterTimeOf` reads the time from `_data`, a hex string whose first byte is `0x82` and whose next 8
   bytes are the seconds and the increment, big-endian. A token that isn't that, or has zero seconds, gets no time.
4. If the model can't read the cluster time in a refused token, the subscription stops with an
   `UnsupportedStartAtException`. On the reactor, a `Flux` fails with it and a subscription with an id logs it and stops.

   The error recommends a `MongoOperationTimeCheckpoint` from before the first missing event, or a replay from the
   event store if the oplog no longer covers that time. A new id starts a direct subscription at the present by
   default, and reusing the checkpoint sends MongoDB the same token again.
5. Each opening reads the record when it picks its position. When the position is a refused token, the opening sends
   MongoDB `startAtOperationTime` at the token's time, and its `OpenedAt` keeps the token as the position it opened at.
   Every run of the subscription shares the record, so a pause and a resume, a stop and a start of the model, and the
   next opening of the same run all open at the time. A resume at a position of its own opens at that position. A
   dynamic position is called again on each opening until the change stream has opened, as in 0.34.0. When it answers
   the refused token the opening opens at its time, and any other answer is used as it is.
6. `canResumeFrom` probes the time inside a token that MongoDB answers 280 for, and still throws when it can't read one.
7. A 280 writes no position. Adding the token to the record is the only change it makes, so a run that a pause closed,
   or that a resume replaced, while its 280 was on its way can't overwrite the position the next run opens at, and a
   resume at a position of its own keeps that position. On the reactor, Spring's change stream gives a dynamic position
   back to its function after error 9, 280 or 286 before the first document, and `subscribeFailingIfStartLost` treats a
   lost history as a lost start while the position is the one it subscribed at, both as in 0.34.0.
8. Since the opening keeps the token as the position it opened at, a 286 at the token's time is reported as history
   lost from the token. The `HistoryLossListener` is asked with the token, the `HistoryLostException` of
   `subscribeFailingOnHistoryLoss` names it, and so does the refusal of a blocking subscription with no listener. A
   catch-up subscription compares the lost position with the live start it handed over, so it finds the token, replays
   again and goes live.
9. The model decides whether an error is a 280 for its opening's token, decodes the token's time and builds the
   exception outside every lock it holds. It decides that only for an exception the change stream's own cursor threw,
   when it opened the cursor or read a batch. A 280 thrown by a quiet position listener, an action or a checkpoint write
   goes to the `RetryStrategy`, or on the reactor to its backoff, like any other failure, and the next opening sends the
   same token. A blocking run does it in the catch of its own read loop, from the `OpenedAt` of its opening and whether
   it has read since. The reactor does it in `onErrorMap`, after the run's lock is released.
   Decoding a caller's `Checkpoint` calls its `asString()`, which is application code that can wait on a lock a pausing
   thread holds, so the model decodes the opening position when it prepares the change stream, before it takes a lock.
   A pause or a cancel from that thread therefore returns.
10. A blocking model can reopen at a refused token's time even when its `RetryStrategy` rules out another attempt.
    Otherwise a subscription with `RetryStrategy.none()` would stop reading even though MongoDB could open the stream
    at that time.

    If a dynamic start returns a fresh token, the model gives the original 280 to the `RetryStrategy` before sending
    that token. It keeps the answer for the retry so it doesn't call the function twice for the same opening.
    The reactor model applies its configured backoff to both kinds of reopening.

## Consequences

- A subscription whose filter changed, or whose stored token belongs to another collection, delivers the events its
  filter matches at or after the token's time instead of nothing, apart from the order described in the next item.
- A 280 that comes after empty batches can still lose a matching event, as it did on `main` before this change. One
  transaction writes a matching event and then the event of the token, and the filter excludes the token's event.
  MongoDB can pass over the matching event while it looks for the token, return empty batches with a later resume token,
  and answer 280 only when another matching event arrives. The model has moved the position to that later token by
  then, the 280 comes after a later position and goes to the `RetryStrategy`, and the retry resumes past the matching
  event. #1672 tracks it.
- The events written at exactly the token's time can reach an action twice.
- The model depends on the layout of a field MongoDB doesn't document. A server that changes it makes the token
  unreadable, and the subscription then stops with the error in decision 4 instead of guessing. The decoder is checked
  against the `getClusterTime()` of an event read from MongoDB 8.0 in a test.
- Nothing before the token's time is replayed. A caller that needs those events subscribes with a start position from
  before them, or reads them from the event store.
- A pause, a resume, or a stop and a start of the model doesn't change where the next opening reads from, since that
  opening reads the same record. On the reactor, a pause that disposes the change stream before the 280 arrives adds no
  token, and the next opening sends MongoDB the token once more and gets a 280 of its own.
- The model remembers each refused token for as long as it keeps the subscription. When a dynamic start returns a
  fresh token each time, a blocking model can add at most 1 token per attempt. A strategy with no attempt limit
  and the reactor model's unbounded retries can still accumulate tokens as long as MongoDB keeps refusing them.
