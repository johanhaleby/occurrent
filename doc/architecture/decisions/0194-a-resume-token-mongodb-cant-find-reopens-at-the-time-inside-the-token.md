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
   time. Those the subscription already delivered are delivered again, which is at-least-once delivery as in ADR 59.
   Those that come before the token, and that a changed filter or a token from elsewhere never delivered to this
   subscription, can reach it for the first time.
3. `MongoCommons.clusterTimeOf` reads the time from `_data`, a hex string whose first byte is `0x82` and whose next 8
   bytes are the seconds and the increment, big-endian. A token that isn't that, or has zero seconds, gets no time.
4. If the model can't read the cluster time in a refused token, the subscription stops with an
   `UnsupportedStartAtException`. On the reactor, a `Flux` fails with it and a subscription with an id logs it and stops.

   The error recommends a `MongoOperationTimeCheckpoint` from before the first missing event, or a replay from the
   event store if the oplog no longer covers that time. A new id starts a direct subscription at the present by
   default, and reusing the checkpoint sends MongoDB the same token again.
5. Each opening reads the record when it picks its position. When the position is a refused token, the opening sends
   MongoDB `startAtOperationTime` at the token's time, and its `OpenedAt` keeps the token as the position it opened at.
   All runs of a subscription share the record across pauses, resumes, stops and starts. A dynamic start supplies
   the position on each attempt until the stream has opened. A token still in the record opens at its time.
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
10. If the blocking model already tracks the refused token as its checkpoint, it can reopen once at the token's
    time even with `RetryStrategy.none()`.

    If the start is still dynamic, the blocking model gives the 280 to the `RetryStrategy` before calling the
    supplier again. A retry callback can update the stored checkpoint and the next attempt reads that update.
    The reactor model applies its configured backoff to retries.

## Consequences

- When a change stream reopens at a refused token's time, it can read matching events at or after that time.
  When a filter changed or the token belongs to another collection, that includes events before the token which the
  subscription was never owed. Delivering them is a side effect of the reopening and not something to rely on.
- A 280 that comes after empty batches reopens at the token's time only if the position hasn't moved to a later token.
  One transaction writes a matching event and then the event of the token, and the filter excludes the token's event.
  MongoDB passes over the matching event while it looks for the token, returns empty batches with a later resume token,
  and answers 280 only when another matching event arrives. A blocking run has moved the position at the first empty
  batch whose token differs from the one it opened at. A reactor run moves it once a later poll of the cursor confirms
  a token that differs from the one it opened at, and a reactor run that can't read the cursor never moves it on an
  empty reply. When the position had moved, the 280 goes to the `RetryStrategy` and a retry the strategy allows resumes
  past the matching event. When it hadn't, the 280 reopens at the token's time and delivers the matching event as a
  side effect. No owed event is lost either way, since a resume from a token promises only the events after it and
  MongoDB drops the matching event too when it finds the token. A restart under a changed filter owes the same (ADR
  179).
- With `RetryStrategy.none()` or an exhausted retry budget, a blocking run whose position had moved stops and logs that
  it gave up. The later matching event that triggered the 280 is delivered when the subscription is paused and resumed,
  since it starts again from the later position.
- The events written at exactly the token's time can reach an action twice.
- The model depends on the layout of a field MongoDB doesn't document. A server that changes it makes the token
  unreadable, and the subscription then stops with the error in decision 4 instead of guessing. The decoder is checked
  against the `getClusterTime()` of an event read from MongoDB 8.0 in a test.
- Nothing before the token's time is replayed. A caller that needs those events subscribes with a start position from
  before them, or reads them from the event store.
- On the reactor, if a pause disposes the change stream before the 280 arrives, the next opening can send the
  token again and get a 280 of its own.
- The record keeps the last 64 distinct tokens added per subscription. If an opening later selects an evicted token,
  it sends the token to MongoDB again. Another 280 for that token can add it back.
