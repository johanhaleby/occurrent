# 192. A named reactor catch-up stores the events its reconciliation delivered

Date: 2026-12-10

## Status

Accepted. Decides [#1406](https://github.com/johanhaleby/occurrent/issues/1406), for 0.35.0. Builds on
[ADR 135](0135-the-reactive-handover-dedup-is-fed-only-by-the-reconciliation-read.md),
[ADR 144](0144-a-catch-up-checkpoint-keeps-the-live-start-it-read-before-the-replay.md) and
[ADR 155](0155-a-catch-up-reads-its-live-start-from-the-event-store-and-refuses-to-resume-where-it-could-skip-an-event.md),
and keeps the promise of [ADR 84](0084-what-a-position-guarantees.md).

**Scope.** A named subscription on `ReactorStreamCatchupSubscriptionModel`, `ReactorDcbCatchupSubscriptionModel` or
`ReactorCatchupSubscriptionModel`, wrapped by `ReactorDurableSubscriptionModel`, over `ReactorMongoSubscriptionModel`.
The blocking stack is not decided here.

## Context

A reactor catch-up reads the event store up to the head it read first, then reconciles, which reads what was written
while the history was read. It then opens the change stream at the live start it took before the history, see ADR 144.
Every event the reconciliation delivered also arrives on the change stream, and ADR 135 drops those copies with a cache
of the events the reconciliation read.

That cache lived in memory. Take a starter subscription whose history ends at position 2, where event live-1 is
written at position 3 while the action for position 2 runs:

1. The reconciliation delivers live-1, and the durable subscription stores position 3 with head 2 and the live start.
2. The change stream delivers live-1 again, the cache drops it, and nothing more is stored.
3. The application restarts. The history from position 3 up to head 2 is empty, so nothing is reconciled and the cache
   is empty.
4. The change stream opens at the live start and delivers live-1 to the application a second time.

`ReactiveDcbSnapshotResumeBehaviorAnnotationMongoTest` in the reactive MongoDB starter shows this as live-1 handled twice.

## Decision

The checkpoint stored for a reconciled event holds the events the reconciliation has delivered so far, next to the
change stream position they are copies after.

1. **What counts.** An event counts once its action, and the checkpoint save the durable subscription runs inside it,
   have completed. A failed action, an event read ahead but not handled and an event of the history add nothing. Two
   events are the same when their id and the exact text of their source are equal, so `https://EXAMPLE.test/a` and
   `https://example.test/a` are two sources.
2. **Where it is stored.** In a field named `occurrentAcknowledged`, hex encoded and versioned. In BSON it is at the top
   level of a live checkpoint, and inside `catchupLiveFrom` of a replay checkpoint. In the string form it is a member of
   the change stream position's JSON. The change stream position keeps its own fields, so 0.34.0 reads a checkpoint
   0.35.0 wrote as the position alone. The marked form of a replay checkpoint above position 0 keeps the `;v:2` that
   0.34.0 refuses.
3. **Who trusts it.** Only a checkpoint `ReactorDurableSubscriptionModel` read from its storage for the subscription, or
   a live start the catch-up hands to `ReactorMongoSubscriptionModel` within one run. The events are bound to the
   subscription id, the route (stream or DCB) and the event collection. A different id or route starts without them and
   logs a warning. A different collection refuses the subscribe with `IllegalArgumentException`, since the stored
   position may not mean the same thing there. A `StartAt` the application passes in, and an unnamed `Flux`, start from
   the position and ignore the stored events.

   The filter isn't compared. The change stream skips an event only when its id and source equal those of a stored
   event, and the MongoDB event store keeps id and source unique in the event collection. So whatever filter the
   subscription restarts with, a skipped event is a copy of one the subscription id already handled, and the restart
   delivers what the same restart without the stored events would, minus those copies. A restart with another filter
   misses the events before the stored position that only the new filter matches, with or without the stored events.
   [ADR 179](0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md) says so too, and that a
   new subscription id is how to rebuild. A stored event the new filter doesn't match never arrives on the change
   stream, so it stays in every checkpoint the subscription stores, within the 64 KiB of item 5.

   When the new filter doesn't match the event of the stored resume token, MongoDB refuses the token with error 280
   and the change stream opens at the cluster time inside the token, as
   [ADR 194](0194-a-resume-token-mongodb-cant-find-reopens-at-the-time-inside-the-token.md) decides. It then also
   delivers the events at that time before the token that the new filter matches, so an event the subscription already
   handled can come again. The 280 moves neither the position nor the stored events, so the change stream still skips
   the stored events, which all come after the token.
4. **What the change stream does with it.** `ReactorMongoSubscriptionModel` decides inside the step that delivers an
   event. A copy of a stored event is not delivered, the position moves past it, and the event is removed from the set.
   Any other event is stored with the set as it was before its action ran, and so is a quiet position. Once the set is
   empty, a plain resume token is stored again.
5. **Limits.** The catch-up keeps at most `handoverCacheSize` events, dropping the oldest first, and the change stream
   skips the copies of all of them within the run. A checkpoint stores the newest of them that fit in 64 KiB of encoded
   data, so an event the size limit drops can be delivered again only after a restart. Evidence that can't be read
   is ignored with a warning, and the subscription resumes from the position.
6. **Lost history.** A replay from position 0 whose live start left the change stream history replays again with a new
   live start and no stored events, since everything is replayed. A replay above 0 is refused as before, see ADR 155.
7. **Writes of an earlier run.** `ReactorDurableSubscriptionModel` starts a checkpoint write only once the writes an
   earlier run of that id started have ended. That covers a pause, a stop, a resume and a hand-over, so a late write of
   the old run can't replace the checkpoint, and the stored events, the new run wrote. Reading the stored checkpoint
   doesn't wait for those writes. A new run that reads while one is still under way starts from the checkpoint before
   it, and can deliver the events after that checkpoint again, which the at-least-once delivery of
   [ADR 59](0059-projection-annotation.md) allows. No event is lost, and the stored checkpoint doesn't move back.

## Consequences

* A restart of a named reactor catch-up over MongoDB no longer delivers the reconciled events again, as long as the
  checkpoint holds them. An event dropped by the count or size limit, a checkpoint 0.34.0 wrote, a checkpoint 0.34.0
  wrote over after a downgrade, a replay after lost history, and a new run that read its checkpoint while a write of
  the earlier run was under way can still deliver an event twice, which the at-least-once delivery of ADR 59 allows.
* A checkpoint can be longer than in 0.34.0. A storage of your own stores `asString()` as before.
* The checkpoint writes of a new run of a subscription wait for a checkpoint write of the earlier run that doesn't end,
  where in 0.34.0 the late write could later move the checkpoint back.
* Before a downgrade to 0.34.0, check that the stored change stream position can still be resumed, since 0.34.0 starts
  from it without the stored events.
