# 179. A catch-up marker means done on the blocking stack and a resume position on the reactor stack

Date: 2026-11-16

## Status

Accepted. Decides [#1150](https://github.com/johanhaleby/occurrent/issues/1150) and
[#1293](https://github.com/johanhaleby/occurrent/issues/1293) item 23. Amends
[ADR 62](0062-pluggable-projection-event-source.md) and
[ADR 133](0133-a-broker-is-a-transport-for-the-push-feed-and-never-a-subscription-model.md) for the reactor stack,
amends the marker order of
[ADR 177](0177-a-lifecycle-call-takes-effect-at-one-instant-as-in-some-serial-order.md) and decision 6 of
[ADR 132](0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md) for the reactor stack,
keeps the replay callbacks of [ADR 110](0110-a-replay-tells-the-view-where-it-begins-and-ends.md), and keeps the
lease condition of [ADR 116](0116-a-checkpoint-write-from-a-lease-that-has-moved-on-is-refused.md) on the blocking push
model's marker writes. Applies to both `CatchupThenPushSubscriptionModel`s, both `CatchupProjectionFeed`s and both
`DomainEventFeed`s.

## Context

In 0.34.0 a catch-up marker records that a catch-up has replayed the whole history for a subscription id, and the next
catch-up for that id skips its replay. The push models and the projection feeds keep it in the `CheckpointStorage`
they are given, under the subscription id. ADR 177 puts the marker read at step 1 of a catch-up and the marker write
at step 4. The blocking push model's class javadoc says it plainly: "The stored value marks completion, it is not a
live resume position." ADR 62 gives the same meaning.

Two paths try to delete the marker so that whatever runs next for the id replays the history again:

* `ReactiveHandover` asks its source to delete it through `Source.forgetCaughtUp()` when it starts failing, on its
  first failed catch-up or its first failed delivery of an event nothing waits for, so a replay that reads no marker
  replays that event. A catch-up on a handover that has already started failing also asks for the delete of a
  marker it may have written. A source that refused the stored checkpoint as not a marker deletes nothing. "Fed-back
  events on the reactor stack" lists which failures ask for the delete.
* Both `CatchupThenPushSubscriptionModel`s delete it on `cancelSubscription(id)`.

Each of those deletes loses to a marker write that the store applies after it. A client can give up on a save after a
timeout while the database still runs it:

1. The marker write times out on the client.
2. The delete runs and succeeds.
3. The database applies the marker write.

The marker is back, and the next catch-up skips the replay. On the reactor failure path that loses events. The event
whose delivery failed was only to be delivered again by that replay, and nothing is logged, since the delete
succeeded. #1293 item 23 is the restart variant on the reactor push model. Its record of markers it has not deleted
yet (`markersNotYetDeleted`) is kept in memory, so a restart forgets it while the stored marker stays.

The blocking stack has no failure delete. `BlockingHandover` writes the marker only after the replay and the drain
have delivered every event, and a catch-up or a delivery that fails does not touch the marker. Its only delete is
`cancelSubscription(id)`.

## Decision

### The blocking stack keeps the 0.34.0 marker

On the blocking `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` and `DomainEventFeed`, a stored
`position:<n>` marker means the id has caught up. A start that finds it skips its replay and goes live, and the broker
delivers what the subscription missed while it was down. A start that finds none replays the whole history, and stores
the marker once the replay and the drain are done. The stored value is not read as a position.

The blocking `CatchupThenPushSubscriptionModel` writes the marker twice, first as `unconfirmed:position:<n>` and then as
`position:<n>`, and a start that finds the unconfirmed form replays the whole history. A save can store the marker and
still throw, and the failed catch-up then refuses every live event fed after the failure. The blocking stack deletes no
marker when a catch-up fails, so without the unconfirmed form the next start would skip its replay and could miss those
events. An exception from the first write fails the catch-up. An exception from the second is logged and doesn't, since
by the first write the drain has delivered every live event the catch-up held. When the second write stored nothing,
the next start replays the whole history, and the handler applies those events again. The blocking
`CatchupProjectionFeed` and `DomainEventFeed` write the marker once and read any stored value as done.

A 0.34.0 node reads the unconfirmed form as a finished catch-up.
[Unconfirmed catch-up markers and 0.34.0 nodes](../../migration/upgrading-to-0.35.0.md#unconfirmed-catch-up-markers-and-0340-nodes)
in the upgrade guide says when the value stays stored, and what a rolling upgrade and a rollback need.

The blocking push model deletes the marker only in `cancelSubscription(id)`. The delete and the marker write take the
same per-id lock (`markerLocks`), and a write checks under that lock that its replay still owns the id and saves the
marker under it too. ADR 177 replaces `markerLocks` with the replay turn
([#1293](https://github.com/johanhaleby/occurrent/issues/1293) item 33), and the save has to stay inside it. So a write
that is running when a cancel arrives finishes before the delete, and a write that comes after the cancel finds its
replay gone and writes nothing. What the lock cannot order is the store applying a write late, after the delete has
returned. When that write stored `position:<n>`, the next subscribe of the id then skips its replay, see "Cancel".

### What a reactor catch-up start replays

This passage owns what a reactor catch-up start reads, replays, resumes after and skips. The rest of this ADR, ADR
177, the migration guide, the changelog and the javadoc point here instead of restating it.

On the reactor `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` and `DomainEventFeed`, a catch-up
start does this:

1. Read the stored marker P. No stored marker, or a stored `unconfirmed:` value, means the start has none.
2. Read the head H with `reader.currentPosition()`, before the replay.
3. Replay `PositionRange.afterPosition(P)`, or `PositionRange.fromBeginning()` when the start has none.
4. Save `unconfirmed:position:H` before the live drain, at the point where 0.34.0 writes the marker, as ADR 110 orders
   it.
5. Save `position:H` after the drain, only when every event the catch-up held was delivered and the handover has not
   started failing. A delete or a later marker write made through the same model or feed instance since step 4 also
   skips this save. The instance tracks these in memory and the save has no storage condition, so it can overwrite a
   delete or a write that another instance made to the same marker. After a skipped save the unconfirmed value stays
   stored, unless something deletes or overwrites it. An error from this save is logged and doesn't fail the catch-up.

Four cases change what a start replays:

* The push model skips step 1 after a failed delete of the marker. An id is in its `markersNotYetDeleted` from the
  start of a delete until a delete or a marker write of that model succeeds. While the id is there, a start of it in
  the same process deletes the marker again and replays from the beginning, whether or not that delete succeeds. The
  set is in memory, so a start after a restart reads the stored marker. The feeds keep no such set.
* A start skips steps 4 and 5 while an event that its own handover's code fed back, and that its replay did not
  deliver, waits in the live feed. Its handover's code is the source's own handler and callbacks, not other code in the
  same process. The stored marker stays as it was, so a later start replays after P and not after H, or from the
  beginning when this start had none. Only a catch-up that runs after its source has gone live can meet such an event,
  and "Fed-back events on the reactor stack" says why the save waits.
* A save the store loses keeps what was stored before it. After a lost second save that is the unconfirmed value of
  step 4, so a start that reads it replays from the beginning. After a lost first save with no second save it is the
  value from before the catch-up. A start that reads a position there replays more, and one that finds none or an
  `unconfirmed:` value replays from the beginning.
* A start that reads a stored position at or above the position of an event that was never applied skips that event,
  unless something delivers it again. A `position:H` that a catch-up stores while an event that other code fed back
  waits undelivered is such a position. Other code can be another replica, or another subscription in the same process.
  So is a `position:H` save the store applies after a delete, including one made after another instance's delete, as
  step 5 describes. "Fed-back events on the reactor stack" lists which
  failures leave such an event.

A catch-up that one of these sources asks for from its own code, such as a view calling `catchUp()` from the code
that applies an event, takes its steps when it gets its turn to replay, not when it is asked.

The reactor stack still asks for the marker's delete on some failures, as in 0.34.0, and "Fed-back events on the
reactor stack" below lists which, and when a later start can skip an event. A catch-up that saves H saves only
`unconfirmed:position:H` before its drain delivers anything, and `position:H` after the drain. An event from the broker
that the drain fails or does not deliver was handed in by a call that has not completed, so its listener does not
acknowledge it and the broker delivers it again, whether or not a delete removes the marker. An event a handler fed
back is the exception, and the same section says when the reactor stack holds H back for such an event, and what a feed
that runs on more than one replica needs for it.

Neither save takes a new condition.

ADR 62 rejected a resume watermark that the live feed moves with each delivery. Occurrent reserves positions outside
the write transaction, so a missing position in the delivery stream is either a hole that fills in later or a
permanent gap, and the feed cannot tell which. The reactor marker is not that watermark. A reactor catch-up stores
only a head it read before its replay, never a position derived from deliveries. Live resume stays the broker's job,
and the overlap between the replay and the live feed is still de-duplicated by event id.

A checkpoint stored under the id that is neither a global position nor an `unconfirmed:` value, such as a resume token
a durable subscription stored when it used the id before, fails a reactor catch-up that reads it with an
`IllegalStateException` that names the id and says to subscribe under a new id, or to delete the checkpoint when
nothing else uses it. Reading it as no marker would replay from the beginning and then save a marker over a checkpoint
that something else owns, so that catch-up fails instead, and the checkpoint stays stored. On the blocking stack a checkpoint that a durable subscription stored still reads as a finished catch-up, as in
0.34.0.

The check looks at the stored value, not at who stored it. A durable subscription that stores a global position, such
as the reactor catch-up subscription while it catches up, stores a checkpoint that a reactor catch-up which reads it
takes as its marker. That catch-up resumes after it and can then replace it with its own marker. So a subscription id must not be
shared between a durable subscription and a catch-up-then-push model or a projection feed, and the 0.35.0 migration
guide has to say so. 0.34.0 read any checkpoint under the id as the marker as well.
[#1564](https://github.com/johanhaleby/occurrent/issues/1564) is about storing markers under a key of their own.

`goLive()` without a catch-up still writes no marker on either stack, since it replays nothing.

### Why the stacks differ

The reactor failure delete is what makes a done flag lose events there. Under a done flag, a delete the store loses,
or a marker write it applies after that delete, means a marker is stored, and a start that reads it skips its replay and
does not deliver again the event whose delivery failed. That is #1150. Under a resume position a late save stores an H
that its own catch-up read before its replay. The `position:H` that a later start resumes after is saved only once the
drain has delivered every event the catch-up held, and until then a start that reads the stored
`unconfirmed:position:H` replays from the beginning. A start that reads `position:H` skips no event at or below H that
the broker delivers again, and the next section shows why. "What a reactor catch-up start replays" says which other
events it can skip.

The blocking stack has no failure delete, so a done flag loses nothing there that the broker does not deliver again,
apart from an event a handler fed back with no durable path of its own, which "Fed-back events on the reactor stack"
describes.
A resume position would cost it a replay on restarts, with nothing in return. A push `@Saga` runs on the blocking
stack only, and such a replay recreates an instance that its TTL already removed, from its start event, and
dispatches that instance's commands again. The first 0.35.0 start could replay most of the history, since a 0.34.0
marker is written only after a replay from the beginning.

### Why H is safe to resume after

`PositionOrderedReader.currentPosition()` says the head isn't a safe place to resume from. On MongoDB an event can
reserve a position at or below H and commit after H was read, and a read after H never returns it.

The reactor catch-up relies on the live path for that event, which is the same reliance 0.34.0 has on a start that
finds the marker, which replays nothing at all:

* The reactor push model registers the live feed before the replay starts, and the replay reads H. At `4d1cd8a916` it
  registers at `CatchupThenPushSubscriptionModel.java:273` and launches the replay at `:275`. An event that commits
  after H was read commits after that registration, and the broker delivers it.
* The feeds are handed live events by the application's own broker listener. Before the feed is live, and while a
  replay runs, `acceptOrDefer` completes with `DEFERRED`, the listener doesn't acknowledge the event, and the broker
  delivers it again. `acceptAndWait` keeps the event in the feed's buffer until the drain after the replay applies it,
  and the listener acknowledges it once the returned `Mono` completes and not when it errors.

Both need a broker that keeps the backlog of a consumer that is offline, which the push model's class javadoc already
states for a restart. Reading H after the live registration is part of this decision, so a push model that read H
earlier would break it.

When a start stores a marker it stores H, not the head read at mark time, because H is the head the replay read up to.
After a crash before the second save, `unconfirmed:position:H` is still stored, unless the first save was lost or
something deleted or overwrote it, so the next start replays the whole history. Once `position:H` is stored, a later
start replays the events above H. With the head at mark time stored, it would resume past some of them, and only the
broker would deliver those again.

Every value a reactor start saves holds the head its own replay read up to. So after a lost second save the unconfirmed
value stays stored, and an old `position:H` that reaches the store after a newer one stores an older position. An old
`unconfirmed:` value that reaches the store late makes a start replay from the beginning. In each case a start that
follows can replay more than it had to. The handover's cache de-duplicates the overlap between the replay and the live feed
within `CatchupThenLiveOptions.dedupCacheSize()`, and beyond that the at-least-once contract already applies. "What a
reactor catch-up start replays" says when a stored position makes a start skip an event.

### Markers that 0.34.0 stored

On the blocking stack a 0.34.0 marker keeps its meaning, so it needs no change.

On the reactor stack a 0.34.0 marker holds the head read at mark time, which is at or above that start's H. 0.34.0 read
it as a finished catch-up and skipped the replay, so a 0.35.0 start that resumes after it replays at least as much as
0.34.0 did. An event a handler fed back can sit at or below that head without having been applied, when its delivery
failed and the delete that follows was lost, or the process stopped before it delivered the event. Such an event comes
back only through a path the application gave it, a broker copy or a handler that feeds it again when the event that
triggered it is delivered again, see "Fed-back events on the reactor stack". Without one, 0.34.0 had lost it, and a
0.35.0 start that resumes after the marker does not bring it back. A rebuild under a new subscription id applies such an
event, since it replays the whole history.
Stored markers need no migration. A 0.34.0 node that reads a marker a 0.35.0 node wrote skips its replay, as 0.34.0
always did. That includes the `unconfirmed:position:<n>` form, so a rolling upgrade and a rollback need the steps in
[Unconfirmed catch-up markers and 0.34.0 nodes](../../migration/upgrading-to-0.35.0.md#unconfirmed-catch-up-markers-and-0340-nodes).

A 0.34.0 marker is written only after a replay from the beginning, so the first 0.35.0 reactor start that reads it
can replay most of the history. That replay is after a stored position, so it sends no `replayStarted()`, and a view
that batches its writes during a replay, such as the one `Projections` builds, writes per event through it. After
that, a restart can replay events that were handled live before it, since a stored marker holds a head a catch-up
read and not a position the live feed moved.

A reactor `@Projection` with `source = PUSH` waits for its catch-up at every start unless it sets
`startupMode = BACKGROUND`, and the marker is stored only once the replay is done. The first 0.35.0 start can replay
most of the history, and a later start can replay events as well. A startup probe that restarts the application
during such a replay keeps the marker from being written, so the next start can replay the same events again. The
0.35.0 migration guide has to recommend `startupMode = BACKGROUND` for every start, not only the first.
Storing the marker during the replay would shorten the replay after such a restart, and is not part of this decision.

### Cancel

`cancelSubscription(id)` keeps deleting the marker on both push models, the same clean-up a cancel does for a durable
subscription's checkpoint, so that the next subscribe of the id can replay from the beginning. It no longer promises
that. A delete the store loses, or a marker write the store applies after the delete, means a marker is stored. On the
reactor stack, a confirming save that another instance makes after the delete means a marker is stored too. On the
blocking stack a subscribe that finds a `position:<n>` marker skips its replay, and on the reactor stack a subscribe
that reads a position resumes after it. A delete that throws on the reactor push model works as in 0.34.0, and "What a
reactor catch-up start replays" says what a subscribe of the id in the same process then replays. The blocking push
model still deletes first and cancels nothing when the delete throws.

An application that needs a guaranteed rebuild, or that changes the filter or the projection, subscribes under a new
subscription id. The marker is keyed by the id alone, so a subscribe that reuses an id with another filter or another
projection skips the replay on the blocking stack when a `position:<n>` marker is stored, and can resume after a
stored position on the reactor stack. A
start that does either misses the earlier events that only the new filter matches. Under a new id the subscription
starts from the beginning of the history and repeats everything its handler does, the records it writes, the commands
it dispatches and the messages it sends. Every instance on the old id stops before the first one on the new id starts.
Stopping them doesn't prevent the repeats. With more than one instance, what else a new id needs depends on where each
instance keeps what it builds and which broker queue or consumer group it consumes, as
[Changing a checkpoint or marker that several instances share](../../migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share)
in the 0.35.0 upgrade guide describes.
[#1553](https://github.com/johanhaleby/occurrent/issues/1553) is about storing a fingerprint of the filter and the
projection with the marker, so a start with a changed one replays from the beginning.

A push `@Saga` is where a new id costs most. Under a new id the saga replays the whole history and can repeat
everything it did, the state it writes and the commands it dispatches. The default MongoDB store keeps the instances
of each saga id in a `saga-<id>` collection, so under a new id every instance is recreated from its start event and
dispatches its commands again. Every instance on the old id stops before the first one on the new id starts. Stopping
them doesn't prevent the repeats. With more than one instance, what else a new id needs for a saga depends on where
each instance keeps what it builds and which broker queue or consumer group it consumes, as
[Changing a checkpoint or marker that several instances share](../../migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share)
describes.

### Fed-back events on the reactor stack

A handler or a view can write an event to the event store and feed it back, and `ReactiveHandover` answers such an
event as taken in once it is queued. Say the live delivery of an event W is running when a catch-up A reads H. A holds
live delivery back and waits for W's delivery to end before it replays, so that delivery is over before A saves
anything. What W's handler fed back is not. Take an event X that W's handler wrote and fed back, at a position at or
below H, whose write committed after A's replay read past that position. A's replay does not read X, X waits in the
live feed behind A's hold, and it is delivered only after A's first save has completed, since the hold lasts until
then. A saves `position:H` only after X is delivered, so A stores no `position:H` when the process stops before that or
the delivery of X fails.

`ReactiveHandover` also saves neither value while an event its own code fed, and that A's replay did not deliver, waits
in the live feed. A does not replace P, and a start that reads a position P replays after it. When an earlier catch-up of this
handover stored P, X lies after P, because an X written before that catch-up read its head would have been replayed
by that catch-up or kept it from storing P. A P stored any other way can lie at or above X's position, see "What a
reactor catch-up start replays". An event A's replay did read is delivered before A saves anything, and its live copy
is skipped as a repeat. Only a catch-up that runs after its source has gone live, which is a feed's `catchUp()` after
`goLive()` or one a view asks for, can meet an event its handover's own code fed back. A push model runs each
catch-up before its subscription goes live.

That rule sees only what the handover's own code fed. Replicas of one feed share its subscription id, and so its
stored marker, and another replica's live delivery goes on while a replica catches up. Take replicas A and B of one
reactor `@Projection`. B's handler, applying W, writes X and feeds it back into B's handover. A's catch-up reads an H at
or above X's position before X's write commits, so A's replay passes that position without X. A's handover has no
event of its own waiting, so it stores H.

X is waited when W's caller waits for W's answer and that answer has not gone out, which `waitingParent(..)` in
`ReactiveHandover` decides. Whether or not X is waited, a failed X goes to `failingFrom(..)` before anything else. A
waited X then goes on to `partEnded(..)` as well, which fails W's answer when it is still open. W's answer can have
gone out before X failed, as `acceptIfLive(..)` answers W not live while a second replay holds live delivery back, and
W's caller can have given up on it, so failing only W's answer would leave X failed with nothing to show for it. On
B's handover's first failure `failingFrom(..)` makes it start failing and ask the source to forget the marker through
`forgetCaughtUp()`, in up to 4 attempts with a timeout on each, and a later failed delivery asks for nothing. A
handover that started failing this way also refuses every later catch-up, after it failed for good too, so neither
`catchUp()` nor `goLive()` on the same feed folds the rest of the history again into a view that lacks X.

Each row of the table says whether a later start can skip X, and when. A start skips X when it reads a stored position
at or above X's position. H is one, also when the store applies A's write of it after a delete, or when A makes its
confirming save after B's delete, since A doesn't see B's delete. So is a later head that a catch-up of the id on any
replica stores after that delete. On the push model a start in B's process also needs the id out of B's
`markersNotYetDeleted` to skip X, since while the id is there that start deletes the marker again and replays from the
beginning, whether or not that delete succeeds. The id is there from the start of a delete until a delete or a marker
write of B succeeds. A cancel on the push model deletes the marker through the same `deleteMarker(..)` in one attempt,
with no retry, so the last row applies to a cancel's delete with one attempt in place of four. The table says nothing
about whether a start that replays X applies it, since X's delivery can fail again.

| B's handling of X | `CatchupThenPushSubscriptionModel` | `CatchupProjectionFeed`, `DomainEventFeed` |
|---|---|---|
| B's process stops before B delivers X | Yes, while the stored position is H or a later head. This path deletes nothing. | The same. |
| X fails after B's handover already started failing | Yes, while the stored position is H or a later head. This path deletes nothing. | The same. |
| X fails as B's handover's first failure, whether W's answer waits for it or not | Yes, when the store still holds H, or a `position:<n>` save at or above X's position followed the delete. The store still holds H when every attempt failed before the delete applied, or when the store acknowledged the delete and then lost it, as a Redis failover can. An attempt that errors or times out can have applied anyway, and a start that then finds no marker replays from the beginning. | Yes, under the same conditions. The feeds keep no set like `markersNotYetDeleted`, so a new feed in B's process skips X under them too. |

0.34.0 can skip X in these rows too, since its marker made a start skip the replay altogether.

So a fed-back event is an early copy, and it needs a durable path as well. Either the application's forwarder
publishes it to the broker queue the feed's listener reads, as it does for an event any other code writes, or the
handler feeds it again whenever the event that triggered it is delivered again, also when the write is already
stored. Without either, a feed that runs on more than one replica can lose it. The rule above still holds H back for
an event the handover's own code fed back.

The reactor push model's handover takes only what `acceptOrDefer` and `accept` hand it, at
`CatchupThenPushSubscriptionModel.java:260` on `73a72f0f27`. An event a push handler writes reaches it in one of two
ways. The forwarder publishes it, and the broker copy arrives on the listener's thread, which is the durable path. Or
`accept` runs on the handler's own thread, as the blocking `InMemoryEventStore`'s listener does, which feeds it back
without a broker copy, and the contract above applies to it.

`ReactiveHandover` also keeps asking the source to delete the marker through `Source.forgetCaughtUp()` when it starts
failing, as in 0.34.0, as a backstop behind that rule. It starts failing on its first failed catch-up or its first
failed delivery of an event its own code fed it, whether or not something waits for that event, see the table above. It makes the request up to four times and logs when every attempt failed. Two paths of a
catch-up also ask for the delete once the handover has started failing. A catch-up whose marker write completes after
another failure started it failing asks for the delete of the marker it just wrote. A catch-up that fails on a handover
that is already failing asks for it again when its marker write may have been sent, since a write that errored can still
be stored after the first delete. The reactor push model keeps `markersNotYetDeleted` from 0.34.0, as "What a reactor
catch-up start replays" describes. When the checkpoint stored under the id is not a global position, such as a durable
subscription's resume token, the catch-up fails naming the id and the backstop deletes nothing, since that checkpoint is
not the catch-up's to delete. A durable subscription's checkpoint that is a global position passes that check and is
deleted like a marker, which is one more reason an id must not be shared.
[#1552](https://github.com/johanhaleby/occurrent/issues/1552) tracks delivering the fed-back events before the marker is
written, as `BlockingHandover` does, which would let the marker move on under steady fed-back traffic.

### The replay callbacks

`ReplayAware` and `ReactiveReplayAware` keep their 0.34.0 meaning. On the blocking stack every replay is from the
beginning, as in 0.34.0. On the reactor stack a start is one of three kinds:

* No replay. `goLive()` replays nothing and sends none of these callbacks, as in 0.34.0.
* A replay from the beginning, when the start finds no marker or an `unconfirmed:` value, or when the push model skips
  its marker read after a failed delete, see "What a reactor catch-up start replays". The view gets `replayStarted()`, then
  `replayCompleted()` or `replayAbandoned()`, and `alreadyDeliveredByReplay()` for a live copy of an event the replay
  delivered.
* A replay after a stored position. Its events reach the view the way live events do, and none of these callbacks is
  sent.

`ReactiveHandover` keeps calling the source's callbacks on every replay, so the decision sits in each reactor source.
`RecordingReactiveUpdate` deletes every append it has recorded for the projection after `replayStarted()`, so sending
it for a replay after P would drop the records of appends the view still holds. The price is the per-event writes
"Markers that 0.34.0 stored" describes.

A replay after P is plain delivery for the applied-append recorder too. Outside a catch-up the recorder records every
append the projection applies, so it records each append such a replay applies. This amends ADR 132 decision 6 for the
reactor stack. Its rule keeps the recorder from recording while any replay reads its history, and on the reactor stack
it now covers only a replay from the beginning. A replay after P delivers the events after the stored position, which is
the volume the same projection records when it handles them live. Both MongoDB stores upsert one document per projection
id and append id, so an append the projection recorded before the restart costs one more write and adds no document. A
new document is written for each replayed append that has no record yet, which on the first 0.35.0 start can be most of
the appends, and the TTL index on `recordedAt` removes them as it removes every other record.

The `CatchupListener` that `listenForCatchup` gives a push model follows the same rule on the reactor stack. The reactor
push model sends `catchupStarted`, `historyRead` and `alreadyDeliveredByReplay` only for a replay from the beginning. A
start that replays after P sends none of them for itself. Before it replays, it sends `historyRead` for a replay from
the beginning that a stop, a cancel or a failure cut short, and a start that replays from the beginning does the same
before its own `catchupStarted`. So every `catchupStarted` the listener hears is followed by exactly one `historyRead`
for the same replay once a later start of the id replays. A replay cut short by a shutdown, or one no later start follows, gets no
`historyRead`, since the model delivers nothing for the id after it. A recorder that listens there, as the reactive
Spring Boot starter's does, then keeps its records over a restart that replays after P, and a wait for an append the
projection applied before the restart can still finish. In 0.34.0 every reactor start sent `catchupStarted`, and the
recorder deleted those records. The blocking push model keeps sending both on every start, as in 0.34.0, including a
start that finds the marker and replays nothing, so there they tell the listener that a catch-up has begun, not that the
view is rebuilt.

### What was tried and dropped

An earlier version of this ADR kept the marker as a completion flag on both stacks and fenced it. A generation per
subscription id changed only on a forget, and a marker read as present only while the generation it was saved under
was the current one. It lived behind a new `CatchupMarkerStorage` interface, with a conformance suite, and every
marker-writing constructor took that type. MongoDB raised the generation with `$inc` and then switched to random
generations, wrote the forget with `w: "majority"` and `j: true`, and refused to forget on a server without
journaling. Redis kept the generation in a hash next to the checkpoint and wrote a random token.

That design needs a forget that stays done once acknowledged. `InMemoryCheckpointStorage` keeps one, and a restart
loses every marker it holds anyway. The MongoDB and Redis storages can't promise one, and the reactor forget can give
up:

* Redis acknowledges a write before its replicas have it, so a failover loses an acknowledged forget. `WAIT` would
  narrow the window, and the Redis documentation calls it best effort.
* MongoDB's in-memory storage engine acknowledges `j: true` without a journal, and a replica set with an in-memory
  voting member must set `writeConcernMajorityJournalDefault` to `false`, so a majority write can roll back. The store
  can't tell which engine the server runs.
* `ReactiveHandover`'s failure forget retries three times and then only logs, so the marker stays.

Each of those losses skips a replay and loses events on the reactor failure path, and the fence also broke the API of
every third-party `CheckpointStorage` and needed a rolling-upgrade precondition.

### Alternatives not chosen

* The fence above.
* A done flag on both stacks, as in 0.34.0. On the reactor stack a marker write that the store applies after the
  failure delete makes a start that reads it skip its replay and lose the event whose delivery failed, which is #1150.
* A resume position on both stacks. The blocking stack has no failure delete for it to fix, and restarts would replay
  events, push sagas included.
* A watermark that moves with each applied delivery. ADR 62 rejects it, since a missing position can be a hole or a
  gap.
* A tombstone at the subscription id after a forget. On MongoDB, `NativeMongoCheckpointStorage.exists(id)` in 0.34.0
  matches on `_id` alone, so a 0.34.0 node would read the tombstone as a marker during a rolling upgrade.
* The write version as the fence. Under competing consumers a cancel followed by a new subscribe under the same lease
  gives both the same token, so `notOlderThan(leaseToken)` accepts both writes or refuses both.
* No marker at all, so every start replays the whole history. It is the safest, and it makes every restart of a large
  projection replay everything, which is what the marker exists to avoid.

## Consequences

* The two stacks give the same `CheckpointStorage` entry two meanings. Code that reads a catch-up marker has to know
  which stack wrote it.
* On the blocking stack a `position:<n>` marker means what it did in 0.34.0. The push model saves the unconfirmed form
  before it and replays the history when it finds that form. The cancel contract in the next bullet changes too. A cancel
  delete that the store loses, after a Redis failover or on a MongoDB member with the in-memory engine, or a marker write
  the store applies after that delete, makes a later subscribe of the same id skip its replay when a `position:<n>`
  marker is what stays stored. 0.34.0 had the same gap and promised a rebuild anyway. Once a rebuild means a new
  subscription id, the same id is only ever subscribed again to resume, and the gap costs nothing.
* On the reactor stack a start that reads a `position:<n>` marker replays after it, per event, without the replay
  callbacks. After a
  restart a view can apply again events the live feed delivered before the restart, since the de-duplication cache is
  in memory. The at-least-once contract already allows that, and a projection has to tolerate it. The first 0.35.0 start
  that reads a 0.34.0 marker can replay most of the history.
* `cancelSubscription(id)` no longer guarantees a full replay on the next subscribe, on either stack. The cancel still
  deletes the marker as clean-up, and a delete that is lost makes the next subscribe skip its replay on the blocking
  stack when a `position:<n>` marker stays, and a reactor subscribe that reads a position resumes after it. That is a breaking change for the changelog
  on both stacks, and the 0.35.0 migration guide has to tell users to take a new subscription id for a rebuild, with the
  push `@Saga` caveat from "Cancel". The javadoc that promises the rebuild changes with it: `CancellableSubscriptions`
  on both stacks and the class javadoc of both `CatchupThenPushSubscriptionModel`s, and on the documentation site the
  push subscription pages.
* `CheckpointStorage` is unchanged. The reactor stack reads an `unconfirmed:` value as no marker, and any other stored
  value as a global position, either the `GlobalCheckpoint` it saved or the `StringBasedCheckpoint` form a store reads
  back, as `ReactorCheckpointStorage` does for MongoDB. So a third-party storage keeps working as a reactor marker
  store as long as `read` returns a value `GlobalCheckpoint` can read as the position `save` stored, and returns an
  unconfirmed value with its `unconfirmed:` prefix. A store that loses a marker write, or applies an old one
  after a newer one, costs replays there. "Fed-back events on the reactor stack" says what a lost delete, or a write
  the store applies after a delete, costs. A checkpoint under the id that is neither a global position nor an
  `unconfirmed:` value now fails a reactor catch-up that reads it, which is a breaking change for the changelog.
* A subscription id must not be shared between a durable subscription and a catch-up-then-push model or a projection
  feed, on either stack, and the migration guide has to say so.
  [#1564](https://github.com/johanhaleby/occurrent/issues/1564) is about a key space for markers that would lift that.
* The reactor push model's `CatchupListener` hears a catch-up only when it replays from the beginning. The blocking
  one still hears every start.
* A reactor catch-up writes no marker while an event its handover's own code fed back, and its replay did not
  deliver, waits in the live feed. A feed whose `catchUp()` runs again after `goLive()` under steady fed-back traffic
  can keep an older marker stored, or none, so a restart can replay more, until
  [#1552](https://github.com/johanhaleby/occurrent/issues/1552) delivers those events before the marker as the
  blocking stack does.
* A fed-back event needs a durable path of its own, a broker copy or a handler that feeds it again when the event
  that triggered it is delivered again, or a feed that runs on more than one replica can lose it. 0.34.0 has the same
  gap. The javadoc of the reactor `CatchupProjectionFeed`, `DomainEventFeed` and push model and the migration guide
  have to say so.
* The reactor stack still asks for the marker's delete on some failures, as in 0.34.0, as a backstop, and "Fed-back events on
  the reactor stack" lists which. When that delete fails, the reactor push model's next catch-up of the id in the same
  process tries it again and replays from the beginning, as in 0.34.0, unless a delete or a marker write of that model
  succeeds first.
* ADR 62 is amended for the reactor stack. It calls the marker a one-shot catch-up-complete marker that is not a
  moving resume watermark, calls the catch-up one-time and run once per subscription id, and says the catch-up always
  replays from the beginning. Those hold on the blocking stack. On the reactor stack a `position:<n>` marker is a resume
  position, so a later catch-up under the same id replays the events after it, as "What a reactor catch-up start replays"
  describes. ADR 62's Status section points here, and its body is unchanged.
* ADR 177's marker order is amended for the reactor stack. Step 1 reads the marker on both stacks, apart from the
  push-model case "What a reactor catch-up start replays" lists. The blocking stack writes it after the drain. The
  reactor stack, when it saves H, saves `unconfirmed:position:H` before the drain on purpose and `position:H` after it,
  so [#1293](https://github.com/johanhaleby/occurrent/issues/1293) item 31 no longer applies to the reactor stack.
* The reactor push model still takes no `CheckpointWriteVersionSource`
  ([#1293](https://github.com/johanhaleby/occurrent/issues/1293) item 29), so its marker writes pass `any()`. Nothing
  here depends on it.
