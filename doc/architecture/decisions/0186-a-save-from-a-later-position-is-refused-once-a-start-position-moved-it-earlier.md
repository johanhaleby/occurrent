# 186. A save from a later position is refused once a start position moved it earlier

Date: 2026-11-26

## Status

Accepted. Amends [ADR 130](0130-a-subscriptions-first-position-race-resolves-by-order-not-by-write-order.md), whose
earliest position wins the first-position race but which says nothing about the node that already delivers from the
later one.

## Context

Node H stores its first position P_H and its version v with it, and starts delivering from P_H. Node B then starts the
same subscription live at P_B, earlier than P_H. B's `ifAbsent()` write of P_B is refused, and the two-argument
`resolveFirstCheckpointRace` writes P_B over P_H, as ADR 130 decided. It keeps the stored version v, since B has no
version of its own to store.

H's change stream still reads from P_H. Its next save is `notOlderThan(v)`, which the stored v allows, so it writes a
position after P_H over P_B. No node delivers the events between P_B and P_H. They stay undelivered until a checkpoint
that isn't an operation time is stored, because the two-argument resolve compares only operation times.

The Spring Boot starters read P_B when the event store bean is created, and ask whether a checkpoint is stored only
when the subscription registers. When H stores P_H and then the resume token of a delivered event between those two
reads, B sees a checkpoint stored, its `ifAbsent()` write is refused, and the two-argument resolve answers empty for
the resume token. B then keeps H's resume token and starts from it, and no node delivers the events between P_B and
P_H either.

## Decision

1. When the two-argument `resolveFirstCheckpointRace` of a MongoDB checkpoint storage writes over a stored checkpoint,
   it stores a `positionMovedEarlier` field with the checkpoint. The native, Spring and reactor storages share this
   through `MongoCommons`. The Redis and in-memory storages keep the default resolve, which writes nothing.
2. A `notOlderThan` write of a resume token or an operation time is refused while that field is stored. The refusal is
   the released `CheckpointWriteConditionNotFulfilledException`, with a stored version that isn't newer than the
   version of the write. A write of a catch-up or generic checkpoint is not refused, since it doesn't go on from a
   change stream position.
3. Any write that replaces the stored checkpoint removes the field. So does `storeWriteVersion`, which is how a resume
   and a subscribe at the model default store their version, and so do the three-argument
   `resolveFirstCheckpointRace` and `resolveFirstCheckpointRaceWithoutCreatingACheckpoint` when they keep the stored
   checkpoint.
4. The blocking `DurableSubscriptionModel` tells its `StartRefusalListener`s about a refused event or quiet save
   through `handleStoredPositionMovedEarlier`, or logs an error when none is added, and throws the refusal on. That
   ends delivery in the MongoDB subscription models. It doesn't resume the subscription itself.
5. The blocking `CompetingConsumerSubscriptionModel` pauses a reported subscription and resumes it while it holds the
   lease. The plain resume stores this node's version with the stored checkpoint and replays from P_B. The node stays a
   lease candidate throughout.
6. A resume at a position, in `DurableSubscriptionModel` and in the stream catch-up model, and the position a
   `DurableSubscriptionModel` stores after a lost history, are refused the same way. They store this node's version
   with the stored checkpoint first through `storeWriteVersion` and write once more, since nothing else would remove
   the field. When the wrapped model's resume then throws, `DurableSubscriptionModel` puts back the checkpoint
   `storeWriteVersion` answered, which is P_B, and not the checkpoint it read before the write, which a node that
   stored P_B after that read would lose.
7. A MongoDB checkpoint storage stores a `lineageOrigin` field with a checkpoint, the operation time of the first
   position its delivery started from. A write over nothing stored sets it to the operation time it writes, and
   stores none when the checkpoint it writes isn't an operation time. The exception is a `ReactorCheckpointStorage`
   save over nothing stored of the checkpoint that storage last read for the id with a `lineageOrigin`, which stores
   that origin with it. A read that answers nothing, or a checkpoint without one, doesn't change what the storage
   remembers for the id. It remembers at most 1024 ids, and drops first the id whose last save, or last read that
   found a `lineageOrigin`, came longest ago. A first-position race that writes an operation time as its candidate
   sets it to that operation time. Every other write keeps the stored one. A checkpoint an Occurrent version before 0.35.0 stored has none.
8. Both `resolveFirstCheckpointRace` methods of the MongoDB storages count a stored resume token or generic checkpoint
   whose `lineageOrigin` is later than the candidate's operation time as a later first position, and write the
   candidate over it. The two-argument one stores `positionMovedEarlier` with it, as for a later operation time. A
   stored checkpoint without `lineageOrigin` is compared as in 0.34.0.
9. A subscribe of the blocking `DurableSubscriptionModel` at `StartAt.checkpoint(..)` of the stored checkpoint stores
    this node's version with it through `resolveFirstCheckpointRaceWithoutCreatingACheckpoint`, with that checkpoint
    as the candidate. That method orders the stored checkpoint and the candidate as the three-argument
    `resolveFirstCheckpointRace` does, and writes nothing when nothing is stored. The model then starts from the checkpoint that call answers.
    When another node's two-argument resolve wrote an earlier checkpoint between the model's read and the call, the
    call keeps that earlier one, and a start from the checkpoint the model read would let B's saves move the stored
    checkpoint past the events between the two. A subscribe of an id the model already runs or holds paused stores no
    version, since the wrapped model refuses it as a duplicate, and the version would remove the field while the running
    subscription saves from a later position.
10. When the field refuses the `notOlderThan` save that `ReactorDurableSubscriptionModel` makes after a subscribe took
    over the checkpoint delete of a cancel of the same id, the model logs a warning, stores nothing and goes on
    delivering. When the field refuses the takeover's write of the checkpoint the delete read, or of the position the
    subscription starts from, the model stores the version of that write with the stored checkpoint through the new
    reactor `CheckpointStorage.storeWriteVersion`, which `ReactorCheckpointStorage` implements as the blocking MongoDB
    storages do, and the subscription starts from the checkpoint it answers. A refusal with a newer stored version is
    handled as before.

A version bump, a compare-and-set of the stored position, and never moving a position stored with a version earlier were
considered and rejected.

## Consequences

The events between P_B and P_H are delivered once H resumes from P_B. Those after P_H are delivered again.

A subscription without `CompetingConsumerSubscriptionModel` stops delivering at the refused save, with an error in the
log, until something pauses and resumes it.

A save with `any()`, which a `DurableSubscriptionModel` without a version source writes, isn't refused and removes the
field. Such a node has no fence against an older lease either. The reactor `ReactorDurableSubscriptionModel` saves an
event's checkpoint with `any()`, except after a subscribe took over the checkpoint delete of a cancel of the same id.
That save is `notOlderThan` the version the takeover writes, and if the refusal failed the delivery,
`ReactorMongoSubscriptionModel` would retry it, and run the handler for the same event again, for as long as the field
stays stored. A save once more with `any()` would store a position after P_B and replace a checkpoint another writer
stored at a higher version in between, so item 10 stores nothing, and P_B stays stored with the field until B's
next save. The cancel's delete is conditional on the version it read, which is below the takeover's. When B stores
P_B over the checkpoint the delete read, P_B keeps that version, and the field refuses the takeover's write back and
its write of the start position, so without the version item 10 stores, the delete would still remove P_B. On the reactor stack B starts from P_B, the checkpoint the first-position race settled, so B delivers the events between P_B and
P_H. When B stops
before it has delivered them all and a save of H's is the last one stored, B's next start resumes after P_H, and no
node delivers the events between P_B and P_H that B hadn't reached. On the reactor stack 0.34.0 skips those events the
same way, and
[#1598](https://github.com/johanhaleby/occurrent/issues/1598) tracks it, with a replay from P_B as the blocking stack
runs one.

Under `CompetingConsumerSubscriptionModel` the blocking starter starts B at the model default, which reads the stored
checkpoint once B holds the lease. With `occurrent.subscription.competing-consumer.fence-checkpoints=false` the
starter's version source answers no version, so H saves with `any()`. H's next save then writes a position after P_H
over P_B, and no node delivers the events between P_B and P_H.

When a cancel on another node deletes the checkpoint between the model's read and the call of item 9, the call writes
nothing. B then starts at its start checkpoint without a version, as in 0.34.0, and the first checkpoint save of an
event B delivers stores the version. That save is of a resume token over nothing stored, so it stores no
`lineageOrigin`, and the race below stays open for it. The call could store B's start checkpoint with its
`lineageOrigin` there, but that would store the checkpoint the cancel deleted again. `storeWriteVersion`, which a
subscribe at the model default calls, writes nothing when nothing is stored either.

An ordinary restart keeps its stored checkpoint, since the `lineageOrigin` of a checkpoint stored before the restart
is earlier than the live start the restart reads. A `lineageOrigin` that is later than the real first position would
only deliver events again. One that is earlier would keep a checkpoint that skips events, so a write sets it only
from an operation time it writes, or from the `lineageOrigin` that `ReactorCheckpointStorage` read with the
checkpoint it saves.

The race where B's `ifAbsent()` write is refused and the two-argument resolve answers empty for the checkpoint H
stored stays open for any stored checkpoint that isn't an operation time and has no `lineageOrigin`, since neither
resolve can order it. B keeps it, and when B starts from it, the events between P_B and the first position of the
delivery that stored it are skipped. A node on 0.34.0 stores every checkpoint without `lineageOrigin`, since it
rewrites the whole document. A node on 0.35.0 stores one that way whenever it writes a resume token or a generic
checkpoint over nothing stored, apart from the `ReactorCheckpointStorage` save item 7 names, and a resume token or
generic checkpoint written over a checkpoint stored without one keeps none. One example is a first checkpoint that
is a resume token, such as the first event save of a subscribe at an explicit `StartAt.now()`, which records no first
position.

A cancel on a third node that deletes the checkpoint while H goes on delivering puts H's next write over nothing
stored. When that write isn't of an operation time it stores no `lineageOrigin`, and H's writes after it keep none.
Examples are the save of an event's resume token, a quiet save, and a `resumeSubscription(id, startAt)` at a resume
token. The native and Spring storages pass no origin with any write, and `ReactorCheckpointStorage` passes one only
for a checkpoint it read with one, which the resume token of a new event isn't. When B's `ifAbsent()` write is refused
after such a write, B keeps H's checkpoint, and no node delivers the events between P_B and P_H. The restart after a
lost history writes an operation time, so it stores that operation time as the origin. The write back of a resume
token after a delete takeover in `ReactorDurableSubscriptionModel` stores none either once that storage has read the
id with a different checkpoint stored with a `lineageOrigin`, or has dropped the read from its memory, before the
write back. Closing it for a cancel on another node needs the model to pass the origin of its delivery with every
save of a new checkpoint, a change to the `CheckpointStorage` save contract that this decision doesn't make.

A checkpoint storage that can't compare positions, such as `SpringRedisCheckpointStorage`, would keep the stored
checkpoint.

The `notOlderThan` contract of the MongoDB storages, released in 0.33.0, refuses a write it allowed before. The
two-argument `resolveFirstCheckpointRace`, released in 0.34.0, now writes over a stored resume token or generic
checkpoint whose `lineageOrigin` is later than the candidate, where it used to answer empty. No API changes for either,
so the changelog lists both as changes of behaviour shipped in 0.34.0, with a section in the upgrade guide.
