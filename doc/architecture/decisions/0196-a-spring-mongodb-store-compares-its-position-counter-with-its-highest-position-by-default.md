# 196. A Spring MongoDB store compares its position counter with its highest position by default

Date: 2026-12-12

## Status

Accepted. Amends section 4 of [ADR 136](0136-a-store-reports-damage-it-caused-and-never-repairs-it-by-itself.md)
for `SpringMongoEventStore` and `ReactorMongoEventStore`. The native `MongoEventStore` keeps what ADR 136 decided.

## Context

ADR 136 made the comparison of the highest stored position with the position counter part of
`requireRepairedEvents`. A store with that setting off starts over a counter below its events. Catch-up and DCB
reads stop at the counter, so they return none of the events above it, and the next append reserves a position an
event already holds. Nothing logs a warning about it.

A counter ends up below the events when someone deletes the counter document, restores or copies events without it,
or runs 0.34.0 with a `prepareCollection` that moved the event collection away from its counter. Before this ADR the
Spring stores refused only the first case by default, a missing counter, which the comparison reads as 0. A counter
at 20 under events up to 100 started.

That missing-counter check read the events and the counter with the read preference and read concern the template or
the hook gave them. On a replica set the counter read could then go to a member that lagged the member that answered
the event read, and see no counter under a first append that was still replicating.

## Decision

`SpringMongoEventStore` and `ReactorMongoEventStore` run the counter comparison whenever they write position,
whether or not `requireRepairedEvents` is on.

1. The store reads the event with the highest numeric position first, then the highest position stored as a string,
   converted to an int64, and the counter document last. A store that writes position hints both event reads on the
   `position` index.
2. It refuses to start when either event read finds a position above zero and the counter document doesn't exist,
   with the missing-counter message.
3. It refuses with a second message, which names both collections and both values, when the counter isn't an int32
   or an int64 at or above zero, when the highest numeric position or the highest string position is above it, and
   when the event that sorts first holds no finite number, such as an array or an infinity.
4. When neither event read finds anything it reads no counter. Under `requireRepairedEvents` it reads it anyway and
   refuses a value no writer stores, as ADR 136 decided.
5. Every startup read goes to the primary, whatever the template or the hook sets. The counter comparison runs twice,
   at local read concern and then at majority, and the store refuses when either run does.

Without string positions each run reads one key of the `position` index for the numeric read and one counter
document, and the string read should read no key, going by the index bounds of its `$type` match. No test counts
those keys. ADR 136 kept the comparison opt in alongside the damage filter, whose cost is a
collection scan, and nothing in the comparison itself costs that much. With string positions the string read fetches
every event that has one, which no test measures on a large collection. Refusing only a missing counter left the other
cases of the same hazard starting.

Every writer raises the counter, with majority write concern, before the position it reserved becomes visible, and
nothing lowers it. On one primary a read at one read concern sees a state that only grows, so the counter read sees at
least what the event reads saw, and a store with an append in flight starts. That ordering is inferred from the
writers, and no test runs an append between the reads. The store's own counter read before a catch-up already reads
on the primary with majority read concern.

The run at local read concern sees a counter that a write on the primary lowered before a majority has that write,
which a majority read alone still reads as the old value. The run at majority sees a counter that only the primary
has raised, which a rollback can take back. A test lowers the counter with snapshotting turned off and shows the
first case refused, and no test builds the second.

The comparison proves what those reads show on the primary at local and at majority read concern. That is a missing
counter, a counter of the wrong type, or a counter below the highest numeric position or the highest string position
that converts to an int64. It can't see a counter lowered after startup, or a position a consumer recorded that no
stored event holds, such as one from a reservation whose append failed. Occurrent's own writers raise the counter before a position becomes visible and nothing in
Occurrent lowers it, so a counter that ends up below a position needs a write from outside Occurrent, such as a
restore or a copy. 0.34.0 refused none of them by default.

An array holding a number matches the event read and can sort first, and the comparison can't take one number from
it. Refusing such an event means no array hides a scalar position above the counter. No Occurrent writer stores an
array position.

## Consequences

- A store whose counter is missing, of another type or below the highest numeric position or the highest string
  position doesn't start. Step 5 of the update-event repair runbook says how to raise the counter, with the writers stopped.
  A running writer reserves with an increment that creates a missing counter, so it can append into the gap below a
  low one. The 0.34.0 runbook called those updates safe while the application runs, and 0.35.0 corrects it.
- A position stored as a string, which a 0.33.0 `updateEvent` could leave behind, makes the store log a warning, and
  one that converts to an int64 above the counter makes it refuse to start too. A string that converts to no number
  is compared with nothing. Run the repair, or set `requireRepairedEvents`, to have it refused.
- Not verified: that MongoDB's `$convert` accepts every string the stores' `Long.parseLong` reads as a position.
- A counter that is above every stored event but below a position a consumer already recorded passes. The runbook
  raises such a counter with `$max`, and copying the live counter after the writers stop avoids the case.
- With `requireRepairedEvents` on, a wrong counter gives the second message instead of the damaged-events one.
- A store with an array or an infinite position that sorts first refuses to start by default. In 0.34.0 it started
  with the setting off.
- A store that writes position needs a primary for these reads at startup. It needs one already to create its
  indexes.
- Not verified: across a failover between the reads, a new primary may answer the second one from an older
  majority state for a moment. A store built then can refuse a layout Occurrent wrote. The refusal writes nothing.
- Not verified: how many index keys the hinted read walks on a large collection whose top positions are arrays.
