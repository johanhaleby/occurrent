# 196. MongoDB event stores check the position counter at startup

Date: 2026-12-20

## Status

Accepted. Amends the startup counter check in [ADR 136](0136-a-store-reports-damage-it-caused-and-never-repairs-it-by-itself.md).

## Context

DCB reads and reads in position order stop at the position counter. If you copy an event collection without
its counter, the store reads the counter as zero and returns none of the positioned events. The next append
can also reserve a position an event already holds.

## Decision

`MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` check the counter whenever they write
positions. At startup the counter must be a nonnegative integer stored as an int32 or int64. It must cover the
highest stored numeric position. A missing counter counts as zero, so a new collection can start without one.
A store can start and replay its events with a valid counter at `Long.MAX_VALUE`.

MongoDB's numeric type query also matches arrays containing a number. The stores exclude arrays before
sorting and taking the first result, so even an array like `[100]` cannot hide the event at position 2
from a check against a counter of 1. Positive infinity exceeds every counter the store can use.
The stores read the highest position before the counter on the primary because writers reserve a
position before storing the event. They compare the two values at majority read concern so a raise awaiting
replication cannot make startup pass. They repeat the comparison at local read concern because an append
increments the primary's current counter.

The local counter must also be at or above the counter read at majority. A consumer can keep its checkpoint
after you delete the event at that position. The stores compare the counters even when no positioned events remain.

Each comparison with the highest position uses two separate reads without a transaction, so the check also
runs on a standalone server.

The reservation checks the remaining range in the same MongoDB operation that increments the counter. When that
update matches nothing, the store tries to create the counter with the last position of the batch. The upsert
matches only on `_id` and sets the position only on insert.
If the counter already exists or another writer creates it first, the store repeats the increment with the range check.
If the batch cannot fit, the store throws `IllegalStateException` before it changes the counter or writes an event.

`requireRepairedEvents` checks event positions and tag fields. Startup can accept a lowered counter once it
reaches a majority and still covers the stored positions. A repair needs trusted records that bound every position
a consumer recorded and every value the counter ever held before anyone changes the counter. If those records
are missing, the writers stay stopped. [Update-event repair runbook](../../runbooks/update-event-repair.md#position-counter-repair).
