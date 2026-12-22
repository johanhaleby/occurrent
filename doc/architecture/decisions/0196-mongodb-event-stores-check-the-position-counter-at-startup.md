# 196. MongoDB event stores check the position counter at startup

Date: 2026-12-20

## Status

Accepted. Amends the startup counter check in [ADR 136](0136-a-store-reports-damage-it-caused-and-never-repairs-it-by-itself.md).

## Context

DCB reads and reads in position order stop at the position counter. If you copy an event collection without
its counter, the store reads the counter as zero and returns none of the positioned events. The next append
can also reserve a position an event already holds.

## Decision

`MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` check the counter at startup if they
write positions or if `requireRepairedEvents` is on. At each read concern, a stored counter must be a nonnegative
BSON int32 or int64 and at least as high as every position visible at that read concern. A missing counter counts
as zero, so a new collection can start without one.

The stores also compare positions stored as integer strings. They parse the integers exactly, so `"10"`
is above `"9"`, and a string holding an integer above `Long.MAX_VALUE` exceeds every valid counter.

MongoDB's numeric type query also matches arrays containing a number. The stores exclude arrays before
sorting and taking the first result, so even an array like `[100]` cannot hide the event at position 2
from a check against a counter of 1. Positive infinity exceeds every valid counter.

The stores read the highest BSON numeric position and the string positions before reading the counter on the
primary because writers reserve a position before storing the event. At majority read concern, a counter raise
that has yet to reach a majority cannot satisfy the check. The stores repeat the comparison at local read concern
because an append increments the primary's current counter.

The local counter must also be at or above the counter read at majority. A consumer can keep its checkpoint
after you delete the event at that position. The stores compare the counters even when no positioned events remain.

The stores run the position and counter reads as separate queries without a transaction, so the check also runs
on a standalone server.

A store can start and replay its events with a valid counter at `Long.MAX_VALUE`.

The reservation checks the remaining range in the same MongoDB operation that increments the counter. When that
update matches nothing, the store tries to create the counter with the last position of the batch. The upsert
matches only on `_id` and sets the position only on insert.
If the counter already exists or another writer creates it first, the store repeats the increment with the range check.
If the batch cannot fit, the store throws `IllegalStateException` before it changes the counter or writes an event.

Stores that write positions check the counter even when `requireRepairedEvents` is off.
Turning it on also requires event positions and tag fields to pass the damage check.

Startup can accept a lowered counter once it reaches a majority and still covers the stored positions. Before
changing the counter, a repair needs trusted records that bound every position a consumer recorded and every
value the counter ever held. If those records are missing, the writers stay stopped.
[Update-event repair runbook](../../runbooks/update-event-repair.md#position-counter-repair).
