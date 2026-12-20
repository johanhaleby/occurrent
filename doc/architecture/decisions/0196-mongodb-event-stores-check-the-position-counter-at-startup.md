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
positions. They refuse a counter whose value is unreadable or below the highest numeric position. A missing
counter counts as zero, so a new collection can start without one.

MongoDB's numeric type query also matches arrays containing a number. The stores exclude arrays before
sorting and taking the first result, so even an array like `[100]` cannot hide the event at position 2
from a check against a counter of 1. Positive infinity exceeds every counter the store can use.
The stores read the highest position before the counter on the primary because writers reserve a
position before storing the event.

`requireRepairedEvents` still checks every event's position and tag fields. Repair a damaged counter before
starting the store. [Update-event repair runbook](../../runbooks/update-event-repair.md#5-you-deal-with-what-could-not-be-repaired).
