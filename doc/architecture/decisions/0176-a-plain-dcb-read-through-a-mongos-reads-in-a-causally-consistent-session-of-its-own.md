# 176. A MongoDB DCB decision read uses one snapshot

Date: 2026-11-14

## Status

Accepted. Resolves [#1479](https://github.com/johanhaleby/occurrent/issues/1479),
[#1465](https://github.com/johanhaleby/occurrent/issues/1465),
[#1509](https://github.com/johanhaleby/occurrent/issues/1509) and
[#1510](https://github.com/johanhaleby/occurrent/issues/1510). Amends
[ADR 149](0149-the-mongodb-dcb-append-check-compares-each-marker-and-then-the-events-above-it.md) and
[ADR 175](0175-a-conditional-dcb-append-through-a-mongos-queries-the-events-in-a-snapshot-of-its-own.md).

## Context

A plain read is a DCB read without `withVersions()`. It reads the markers of its criteria, which become the consistency
token, then the position counter, then the events. Each of the three is its own operation, and through a mongos nothing
ties them to one point in time.

Take an event E that matches the criteria, whose append has committed on the shard that holds its markers and is still
in flight on the shard that holds the events. A plain read in between gets a token with E's markers and no E. A
conditional append with that token then sees no marker that moved, so the check of ADR 149 and ADR 175 passes it
although E matches. This holds for criteria with tags, and for `DcbCriteria.all()` when E was appended with an `all()`
condition, which increments the `all` marker.

A probe on MongoDB 8.0 with two shards held E's commit on the events' shard while E's marker was visible on the other
shard. In each of three runs:

- The plain read returned a token with E's marker at version 1 and no events.
- A causally consistent session that read E's marker and then the events waited more than 3 seconds while E was held,
  at read concern local and at majority, and returned E 0.19 to 0.35 seconds after the hold was released.
- The same events query with no session returned no events at once.
- With nothing held, the read in a causally consistent session took about 3 ms at read concern local and about 98 ms at
  majority.

In a causally consistent session, every read after the first sends an `afterClusterTime`, the cluster time the
session's previous operation saw, and a shard waits for a transaction still prepared below that time before it
answers. The probe's timings fit that, but it didn't check that E was in the prepared state while held.

ADR 175 considered reading the token and the events in one snapshot transaction, and left #1479 to be decided on its own.

## Decision

A MongoDB DCB read that supplies an append token reads its markers, counter and events in one snapshot. The store
opens a read-only transaction on the primary when the caller has no transaction. A read in the caller's transaction
uses that session, including its own writes. The store verifies the session and transaction settings before using
them. It checks the transaction identity again after reading and before an append reserves positions or writes.

When the append checks a token bound to its transaction, it uses that transaction's snapshot to check the events.
Through mongos this lets the check see the transaction's writes when it compares the token with the events. An append
checking a token read outside the transaction still uses the separate check described in ADR 175 when applicable.

A direct reactive append refuses a Spring synchronization-only scope before it can reserve positions. A MongoDB
transaction already opened by the caller or an executor can still hold the append. This prevents a read in an outer
scope from sharing the session of an append whose cancellation has started a rollback.

An owned read that cannot complete a decision snapshot fails. Position replay can keep its own read settings and
bounds. A replay without a decision snapshot supplies no token the MongoDB stores accept for an append.

## Consequences

An owned decision read pays for a read-only transaction. Upgraders who open MongoDB transactions or customize the
event query must use settings that support a decision snapshot. The
[upgrade guide](../../migration/upgrading-to-0.35.0.md#mongodb-transaction-and-read-settings) lists the settings.

## Causally consistent session

The causal session considered for #1479 can wait for an event when it sees the event's marker at the primary. It
cannot guarantee that a query with its own read preference or concern returns the same view as the markers. It also
still allows the native store to read markers on one session and events on another, and allows an append to reuse a
read token after its transaction has ended.
