# 200. A time-based catch-up reconciles once, up to a count read after the bulk replay

Date: 2026-12-27

## Status

Accepted. Fixes [#2122](https://github.com/johanhaleby/occurrent/issues/2122), for 0.35.0. Amends the re-read loop and
its trade-off in [ADR 14](0014-reconcile-catchup-events-by-insertion-order-to-avoid-loss-under-clock-skew.md), which is
in the 0.34.0 release. Applies to the time-based catch-up in the blocking `StreamCatchupSubscriptionModel`.

## Context

After the bulk replay, the time-based catch-up reads the events written since the replay started, the newest ones in
insertion order, and delivers them before it hands over to live delivery. ADR 14 sized that read with a count and then
counted again after each read, reading the whole delta once more until two counts in a row were equal.

ADR 14 needed that loop because the live start was read after the bulk replay. An event that a concurrent write pushed
out of the read was then older than the live start, so live delivery never delivered it either.
[ADR 144](0144-a-catch-up-checkpoint-keeps-the-live-start-it-read-before-the-replay.md) moved the live start to before the
bulk replay. Every event the delta read can miss now commits after the live start, and live delivery delivers it.

The loop stayed, and a writer that commits one matching event during each read keeps the two counts apart forever. Each
read covers the whole delta from the count before the replay, so each read takes longer than the one before it, which
makes it easier for the writer to stay ahead. The catch-up never hands over, and live delivery never starts. On MongoDB
the live start can also leave the change stream history while the loop runs, and the catch-up then throws the replay
away and starts it again. ADR 14 accepted this as a trade-off on the grounds that a catch-up runs once at startup. Under
a writer that never pauses, it doesn't end.

## Decision

The catch-up reads `count(catchupFilter)` once after the bulk replay, delivers the events between the count before the
replay and that count, in reads of at most `dcbCatchupPositionWindowSize` events each as before, and hands over.

```java
long numberOfEventsToReconcile = eventStoreQueries.count(catchupFilter) - numberOfEventsBeforeStartingCatchupSubscription;
// read numberOfEventsToReconcile in SortBy.natural(DESCENDING) in bounded reads, reverse each, deliver through the cache
```

An event committed after that count is delivered by live delivery after the handover instead of by the catch-up before
it. So is an event that a write between the count and one of those reads pushes out of that read. Both commit after the
live start. The position catch-up already works this way, reconciling once up to the head it reads when reconcile starts.

A catch-up whose start resolves to nothing for the live model works the same way. The model that wraps another stores
nothing, and the innermost model still goes live from the live start, so it delivers what the catch-up did not. ADR 14's
statement that such a catch-up never starts the wrapped subscription doesn't match the code, which subscribes the
wrapped model in this case too.

## Consequences

Positive:

- The catch-up hands over while a writer keeps appending matching events, instead of waiting for the writer to pause.
- The number of reads before the handover depends on the counts before and after the bulk replay, not on how much is
  written after that.
- An approximate count, such as `estimatedDocumentCount` that the MongoDB store returns for `Filter.All`, can no longer end
  the loop early or keep it going. It only decides how many events the one read asks for, and live delivery delivers what
  that read misses.
- When matching events are deleted during the replay, the count understates how many were written and the read asks
  for too few, as ADR 14 describes. Live delivery delivers the ones the read misses, since they committed after the live
  start.

Negative:

- Events committed after the count reach the action after the handover instead of before it. Delivery stays at least
  once and the handover cache still removes most duplicates, but code that looks at what arrived before the handover sees
  fewer of the events written during the replay.
