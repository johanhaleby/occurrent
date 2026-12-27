# 199. An in-memory subscription holds an event whose retries gave up

Date: 2026-12-26

## Status

Accepted. Supersedes in part [ADR 78](0078-deterministic-in-memory-subscription-drain.md), whose sections "Done is
counted, not inferred from the queue" and "A throwing handler is waited out" no longer describe the drain. The rest of
ADR 78 still applies. Refs [#1098](https://github.com/johanhaleby/occurrent/issues/1098).

## Context

In 0.34.0, when the `RetryStrategy` of an `InMemorySubscriptionModel` subscription gave up on an event, the exception
ended the pool thread that ran the subscription. Occurrent logged nothing, and only the JVM's default handler for
uncaught exceptions printed the stack trace to standard error. The model still listed the subscription, `isRunning(id)` answered
`true`, and `accept(..)` kept queueing events for a thread that no longer existed. `waitUntilAllEventsProcessed` returned
normally, because ADR 78 lowered its count in a `finally` once the retries were exhausted. A test that wrote an event
whose handler kept failing passed its wait, and the event was gone.

The matcher of a subscription's filter ran inside `accept(..)` on the caller's thread, outside the retry strategy. The
drain polled a count every millisecond, and an event admitted while a test waited extended that wait.

## Decision

**Each subscription keeps its events in order and holds the first one until it settles.** An event settles when the
matcher answers `false`, when the action returns, or when the action throws `AttemptNotMade`. When the retry strategy
gives up on the matcher or the action, or one of its listeners throws, the subscription holds the event. It logs once at
`ERROR` and calls the action no more. A hold on the action (`HANDLING`) stops only the action, so the matcher keeps
running on the events behind the held one, in order. An event it rejects settles at once, and an event it accepts waits
behind the held one until the hold is recovered or the subscription is cancelled. A hold on the matcher (`MATCHING`)
stops the matcher too, and the events behind the held one wait unmatched, in order. If the matcher gives up on an event
behind a hold on the action, the subscription doesn't enter a second hold. It logs that at `ERROR` and stops matching
until the hold is recovered, and then matches that event again with a new round of retries.

`InMemorySubscription.hold()` returns the `Hold`, with the stage that failed (`MATCHING` or `HANDLING`), the event and
the cause. `Hold.recover()` starts a new round of the retry strategy at that stage. It answers `ACCEPTED` the first time,
`ALREADY_REQUESTED` for any later call on the same `Hold`, and `CANCELLED` once the subscription is cancelled. A recovery
is bound to the `Hold` it was called on, not to the subscription id, so a caller that recovers a hold it read earlier
can't start a round for a later hold it never saw.

**The matcher runs on the subscription's own thread, never on the publishing thread.** `accept(..)` admits events
without filtering them, and the subscription's thread calls the matcher under the retry strategy. A match is remembered
for the event at the head, so a recovery at `HANDLING` doesn't call the matcher again.

**`isRunning(id)` answers `false` while the subscription holds an event.** `isPaused(id)` still means that someone paused
it, and `accept(..)` still admits events to a held subscription that isn't paused.

**Each subscription runs on a platform thread of its own,** and the model publishes a subscription only once that thread
has started. A held subscription keeps its thread for as long as nobody recovers it, so a thread from a pool the caller
passed in would stay taken for that long. The constructors that took an `ExecutorService` and a queue supplier are
removed. Occurrent's own tests pass a thread factory of their own, an
`org.occurrent.subscription.inmemory.internal.WorkerThreads`, to a protected constructor.

**`waitUntilAllEventsProcessed` covers what was admitted when it was called.** Under the model's lock it records, for
each subscription, how many events had been admitted, and it returns once each subscription has settled that many. An
event admitted later doesn't extend the wait. It throws `IllegalStateException` as soon as a covered subscription holds
an event, with the hold's cause as its cause, and when a covered subscription is cancelled with covered events still to
settle. A timeout names the busy subscriptions and the latest failure of a retry still under way. The subscriptions
signal the wait as events settle, so it no longer polls.

### Rejected: recovering by subscription id

`model.recover(id)` is shorter to call, and it can't tell which hold the caller looked at. A recovery that arrived after
the event had failed again would start a round for a failure the caller never saw.

### Rejected: dropping the event and going on

That keeps the subscription going, and the event is lost. It's the 0.34.0 behaviour with a log line added.

## Consequences

- The default retry strategy, `RetryStrategy.fixed(200)`, retries forever, so a failing event never holds under it. The
  failure shows only in `InMemorySubscription.retryCause()` and in the timeout message of the wait.
- A held subscription keeps events admitted behind the held one in memory until it's recovered or cancelled. Under a
  hold on the action, those are the events its filter accepted and the ones not matched yet, and an event the filter
  rejects is dropped once matched. Under a hold on the matcher, it keeps all of them.
- The worker threads aren't daemon threads, like the cached pool before them. `shutdown()` waits 5 seconds for them and
  then interrupts the ones still running.
- A matcher that throws now holds its event at `MATCHING` once the retries give up, where 0.34.0 threw out of
  `accept(..)`.
- `subscribe(..)` is still declared to return `Subscription`, so a caller casts it to `InMemorySubscription` to reach
  `hold()`. A covariant return type would break the many subclasses in Occurrent's tests that override `subscribe`.
- This is the first of three layers for #1098. `ManualStartSubscriptionModel`, the catch-up wrappers and
  `CompetingConsumerSubscriptionModel` don't pass a hold on yet, and the Native MongoDB part of #1098 is separate.
