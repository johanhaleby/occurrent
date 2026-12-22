# 181. A subscription handle throws once the model gives the subscription up, also after it answered that it started

Date: 2026-11-16

## Status

Accepted. Part of [#1502](https://github.com/johanhaleby/occurrent/issues/1502). Amends
[ADR 105](0105-starting-a-model-twice-is-allowed-and-a-subscription-that-has-not-started-says-so.md), whose handle
keeps answering `true` once the subscription has started. Applies to the handles `NativeMongoSubscriptionModel` and
`SpringMongoSubscriptionModel` return, and to a `CompetingConsumerSubscriptionModel` handle over one of them, which
asks the handle it wraps.

## Context

ADR 105 decided that a `Subscription` handle reports on the one start it was created for. Once the subscription has
started, the handle keeps answering `true` from `waitUntilStarted(..)`, also after a pause, a stop or a lost lock race,
and `isRunning(id)` and `isPaused(id)` answer the present.

That rule assumed the subscription stays known to the model after it started. The cases below apply when every
history-loss listener asked about the loss returns normally without taking over or when none is asked.

* With `restartSubscriptionsOnChangeStreamHistoryLost` off, a loss of the change stream's history on a later read
  makes the model refuse the subscription for good. It frees the id and tells the start refusal listeners.
  In 0.34.0 the model removed it the same way and the handle kept answering `true` while the subscription no longer ran.
* With restarts after a loss of history on, a restart from the present that gets no position to open at holds the
  subscription paused until a resume ([#1482](https://github.com/johanhaleby/occurrent/issues/1482)). The handle
  answered `true` there too, though nothing delivers until someone resumes the subscription.

In both cases the application has to act before the subscription delivers again, which is the case ADR 105 says a
handle reports as not started.

## Decision

**A handle answers for its subscription until the model gives the subscription up.**

* When the model refuses the subscription for good, the next `waitUntilStarted(..)` throws the refusal, also after an
  earlier call answered `true`, and so does every call after it. The refusal is an `UnsupportedStartAtException`, the
  same exception a refused start throws.
* When the model holds the subscription paused until a resume, each call throws the reason until a resume starts the
  subscription again.
* A permanent refusal reaches the original subscription handle and every resume handle that has no failure of its
  own. A hold reaches the handles returned up to the held run, also one a resume returned
  for an earlier run, and a later run that starts ends the hold for all of them. A handle a later resume returned
  answers for that later run, so while it opens the handle answers `false` rather than throwing the hold it ends. A
  handle a resume returned for a run that was paused before it started answers for the next run that starts, is refused
  or is held, as the handle `subscribe(..)` returned does. Before, its wait with no timeout never returned.
* If the worker refuses a resume because its MongoDB checkpoint has no operation time or resume token, only that
  resume's handle throws. The subscription keeps its id and stays paused. A rewind paused before its change stream
  opens keeps its fallback even after the model reads the present for it. A plain resume retries the pending rewind.
  If that attempt is refused, it ends the rewind. This also applies if MongoDB reports lost history while the rewind
  opens, a history-loss listener or the restart position lookup fails, and the supplier returns a checkpoint the
  model refuses on the retry. The model restores the paused run so a later resume can wait for earlier deliveries
  to finish.
* The next plain resume tries to open at the last handled checkpoint and continues after it if MongoDB still has
  its history. If every listener asked about lost history returns normally without taking over or none is asked,
  `restartSubscriptionsOnChangeStreamHistoryLost` applies. With it on, the model tries to restart at the present.
  A restart there skips the events between the lost checkpoint and the new start. With it off, the model frees the id
  and `waitUntilStarted(..)` on the original subscription handle and the new resume handle throws
  `UnsupportedStartAtException` with the lost checkpoint.
* If a history-loss listener throws before taking over, the retry strategy decides whether to try again. If it gives
  up, the worker keeps the id without recording a history-loss refusal.
  [Listener retry logs and recovery](../../runbooks/mongodb-subscription-refused-rewind.md#listener-retries-that-give-up)
* A replacement start that returns the pending dynamic `StartAt` itself also ends the rewind if its checkpoint is
  refused. The earlier rewind stays pending if a replacement supplies the refused checkpoint directly or by calling
  `pending.get(ctx)`. A plain resume can encounter the same refusal when it retries that rewind. A start with a valid
  checkpoint bypasses the pending rewind. The refusal never advances the position the subscription has handled.
* A pause, a stop or a lost lock race still keeps the answer `true`, as ADR 105 decided, since the subscription stays
  known and the application or the model can start it again without changing it.
* A cancel or a shutdown ends a hold and frees the id, so a `subscribe(..)` with the same id works again. A handle of
  a subscription that had started answers `true` again, as ADR 105 decided for a stop. A handle of a subscription that
  never started goes on throwing, now an `UnsupportedStartAtException` that says the subscription was cancelled while
  it was held paused and can be subscribed again with the same id, with the hold as its cause. ADR 105 has a cancelled
  catch-up answer `false`, but the waiters of a held subscription were already given the hold, and a later wait
  shouldn't change that answer to a different one.

## Consequences

* A fresh registration can deliver while an old handler is still running because cancel frees the id without
  waiting for it. Before recovering, verify that no old handler or work it handed off can still run.
  Follow the [recovery prerequisites](../../runbooks/mongodb-subscription-refused-rewind.md#recovery-prerequisites)
  before any process exits.
  A checkpoint ahead of the retained state can skip events. Follow the
  [checkpoint edit procedure](../../migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share)
  when keeping that state. For a rebuild, use the
  [rebuild procedure for shared and per-instance read models](../../runbooks/mongodb-subscription-refused-rewind.md#fresh-state-under-a-new-subscription-id).
* A caller that waits on a kept handle, such as a readiness check that calls `waitUntilStarted(Duration.ZERO)`, gets an
  `UnsupportedStartAtException` when the model refuses or holds the subscription as described above. It has to
  catch it and decide what to do, as it already had to for a refused start.
* The answer of a handle and the start refusal listeners now agree, so an application can learn about the refusal from
  either.
* A wrapper that hands out its own handle over one of these models gets the new answer by asking the wrapped handle.
  `CompetingConsumerSubscriptionModel` does, and it also records the refusal it is told about.

## Alternatives considered

* **Keep `true` and point users at `isRunning(id)` and the listeners.** Rejected, since the handle is what the blocking
  Spring Boot starter waits on and what an application that kept it asks, and a `true` for a subscription the model
  forgot reads as healthy.
* **Answer `false` instead of throwing.** Rejected, since `false` means "not yet" and a caller would wait again for a
  subscription that never starts. A refused start already throws, and this is the same refusal.
