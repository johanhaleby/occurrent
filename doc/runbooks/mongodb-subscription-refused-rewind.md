# MongoDB subscription recovery after a refused rewind

This applies to `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`. When `resumeSubscription(id)`
retries a pending rewind and its checkpoint has no MongoDB operation time or resume token,
`waitUntilStarted(..)` throws `UnsupportedStartAtException` on that resume's handle. The rewind ends and the
subscription stays paused.

## Recovery choice

Decide whether the subscription must deliver every event after its last handled checkpoint before you call
`resumeSubscription(id)`.

* If every event is needed, use [catch-up recovery](#catch-up-recovery) with the application's completion tracking.
  If you can't verify what finished, use the [rebuild procedure](#recovery-without-completion-tracking).
* If skipping events is acceptable, wait for any work the handlers handed off to finish before calling
  `resumeSubscription(id)` on the MongoDB model. The model tries the last handled checkpoint even when automatic
  restarts are enabled. If MongoDB opens it, delivery continues after it. If you can't verify which handed-off work
  finished, use [recovery without completion tracking](#recovery-without-completion-tracking).

## Catch-up recovery

To replay into existing state, you need application-owned tracking that can account for every old handler and the
work it handed off. If the application can't confirm completion, follow
[recovery without completion tracking](#recovery-without-completion-tracking).

1. On every instance that ran the subscription, pause any old registration that's still running. Keep old
   registrations paused and prevent any instance from starting one while you recover.
2. Stop admitting new work for that subscription id on every instance. For example, close the application gate that
   registers each delivery as in progress before it can write or queue work. A delivery refused by the gate must
   stay eligible for replay.
3. Keep the workers that finish accepted work running. On every instance, match each accepted delivery for the
   subscription id to a completion record that covers the handler and any work it sent to other threads or services.
   Include deliveries from earlier runs and reconcile any partial writes or side effects.
4. Once the records account for all accepted work, record the last position in the event store through which the
   consumer has applied every event it subscribes to. If it has already applied events after that position, check
   that it can handle them again. If you can't find a safe position, use the rebuild procedure below.
5. If several instances share a saved checkpoint, stop them all before changing it. Otherwise, cancel any old
   registrations that still exist. Subscribe with a catch-up model from the recorded position and let it replay
   the event store before it starts live delivery.
   [Catch-up registration examples](../migration/upgrading-to-0.35.0.md#how-to-recover)

These steps apply even with one instance. `pauseSubscription(id)` waits at most 1 second for the current run's
handler. `cancelSubscription(id)` frees the id without waiting for the handler.

The native model and the Spring model with its own executor wait up to 5 seconds for the executor to finish. If
the wait expires, they ask the executor to interrupt running tasks. If you supply the Spring model's executor,
your application manages its shutdown.

Neither model logs that all handlers finished. Work handed off to a separate process can continue after the
subscription process has exited.

## Recovery without completion tracking

1. Disable the old registration on every instance and verify that the old processes have exited. If the replacement
   shares any destinations with the old subscription, verify that old jobs and requests have finished or can no longer
   write there. For a read model, you can rebuild in a separate collection that the old jobs can't write to.
2. Before replaying, account for effects that could happen twice, such as commands, payments or messages. Reconcile
   them or make repeating them safe.
3. To keep every event, register a catch-up subscription under a new id and replay from the beginning into fresh
   state. Build the new state from the event store and keep the old state and checkpoint until you can switch over.
   [Catch-up registration examples](../migration/upgrading-to-0.35.0.md#how-to-recover)
4. Switch over once the replacement has caught up. This reads the full event history and needs fresh storage for the
   new state.

If skipping events is acceptable and the old work can no longer affect the replacement, you can start a fresh
registration with `StartAt.now()`. Use a new id so it doesn't pick up the old checkpoint. The new registration skips
events between the last handled checkpoint and its new start position, and it won't repair any partial effects
left by old deliveries.

## Outcomes when the checkpoint has expired

A history-loss listener can take over. When all listeners asked about the loss return normally without
taking over or none is asked, the model uses `restartSubscriptionsOnChangeStreamHistoryLost`.

* With restarts on, the model tries to restart at the present. If it opens there, it skips the events between the
  last handled checkpoint and the new start position.
* With restarts off, `waitUntilStarted(..)` on the original subscription handle and the new resume handle throws
  `UnsupportedStartAtException` with the lost checkpoint. The model frees the subscription id. Before you
  subscribe again, choose [catch-up recovery](#catch-up-recovery) or
  [recovery without completion tracking](#recovery-without-completion-tracking).

## Listener retries that give up

If a listener throws before taking over, find the warning `a listener failed when asked what to do about it`.
When the retry strategy gives up, look for `Gave up restarting subscription` for the same id.
A `CheckpointWriteConditionNotFulfilledException` can stop the worker with only the listener warning.

The model still lists the id in `subscriptionIds()` and can report it running without delivering events.
This failure records no history-loss refusal for `waitUntilStarted(..)` to throw.

If every event is needed, pause the registration and use [catch-up recovery](#catch-up-recovery) or
[recovery without completion tracking](#recovery-without-completion-tracking).
If skipping is acceptable, fix the listener and pause the existing registration. Follow the
[recovery choice](#recovery-choice) to resume it after any work the handlers handed off has finished. For a fresh
registration, follow the same recovery procedures that apply when the model has freed the id.
