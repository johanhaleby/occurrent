# MongoDB subscription recovery after a refused rewind

This applies to `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`. When `resumeSubscription(id)`
retries a pending rewind and its checkpoint has no MongoDB operation time or resume token,
`waitUntilStarted(..)` throws `UnsupportedStartAtException` on that resume's handle. The rewind ends and the
subscription stays paused.

## Recovery choice

Decide whether the subscription must deliver every event after its last handled checkpoint before you call
`resumeSubscription(id)`.

* If every event is needed, follow the [catch-up recovery steps](#catch-up-recovery).
* If skipping events is acceptable, call `resumeSubscription(id)` on the MongoDB model to try the last handled
  checkpoint, including when automatic restarts are enabled. If MongoDB opens it, delivery continues after it.

## Catch-up recovery

1. Keep the old registration paused if it still exists. If several instances share it, shut them all down
   gracefully and keep them stopped while you prepare the replacement.
2. Confirm that every handler from the old registration has finished, including handlers from earlier runs and
   any work they handed off. Check the application's dispatch and completion records for the subscription id on
   each instance. Every dispatched delivery must have a completion record that covers its writes and side effects.

   If you can't account for every delivery while the application is running, shut it down gracefully. Check the
   application's shutdown log for confirmation that all handler work finished, then verify that each process exited.
   If you can't confirm completion, stop here.

   This check also applies to a single instance. `pauseSubscription(id)` waits at most 1 second for the current
   run's handler. `cancelSubscription(id)` frees the id without waiting for handlers to finish.
3. After the completion check passes, record the event-store position that matches the consumer's settled state.
   If you have no safe replay position, prepare to rebuild from the beginning.
4. Cancel the old registration if it still exists. Subscribe through a catch-up model using the recorded position
   or the beginning for a rebuild. Let the catch-up model replay the event store before it starts live delivery.
   [Catch-up registration examples](../migration/upgrading-to-0.35.0.md#how-to-recover)

## Outcomes when the checkpoint has expired

A history-loss listener can take over. When all listeners asked about the loss return normally without
taking over or none is asked, the model uses `restartSubscriptionsOnChangeStreamHistoryLost`.

* With restarts on, the model tries to restart at the present. If it opens there, it skips the events between the
  last handled checkpoint and the new start position.
* With restarts off, `waitUntilStarted(..)` on the original subscription handle and the new resume handle throws
  `UnsupportedStartAtException` with the lost checkpoint. The model frees the subscription id. Before you
  subscribe again, follow the [handler completion check](#catch-up-recovery).

## Listener retries that give up

If a listener throws before taking over, find the warning `a listener failed when asked what to do about it`.
When the retry strategy gives up, look for `Gave up restarting subscription` for the same id.
A `CheckpointWriteConditionNotFulfilledException` can stop the worker with only the listener warning.

The model still lists the id in `subscriptionIds()` and can report it running without delivering events.
This failure records no history-loss refusal for `waitUntilStarted(..)` to throw.

If every event is needed, pause the registration and follow [catch-up recovery](#catch-up-recovery).
If skipping is acceptable, fix the listener, pause the existing registration and then resume it. If you need a
fresh subscription, pause the existing registration and complete the [handler check](#catch-up-recovery) before
cancelling it and reusing the id.
