# MongoDB subscription recovery after a refused rewind

This applies to `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`. When `resumeSubscription(id)`
retries a pending rewind and its checkpoint has no MongoDB operation time or resume token,
`waitUntilStarted(..)` throws `UnsupportedStartAtException` on that resume's handle. The rewind ends and the
subscription stays paused.

## Recovery choice

Decide whether the subscription must deliver every event after its last handled checkpoint before you call
`resumeSubscription(id)`.

* **Every event is needed.** Keep the subscription paused. If several instances share it, stop all of them
  before replacing the registration. Record the event-store position that matches the consumer's state before
  cancelling the old registration. Subscribe through a catch-up model from that position, or rebuild from the
  beginning if you have no safe replay position. Let the catch-up replay the event store before it hands over
  to live delivery. [Catch-up recovery steps](../migration/upgrading-to-0.35.0.md#how-to-recover)
* **Skipping events is acceptable.** Call `resumeSubscription(id)` on the MongoDB model to try the last handled
  checkpoint, including when automatic restarts are enabled. If MongoDB opens it, delivery continues after it.

## Outcomes when the checkpoint has expired

A history-loss listener can take over. When all listeners asked about the loss return normally without
taking over or none is asked, the model uses `restartSubscriptionsOnChangeStreamHistoryLost`.

* With restarts on, the model tries to restart at the present. If it opens there, it skips the events between the
  last handled checkpoint and the new start position.
* With restarts off, `waitUntilStarted(..)` on the original subscription handle and the new resume handle throws
  `UnsupportedStartAtException` with the lost checkpoint. The model frees the subscription id, so you can
  subscribe again with that id.

## Listener retries that give up

If a listener throws before taking over, find the warning `a listener failed when asked what to do about it`.
When the retry strategy gives up, look for `Gave up restarting subscription` for the same id.
A `CheckpointWriteConditionNotFulfilledException` can stop the worker with only the listener warning.

The model still lists the id in `subscriptionIds()` and can report it running without delivering events.
This failure records no history-loss refusal for `waitUntilStarted(..)` to throw.

If every event is needed, pause the registration and follow the catch-up steps under [Recovery choice](#recovery-choice).
If skipping is acceptable, fix the listener, pause the existing registration and then resume it. To reuse the id
for a fresh subscription, cancel the existing registration first.
