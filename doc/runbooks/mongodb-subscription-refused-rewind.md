# MongoDB subscription recovery after a refused rewind

This applies to `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`. When `resumeSubscription(id)`
retries a pending rewind and its checkpoint has no MongoDB operation time or resume token,
`waitUntilStarted(..)` throws `UnsupportedStartAtException` on that resume's handle. The rewind ends and the
subscription stays paused.

## The next resume

Call `resumeSubscription(id)` to try the last handled checkpoint. If MongoDB opens it, the subscription continues
with the events after it. If MongoDB has lost its history too, a history-loss listener can take over and recover
from the event store. With no listener taking over, the model uses `restartSubscriptionsOnChangeStreamHistoryLost`.

* With restarts on, the model tries to restart at the present. If it opens there, it skips the events between the
  last handled checkpoint and the new start position.
* With restarts off, `waitUntilStarted(..)` on the original subscription handle and the new resume handle throws
  `UnsupportedStartAtException` with the lost checkpoint. The model frees the subscription id, so you can
  subscribe again with that id.

If you need to deliver the events after an expired checkpoint, use a catch-up subscription that replays from the
event store. See the [upgrade guide](../migration/upgrading-to-0.35.0.md#a-mongodb-subscription-whose-history-is-lost-is-refused-when-restarts-are-off).
