# MongoDB subscription recovery after a refused rewind

This applies to `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`. When `resumeSubscription(id)`
retries a pending rewind and its checkpoint has no MongoDB operation time or resume token,
`waitUntilStarted(..)` throws `UnsupportedStartAtException` on that resume's handle. The rewind ends and the
subscription stays paused.

## Recovery prerequisites

1. Prevent the old registration from starting again. Stop every application instance that ran it, even if there
   was only one, and verify that every old process has exited.
2. If a handler handed work to another process or service, verify there that all of that work has finished or
   can no longer run. Include queued jobs, scheduled retries and requests already in flight. If you can't verify
   this, stop here.

Complete both steps before you resume, replay or rebuild. `pauseSubscription(id)` waits at most 1 second for the
current handler, which can still enqueue work after the pause returns.

A subscription checkpoint can be ahead of work that a handler handed off. Before resuming from a checkpoint, verify
that all work for every matching event through that checkpoint finished.

## Fresh state under a new subscription id

1. Complete the [recovery prerequisites](#recovery-prerequisites).
2. Verify that the event store still holds the full history the read model needs. If the handler also sends messages
   or makes other changes outside the read model, account for those effects and make repeating them safe before replay.
3. Register a catch-up subscription under a new id. Replay from the beginning of the event store into separate,
   empty storage. Keep the old read model and checkpoint until you switch over.
4. Verify that the new read model has applied every matching event through the point you need for the switch.
   Then switch readers to it.

## Outcomes when the checkpoint has expired

A history-loss listener can take over. When all listeners asked about the loss return normally without
taking over or none is asked, the model uses `restartSubscriptionsOnChangeStreamHistoryLost`.

* With restarts on, the model tries to restart at the present. If it opens there, it skips the events between the
  last handled checkpoint and the new start position.
* With restarts off, `waitUntilStarted(..)` on the original subscription handle and the new resume handle throws
  `UnsupportedStartAtException` with the lost checkpoint. The model frees the subscription id. Before you
  subscribe again, complete the [recovery prerequisites](#recovery-prerequisites).

## Listener retries that give up

If a listener throws before taking over, look for the warning `a listener failed when asked what to do about it`.
When the retry strategy gives up, look for `Gave up restarting subscription` for the same id.
A `CheckpointWriteConditionNotFulfilledException` can stop the worker with only the listener warning.

The model still lists the id in `subscriptionIds()` and can report it running without delivering events.
This failure records no history-loss refusal for `waitUntilStarted(..)` to throw.

Before resuming or replacing the registration, complete the [recovery prerequisites](#recovery-prerequisites).
