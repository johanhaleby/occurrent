# MongoDB subscription recovery after a refused rewind

On `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`, a plain resume that retries a rewind can
fail with `UnsupportedStartAtException` from `waitUntilStarted(..)`. If the checkpoint has neither operation time
nor a resume token, the rewind ends and the subscription stays paused.

## Recovery prerequisites

Before recovering, disable the old registration and verify that every instance that ran it has exited. Verify
that work the handlers handed off has finished or can no longer run. Check queues, scheduled retries and requests
in flight with the services that run them. Stop if you can't account for that work.

`pauseSubscription(id)` can return while the handler still runs. Before resuming from a checkpoint, verify that
all work through that checkpoint finished.

## Replay start checks

Before deleting data or checkpoints, verify the start for the id you will rebuild.

1. Verify that the event store still holds the full history and the catch-up can read it. Set `startAt = BEGINNING`
   (`BEGINNING_OF_TIME` on `@StreamSubscription`) and clear explicit positions and times. For a subscription
   registered in code, check that the catch-up is given a start at the beginning.
2. Check the `SubscriptionResumePoints` bean in the rebuild configuration. If present, verify that
   `resumePointFor(id)` returns `null` throughout the rebuild. Spring uses a non-null answer ahead of the stored
   checkpoint and the annotation's start.
3. Check the checkpoint storage for that id. With the default `resumeBehavior`, Spring uses a stored checkpoint
   ahead of `BEGINNING`. Confirm that the storage will be empty for that id when the replay starts.

Stop if any check fails or the handler's effects outside the read model can't be safely repeated.

## Fresh state under a new subscription id

Complete the [recovery prerequisites](#recovery-prerequisites) and [replay start checks](#replay-start-checks)
for an unused subscription id. Keep the old read model and checkpoint. With one instance writing to separate,
empty storage, follow the [replay verification steps](#replay-verification).

## Replay verification

Arrange to record the CloudEvent `source` and `id` of the first event the handler applies, then start the replay.
Compare them with the first matching event in the event store using the subscription's filter and replay order.
Switch readers only after they match and you have verified that the rebuilt model applied every matching event
through the switch point.

## Outcomes when the checkpoint has expired

If no listener takes over and none throws, `restartSubscriptionsOnChangeStreamHistoryLost` decides what happens.

* With restarts on, the model tries to restart at the present. If it opens there, it skips the events between the
  last handled checkpoint and the new start position.
* With restarts off, the model frees the id. `waitUntilStarted(..)` on the original handle and the resume handle
  throws `UnsupportedStartAtException` with the lost checkpoint.

## Listener retries that give up

If a listener throws before taking over, look for `a listener failed when asked what to do about it`.
When retries give up, look for `Gave up restarting subscription` for the same id. A
`CheckpointWriteConditionNotFulfilledException` can stop the worker with only the listener warning.

The model keeps the id and can report it running without delivering events. It records no history-loss refusal
for `waitUntilStarted(..)` to throw.
