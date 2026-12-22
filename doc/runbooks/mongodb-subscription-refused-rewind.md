# MongoDB subscription recovery after a refused rewind

On `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`, a plain resume that retries a rewind can
fail with `UnsupportedStartAtException` from `waitUntilStarted(..)`. If the checkpoint has neither operation time
nor a resume token, the rewind ends and the subscription stays paused.

## Recovery prerequisites

An `InMemoryEventStore` loses its events when its process exits. When it holds the only copy, keep the process
and store running and rebuild there.

Before a process exits or restarts, read the replay history from a durable store outside it and verify that it
contains every event you need. When copying from memory, pause appends and wait for pending writes before
comparing the copy with the original. Keep appends paused through shutdown.

Disable the old registration on every instance and prevent it from starting again. Verify that its handlers
and any work they handed off have finished or can no longer run. Check queues, scheduled retries and requests
in flight. A pause can return while the handler still runs.

## Fresh state under a new subscription id

Complete the [recovery prerequisites](#recovery-prerequisites). Keep the old state and records. Rebuild into
empty storage from a store you verified holds the full history.

* Rebuild a shared read model once under one unused id.
* Rebuild each per-instance read model under its own unused id.

## Replay start checks

For an annotated MongoDB change-stream subscription, set `startAt = BEGINNING` (`BEGINNING_OF_TIME` on
`@StreamSubscription`) and clear explicit positions and times. Verify that any `SubscriptionResumePoints` bean
returns `null` for each rebuild id throughout the replay.

For push subscriptions, enable catch-up and build every source before replay. Give each broker rebuild a new
RabbitMQ queue or Kafka consumer group. Verify queue bindings and set `auto.offset.reset=earliest` for new Kafka groups.

Check that each new id has no checkpoint or marker and starts replay at the beginning. Continue only if the
handler can safely repeat its effects outside the read model.

## Replay verification

Record the CloudEvent `source` and `id` as each model applies an event. Verify that replay starts with the first
matching event in the store, includes every matching event through the switch point and continues with live delivery.
Switch readers after verifying every rebuilt model.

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
