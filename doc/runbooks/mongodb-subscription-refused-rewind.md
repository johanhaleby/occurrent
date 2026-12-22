# MongoDB subscription recovery after a refused rewind

On `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`, a plain resume that retries a rewind can
fail with `UnsupportedStartAtException` from `waitUntilStarted(..)`. If the checkpoint has neither operation time
nor a resume token, the rewind ends and the subscription stays paused.

## Recovery prerequisites

Disable the old registration and verify that every instance that ran it has exited. Check with each service that
received work from a handler, including queued jobs, scheduled retries and requests in flight. Continue only
when that work has finished or can no longer run. A pause can return while the handler still runs.

To keep the state and change its checkpoint, follow the [checkpoint edit procedure](../migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share).

## Fresh state under a new subscription id

Complete the [recovery prerequisites](#recovery-prerequisites). Keep the old read models, checkpoints and markers.
Rebuild into separate, empty storage.

* For a shared read model, rebuild once with one instance under one unused subscription id.
* For a read model on each instance, rebuild each copy under its own unused subscription id.

For broker delivery, give each rebuild its own new RabbitMQ queue or Kafka consumer group.

## Replay start checks

For an annotated MongoDB change-stream subscription, set `startAt = BEGINNING` (`BEGINNING_OF_TIME` on
`@StreamSubscription`) and clear explicit positions and times. Verify that any `SubscriptionResumePoints` bean
returns `null` for each rebuild id throughout the replay.

For a push subscription, enable catch-up. Build every source before the catch-up starts. Verify the RabbitMQ
queue bindings and use `auto.offset.reset=earliest` for new Kafka groups.

Verify that each new id has no checkpoint or marker and that its catch-up will read the full event history.
Continue only if these checks pass and the handler can safely repeat its effects outside the read model.

## Replay verification

Record the CloudEvent `source` and `id` of events as each model applies them. Compare the first recorded event with
the first matching event in the store in replay order. Check the record for every matching event through the switch
point and verify live delivery. Switch readers only after every rebuilt model passes these checks.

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
