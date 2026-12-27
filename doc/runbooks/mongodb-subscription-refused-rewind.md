# MongoDB subscription recovery after a refused rewind

On `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel`, a plain resume can retry a pending rewind.
If the checkpoint has neither operation time nor a resume token, `waitUntilStarted(..)` throws
`UnsupportedStartAtException`, the rewind ends, and the subscription stays paused.

## Recovery prerequisites

1. Keep the replay history alive. Before stopping a process, verify that a durable event store outside it holds
   the full history through the last drained write.
2. Use a fresh catch-up model and a fresh live feed. For push, verify that every producer path reaches the new
   feed before replay. Blocking push feeds reject `liveFeedReady()` once replay starts.
3. Keep existing checkpoints and markers. An edit requires all writers to be stopped and drained and the exact
   record saved with its write version. Verify you can restore it. Read back any edit or restore before restarting writers.
4. Verify replay and live delivery on every rebuilt read model before switching readers.

If you can't follow these rules, keep the current process and store running. Use MongoDB in production and
`InMemoryEventStore` for tests and experiments. To recover an in-memory run, restart the test or experiment
from its own event history if you can recreate that history.

## Fresh state under a new subscription id

1. Pause appends and drain pending writes. Check the replay history, then disable every old registration without
   cancelling it. Verify its handlers, deferred work and checkpoint writes have finished. Keep the old read model available.
2. Use empty read-model storage and one unused id per read model. Check that the id has no checkpoint or marker.
   The handler must write only to the new read model and be safe to run twice for an event.
3. Configure replay from the beginning with no fallback to the present. For Spring annotations use `BEGINNING`
   (`BEGINNING_OF_TIME` for `@StreamSubscription`), clear explicit start positions and times, and check that
   `SubscriptionResumePoints` returns `null` for the rebuild ids. For push, enable catch-up and build every source
   first. Use a dedicated RabbitMQ queue with verified bindings or a dedicated Kafka group with
   `auto.offset.reset=earliest`. Check that the broker retains events through the rebuild, then start replay.
4. Compare applied CloudEvent `source` and `id` pairs with every matching event in the store. After replay, allow a
   matching append through each producer path and verify its event was applied. Switch readers, then resume normal appends.
   If a check fails, leave readers on the old model and keep its records.

## Starting at the present instead of replaying

This applies to a subscription that runs without a catch-up subscription and whose stored checkpoint is older than the
oplog.

1. Decide that the subscription can do without every matching event after the stored checkpoint's position up to the
   new start, because a start at the present delivers none of them. That range includes any events the subscription
   hadn't processed before it stopped, as well as the ones committed while it was down. Skipping them can be acceptable
   for a handler that only reacts to what happens now, such as a live notification, or when you can repair its effects
   another way. If it keeps a read model or has to handle every event, or if you can't establish or accept that range,
   use the replay procedure above.
2. For an annotated subscription, check that the application has no `SubscriptionResumePoints` bean, or that the bean
   returns `null` for the subscription id when the application restarts. A non-null answer replaces the annotation's
   start, so the subscription doesn't start at the present. In that case use the replay procedure above.
3. Stop every process that writes the checkpoint, let pending writes drain, and save the record with its write version.
4. Delete the checkpoint with `CheckpointStorage.delete(subscriptionId)`.
5. Start at `StartAt.now()`. For a subscription you subscribe in code, call
   `subscribe(subscriptionId, filter, StartAt.now(), action)`. For an annotated subscription with
   `startAt = DEFAULT`, restart the application, which starts it at the present when no checkpoint is stored.
6. Write an event and check that the subscription receives it. This shows that the subscription runs, and the events
   in the skipped range are still undelivered.

## Outcomes when the checkpoint has expired

If no listener takes over and none throws, `restartSubscriptionsOnChangeStreamHistoryLost` decides what happens.

* With restarts on, the model tries the present. If it opens there, it skips events between the last handled checkpoint
  and the new start.
* With restarts off, the model frees the id. `waitUntilStarted(..)` on the original and resume handles throws
  `UnsupportedStartAtException` with the lost checkpoint.

## Listener retries that give up

If a listener throws before taking over, look for `a listener failed when asked what to do about it`.
When retries give up, look for `Gave up restarting subscription` for the same id. A
`CheckpointWriteConditionNotFulfilledException` can stop the worker with only the listener warning.
The model can report the id running without delivering events or throwing a refusal from `waitUntilStarted(..)`.
