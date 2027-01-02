# Upgrading to Occurrent 0.35.0

Each section describes one 0.35.0 change, what the `UpgradeToOccurrent_0_35` OpenRewrite recipe rewrites for you, and
what you have to do by hand. Find the parts of Occurrent you use in the lists below and read those sections.

The sections that can break the build are listed under "Changes that can break the build", and each bullet says when.
The compiler finds those breaks for you, but a section in that list can also describe a change that still compiles. The
other sections compile fine and behave differently, so read them first.

### Steps before the deploy, during a rolling upgrade and before a rollback

Each section says who it applies to.

Before the deploy:

- Run `UpgradeToOccurrent_0_35` while the project still depends on 0.34.0. See [The rewrite recipe](#the-rewrite-recipe).
- Sagas on MongoDB: run a replica set, or turn off quarantine. See
  [Saga writes on MongoDB wait for a majority to journal them](#saga-writes-on-mongodb-wait-for-a-majority-to-journal-them).
- Sagas on MongoDB: rename a collection that ends in `_skipped_inputs` or `_skipped_input_chunks`. See
  [Stored saga state for a release](#stored-saga-state-for-a-release).
- Spring Boot: remove a blank `occurrent.saga.quarantine-after`. See
  [A quarantined saga instance can be released, and quarantine is on by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default).
- Spring Boot: look for annotated handler methods your beans inherit. See
  [A handler method the bean inherits is registered](#a-handler-method-the-bean-inherits-is-registered).
- MongoDB event stores: repair the position counter if you copied or renamed the event collection without it. See
  [A MongoDB event store that writes positions checks its counter at startup](#a-mongodb-event-store-that-writes-positions-checks-its-counter-at-startup).
- DCB on MongoDB: run the position backfill if the event collection holds an event with no `position`. See
  [the position backfill runbook](../runbooks/position-backfill.md).
- DCB: remove whitespace around a type in a criterion. See
  [A DCB criterion matches a type as written](#a-dcb-criterion-matches-a-type-as-written).

During the upgrade:

- Sagas: stop every 0.34.0 node that runs them before any 0.35.0 node starts. See
  [Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it).
- Push subscriptions and feeds that save an unconfirmed marker: stop every such 0.34.0 node before any 0.35.0 node
  starts. See [Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes).
- Catch-up subscriptions: a 0.34.0 node can't start from a `position:` checkpoint that a 0.35.0 node stored with
  `;v:2;` in it. See
  [Rolling upgrades and rolling back](#rolling-upgrades-and-rolling-back).
- DCB on MongoDB: don't replace an event document, which the `updateEvent` of a 0.34.0 node does. See
  [DCB reads can resume from marker versions](#dcb-reads-can-resume-from-marker-versions).
- DCB on MongoDB: leave `spreadTypeMarkerWrites` off while a 0.34.0 node uses the store. See
  [Appends of one type can spread over eight marker documents](#appends-of-one-type-can-spread-over-eight-marker-documents).
- DCB: follow the rollout order if you change the type a class is written under. See
  [A DCB append whose converter writes another type than `getCloudEventType` returns is refused](#a-dcb-append-whose-converter-writes-another-type-than-getcloudeventtype-returns-is-refused).

Before a rollback to 0.34.0:

- Sagas: follow the steps in [Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it)
  and [the stored saga state for late versions](#stored-saga-state-1).
- Push subscriptions and feeds that save an unconfirmed marker: follow the steps in
  [Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes).
- Catch-up subscriptions: look for `position:` checkpoints with `;v:2;` in them. See
  [Rolling upgrades and rolling back](#rolling-upgrades-and-rolling-back).
- DCB on MongoDB: turn `spreadTypeMarkerWrites` off and restart every process that appends. See
  [Appends of one type can spread over eight marker documents](#appends-of-one-type-can-spread-over-eight-marker-documents).
- Named reactor catch-ups: check the stored position and the handler. See
  [A named reactor catch-up over MongoDB stores the events its reconciliation delivered](#a-named-reactor-catch-up-over-mongodb-stores-the-events-its-reconciliation-delivered).

### Changes that can break the build

- [A saga applies a stream version that arrives after a higher one](#a-saga-applies-a-stream-version-that-arrives-after-a-higher-one).
  `SagaEnvelope` gains a 14th record component, and `SagaRunnerConfig` a 6th, a 7th and an 8th. **Breaks the build** if
  you use a record pattern over either.
- [A quarantined saga instance can be released, and quarantine is on by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default).
  `SagaFailure` gains a 6th and a 7th record component, and `SagaEnvelope` a 15th. **Breaks the build** if you use a
  record pattern over either.
- [A saga timer that keeps failing waits behind the timers already due](#a-saga-timer-that-keeps-failing-waits-behind-the-timers-already-due).
  `SagaEnvelope.TimerEntry` gains a third record component. **Breaks the build** if you use a record pattern over it.
- [The deprecated `accept(..)` on the projection feeds is removed](#the-deprecated-accept-on-the-projection-feeds-is-removed). `DomainEventFeed` and
  `CatchupProjectionFeed` lose both `accept(..)` overloads, on the blocking and the reactor stack. **Breaks the build**
  if you still call one of them.
- [The reactive `executeAndReturnState` emits a non-null state](#the-reactive-executeandreturnstate-emits-a-non-null-state).
  `ReactiveSnapshotDeciderApplicationService` and `ReactiveSnapshotDcbDeciderApplicationService` return
  `Mono<@NonNull S>`. **Breaks the build** for Kotlin code that writes the result type as `Mono<State?>`.
- [A replayed event holds the checkpoint to resume from](#a-replayed-event-holds-the-checkpoint-to-resume-from).
  `DcbStartAt` gains the case `DcbStartAt.AtCheckpoint`. **Breaks the build** if you `switch` exhaustively over
  `DcbStartAt` without a `default`.
- [DCB snapshots resume from marker versions](#dcb-snapshots-resume-from-marker-versions). `Snapshot` gains a 4th and a 5th
  record component. **Breaks the build** if you use a record pattern over it.
- [The reactor `HistoryLossReportingSubscriptions` gains a method](#the-reactor-historylossreportingsubscriptions-gains-a-method).
  **Breaks the build** if you implement the interface yourself.
- [A synchronous event dispatcher you implement breaks on `beforeWrite()`](#a-synchronous-event-dispatcher-you-implement-breaks-on-beforewrite).
  **Breaks the build** if you implement `SynchronousEventDispatcher` or `ReactiveSynchronousEventDispatcher` yourself,
  and an implementation compiled against 0.34.0 throws `AbstractMethodError`.
- [A record pattern over `NativeMongoSubscription` stops compiling](#a-record-pattern-over-nativemongosubscription-stops-compiling).
  `NativeMongoSubscription` gains a third record component. **Breaks the build** if you use a record pattern over it.
- [A record pattern over `PositionBackfillResult` stops compiling](#a-record-pattern-over-positionbackfillresult-stops-compiling).
  `PositionBackfillResult` gains a 4th record component. **Breaks the build** if you use a record pattern over it.
- [A consistency token holds the criteria it was read with](#a-consistency-token-holds-the-criteria-it-was-read-with).
  `DcbConsistencyToken` becomes a class, and `DcbEventStream(List, long)` and `DcbDomainEventStream(List, long)` are
  removed. **Breaks the build** if you create a token, call one of those constructors or call `value()`, which a
  `DcbEventStore` of your own usually does.
- [DCB reads can resume from marker versions](#dcb-reads-can-resume-from-marker-versions). **Breaks the build** if you
  use a record pattern over `DcbAppendResult`, `DcbEventStream` or `DcbReadOptions`, or call `new DcbEventStream(events, head)`.
- [`ComposedDefaultStartPosition` and its bean are removed](#composeddefaultstartposition-and-its-bean-are-removed).
  **Breaks the build** if you inject the `occurrentComposedDefaultStartPosition` bean, name the type, or call or
  override `occurrentCompetingDurableSubscriptionModel(..)`.
- [Criteria with tags conflict on their tags](#criteria-with-tags-conflict-on-their-tags). The TCK enum
  `DcbAppendConditionModel` gains `MARKERS_THEN_EVENTS`. **Breaks the build** if you `switch` exhaustively over it
  without a `default`.
- [`HistoryRetainingSubscriptions` is removed](#historyretainingsubscriptions-is-removed). **Breaks the build** if you
  implement it, name the type, or call `retains(..)`, `retainsEveryEvent()` or `HistoryRetainingSubscriptions.findIn(..)`.
- [Five types the Spring Boot starters share move to an internal package](#five-types-the-spring-boot-starters-share-move-to-an-internal-package).
  **Breaks the build** if you refer to `SubscriptionAnnotations`, `PushCatchupStatusImpl`, `AsynchronousSubscribables`,
  `AppliedAppendRecordingRegistry` or `PolledCatchupSignals`, and `UpgradeToOccurrent_0_35` rewrites the references.
- [Two RabbitMQ helpers that only the sources use move to an internal package](#two-rabbitmq-helpers-that-only-the-sources-use-move-to-an-internal-package).
  **Breaks the build** if you import `RabbitMqDeliveryWorker` or `RabbitMqDeliveryFailureAction`, and
  `UpgradeToOccurrent_0_35` rewrites the references.
- [`PositionOrderedEventStores` moves to an internal package](#positionorderedeventstores-moves-to-an-internal-package).
  **Breaks the build** if you import it, and `UpgradeToOccurrent_0_35` rewrites the references.
- [A held event is withdrawn instead of delivered without the lease](#a-held-event-is-withdrawn-instead-of-delivered-without-the-lease).
  `AttemptNotMade` moves from the nested `org.occurrent.retry.internal.RetryExecution.AttemptNotMade` to
  `org.occurrent.retry.AttemptNotMade`. **Breaks the build** if you name the nested class.
- [A `SagaStateStore` stores an encoded saga](#a-sagastatestore-stores-an-encoded-saga). `SagaStateStore` and
  `SagaStateStoreQueries` take and return `StoredSaga` instead of `SagaEnvelope`, and `SagaStateStore` gains
  `stateCodec()`. **Breaks the build** if you implement a `SagaStateStore`, or call one of its reads directly.
- [The shorter `SagaEnvelope` and `SagaFailure` constructors are removed](#the-shorter-sagaenvelope-and-sagafailure-constructors-are-removed).
  **Breaks the build** if you call the 13- or 11-argument `SagaEnvelope` constructor, or the 5-argument `SagaFailure`
  one.
- [DcbDecider holds a DecisionBoundary](#dcbdecider-holds-a-decisionboundary). **Breaks the build** if you call
  `new DcbDecider<>(decider, criteria, tags)`, or use the second binding of a record pattern over `DcbDecider` as a
  `DcbCriteria`. `UpgradeToOccurrent_0_35` rewrites the constructor.
- [An in-memory subscription holds a failed event](#an-in-memory-subscription-holds-a-failed-event). The
  `InMemorySubscriptionModel` constructors that take an `ExecutorService` are removed. **Breaks the build** if you call
  one, and `UpgradeToOccurrent_0_35` rewrites a call that passes `Executors.newCachedThreadPool()`. A
  `CompetingConsumerSubscriptionModel` built on an `InMemorySubscriptionModel` throws from a `subscribe(..)` that would
  compete for its lease.

### Sagas

- [A global position is no longer a saga redelivery key](#a-global-position-is-no-longer-a-saga-redelivery-key). A
  saga recognises a redelivery by `streamid` with `streamversion` only. An event that has just a `position` is refused
  under the default `REQUIRED`, and an unreadable `streamid` or `streamversion` fails the delivery. Compiles unchanged.
- [A saga applies a stream version that arrives after a higher one](#a-saga-applies-a-stream-version-that-arrives-after-a-higher-one).
  A saga keeps the highest applied version per stream and event type, and applies a late version instead of skipping
  it. Saga instances store a new `streamMarks` field, and an `ACTIVE` instance that holds it is stored as
  `ACTIVE_MARKED`, which 0.34.0 can't read and a query of your own for `status: "ACTIVE"` doesn't find. Stop every
  0.34.0 node that runs sagas before any 0.35.0 node starts, and run one update before going back to 0.34.0. Breaks the build only for a record pattern over `SagaEnvelope` or `SagaRunnerConfig`.
- [A saga's quarantine budget runs per failing event](#a-sagas-quarantine-budget-runs-per-failing-event). Each failing
  event keeps its own clock. Compiles unchanged.
- [A quarantined saga instance can be released, and quarantine is on by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default).
  A saga quarantines an instance after 5 minutes unless you turn quarantine off, and `SagaSubscription.release(sagaId)`
  brings a quarantined instance back. Every saga quarantines, a push saga included, and a quarantined instance holds
  the events of the inputs it skips, so deleting it deletes them. Stop every 0.34.0 node that runs sagas before any 0.35.0 node
  starts, since a 0.34.0 node fails on every event for an instance that 0.35.0 quarantined. On MongoDB such an
  instance is stored as `QUARANTINED_RECORDING`, so a query of your own for `status: "QUARANTINED"`, such as the
  0.34.0 runbook's, no longer finds it. `SpringMongoSagaStateStore` refuses a collection name that ends in
  `_skipped_inputs` or `_skipped_input_chunks`, creates two collections next to its own, and reads instances from the
  primary, with quarantine on or off. Breaks the build only for a record pattern over `SagaFailure` or `SagaEnvelope`.
- [A saga input whose instance the store cannot write fails before it dispatches](#a-saga-input-whose-instance-the-store-cannot-write-fails-before-it-dispatches).
  Such an input dispatches nothing on that attempt and fails with an `IllegalStateException` instead of the store's
  own exception. Compiles unchanged.
- [A saga timer that keeps failing waits behind the timers already due](#a-saga-timer-that-keeps-failing-waits-behind-the-timers-already-due). A failed
  timer is tried again after every instance that was already due. Compiles unchanged unless you use a record pattern
  over `TimerEntry`.
- [A `SagaStateStore` stores an encoded saga](#a-sagastatestore-stores-an-encoded-saga). Occurrent encodes and decodes
  a saga instance with `SagaCodec`, and a store persists the `StoredSaga` it's given. `SpringMongoSagaStateStore` keeps
  the fields 0.34.0 wrote as they were, so nothing needs migrating. Breaks the build for a `SagaStateStore` of your own and for code that
  reads an instance from a store directly.
- [Saga writes on MongoDB wait for a majority to journal them](#saga-writes-on-mongodb-wait-for-a-majority-to-journal-them).
  `SpringMongoSagaStateStore` writes every saga instance at `majority` with `j: true` whatever your write concern, and
  quarantine on MongoDB needs a replica set. On a standalone server a saga refuses to start unless you turn quarantine
  off. A replica set of one member is enough. On a replica set of a primary, a secondary and an arbiter, every saga
  write fails while the secondary is down. Compiles unchanged, and a store built on a `MongoOperations` that isn't a
  `MongoTemplate` fails at construction.
- [The shorter `SagaEnvelope` and `SagaFailure` constructors are removed](#the-shorter-sagaenvelope-and-sagafailure-constructors-are-removed).
  Only the canonical constructors remain.

### DCB

- [DcbDecider holds a DecisionBoundary](#dcbdecider-holds-a-decisionboundary). `criteria()` and `criteriaFor(..)` are
  deprecated. For a boundary of event classes, `criteriaFor(..)` throws, and so does the function `criteria()` returns
  when you apply it. A class that wraps a `DcbApplicationService` has to forward
  `getCloudEventType(Class)`. Rewriting a boundary changes its snapshot key.
- [DCB reads can resume from marker versions](#dcb-reads-can-resume-from-marker-versions). **Breaks the build** if you
  use a record pattern over `DcbAppendResult`, `DcbEventStream` or `DcbReadOptions`, or call `new DcbEventStream(events, head)`.
- [A consistency token holds the criteria it was read with](#a-consistency-token-holds-the-criteria-it-was-read-with).
  A `DcbAppendCondition` with a token read with other criteria throws `IllegalArgumentException`, on every store. A
  token value saved under 0.34.0 isn't valid. **Breaks the build** if you create a token, call
  `new DcbEventStream(events, head)` or `new DcbDomainEventStream(events, head)`, or call `value()`, which a
  `DcbEventStore` of your own usually does.
- [MongoDB transaction and read settings](#mongodb-transaction-and-read-settings). Use the token in the transaction
  that returned it. Set snapshot read concern on your MongoDB transaction manager, and run a direct reactive append
  outside a Spring synchronization-only scope or in an open MongoDB transaction.
- [Criteria with tags conflict on their tags](#criteria-with-tags-conflict-on-their-tags). On MongoDB, sharing a type
  with a criteria item that has tags is no longer a reason for a condition to refuse.
- [Appends of one type can spread over eight marker documents](#appends-of-one-type-can-spread-over-eight-marker-documents).
  On MongoDB, `spreadTypeMarkerWrites(true)` lets appends of one type with different tags commit at the same time.
  Whatever the setting, a read or conditional append on a criteria item without tags uses eight marker documents per
  type. Don't turn it on while a 0.34.0 node uses the store.
- [An append on MongoDB waits for majority on its position reservation](#an-append-on-mongodb-waits-for-majority-on-its-position-reservation).
  This overrides a w:1 on that one write, which on the Spring and reactor stores now runs outside a transaction of yours
  too. On a set of a primary, a secondary and an arbiter with the secondary down, an append throws after
  `markerVersionsCommitTimeout`.
- [The default transaction executors retry on a MongoDB error label](#the-default-transaction-executors-retry-on-a-mongodb-error-label).
  A duplicate key from a write made outside the transaction is no longer retried.
- [A DCB append whose converter writes another type than `getCloudEventType` returns is refused](#a-dcb-append-whose-converter-writes-another-type-than-getcloudeventtype-returns-is-refused).
  `execute` throws `IllegalStateException` and writes nothing. Compiles unchanged.
- [A DCB criterion matches a type as written](#a-dcb-criterion-matches-a-type-as-written).
  Compiles unchanged.
- [A DCB subscription on a wrapped `CatchupThenPushSubscriptionModel` fails the startup](#a-dcb-subscription-on-a-wrapped-catchupthenpushsubscriptionmodel-fails-the-startup).
  The blocking Spring Boot starter refuses it with `UnsupportedSubscriptionFilterException`. Compiles unchanged.
- [A MongoDB event store that writes positions checks its counter at startup](#a-mongodb-event-store-that-writes-positions-checks-its-counter-at-startup).
  `MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` refuse to start on an unreadable counter or
  one below the highest stored position. If you copied or renamed an event collection without its
  `<events>_position` collection, repair the counter before the upgrade. Compiles unchanged.

### Subscriptions and catch-up

- [A read by position makes no promise about resuming](#a-read-by-position-makes-no-promise-about-resuming). A loop that
  keeps a position and reads after it through `readInPositionOrder(..)` or `afterPosition(..)` still compiles, and can
  skip an event.
- [A resume at a position through a `DurableSubscriptionModel` stores the checkpoint](#a-resume-at-a-position-through-a-durablesubscriptionmodel-stores-the-checkpoint).
  `RepositionableSubscriptions.findIn(durableModel)` finds the durable model, which stores a position the model it
  wraps restarts at before it resumes there. Compiles unchanged.
- [A first position a checkpoint storage can only write unconditionally is refused](#a-first-position-a-checkpoint-storage-can-only-write-unconditionally-is-refused).
  A `CheckpointStorage` of your own that answers `false` from `evaluatesWriteConditionsFor` fails a new subscription
  at the model default, where 0.34.0 wrote its first position unconditionally with a warning. Compiles unchanged.
- [A durable subscription's first position is stored with the write version](#a-durable-subscriptions-first-position-is-stored-with-the-write-version).
  A `CheckpointStorage` of your own gets the version stored with the first position in one write only once it
  implements the three-argument `resolveFirstCheckpointRace`, and with a checkpoint already stored only once it
  implements `storeWriteVersion`. Compiles unchanged.
- [A save from a later position is refused once a start position moved it earlier](#a-save-from-a-later-position-is-refused-once-a-start-position-moved-it-earlier).
  On the MongoDB checkpoint storages, a durable subscription stops delivering at a refused save until it is paused and
  resumed, which `CompetingConsumerSubscriptionModel` does. Compiles unchanged.
- [A reactor node starts again from a checkpoint another node moved earlier](#a-reactor-node-starts-again-from-a-checkpoint-another-node-moved-earlier).
  On `ReactorCheckpointStorage`, a reactor durable subscription whose save would write over a checkpoint another node
  moved earlier after it started starts again from that checkpoint, and gets those events again. Compiles unchanged.
- [A first-position race compares a resume token by where its delivery started](#a-first-position-race-compares-a-resume-token-by-where-its-delivery-started).
  On the MongoDB checkpoint storages, `resolveFirstCheckpointRace` writes an earlier operation time over a stored
  resume token whose delivery started later, where 0.34.0 answered empty. Compiles unchanged.
- [A quiet position whose save throws a checked exception is logged](#a-quiet-position-whose-save-throws-a-checked-exception-is-logged).
  A checked exception that a `CheckpointStorage` throws from the save of a quiet position no longer reaches the
  wrapped subscription model. Compiles unchanged.
- [A capability that acts on a subscription is not found past a wrapper](#a-capability-that-acts-on-a-subscription-is-not-found-past-a-wrapper).
  `RepositionableSubscriptions.findIn(..)` on a `CompetingConsumerSubscriptionModel` or a
  `ManualStartSubscriptionModel` answers empty. Compiles unchanged.
- [A `CompetingConsumerListener` can be told the same thing twice, and after the call returns](#a-competingconsumerlistener-can-be-told-the-same-thing-twice-and-after-the-call-returns).
  A listener of your own on a MongoDB lease strategy can hear the same answer twice, a prohibition with no grant
  before it, and the change of a register, release or unregister after that call returned. Compiles unchanged.
- [`start(true)`, `stop()` and `shutdown()` of a blocking MongoDB model no longer call your overrides](#starttrue-stop-and-shutdown-of-a-blocking-mongodb-model-no-longer-call-your-overrides).
  An override of `resumeSubscription(String)`, `pauseSubscription(String)` or `cancelSubscription(String)` on
  `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` is no longer called by these three methods, and a stream that
  `start(true)` resumes on a `CallerRunsPolicy` executor runs on a thread of its own. Compiles unchanged.
- [A held event is withdrawn instead of delivered without the lease](#a-held-event-is-withdrawn-instead-of-delivered-without-the-lease).
  A competing consumer over a MongoDB subscription model makes the action throw `AttemptNotMade` for an event that
  waits for the lease, where 0.34.0 ran it without the lease. A subscription model, a wrapper or a
  `CompetingConsumerStrategy` of your own needs a look. **Breaks the build** if you name `RetryExecution.AttemptNotMade`.
- [A competing consumer keeps its lease until its delivery has ended](#a-competing-consumer-keeps-its-lease-until-its-delivery-has-ended).
  Over a MongoDB subscription model the lease moves to another node once the event the node is delivering is handled
  and its checkpoint stored, where 0.34.0 gave it up a second after a pause or stop. Compiles unchanged.
- [An in-memory subscription holds a failed event](#an-in-memory-subscription-holds-a-failed-event). An
  `InMemorySubscriptionModel` subscription whose retries give up keeps the event until you recover it, `isRunning(id)`
  answers `false` meanwhile, and `waitUntilAllEventsProcessed` throws. **Breaks the build** if you pass an
  `ExecutorService` to the constructor.
- [A catch-up subscription on an in-memory event store reads the store itself](#a-catch-up-subscription-on-an-in-memory-event-store-reads-the-store-itself).
  A blocking `CatchupThenPushSubscriptionModel` built on the `InMemoryEventStore` that feeds it runs the handler on a
  thread of its own, and `deleteAll`, `updateEvent` and the other deletes on the store throw while it has a
  subscription. Compiles unchanged.
- [An `InMemoryEventStore` listener gets the commits in the order they were stored](#an-inmemoryeventstore-listener-gets-the-commits-in-the-order-they-were-stored).
  A write made while another thread runs the listener, or made by the listener, returns before the listener gets its
  events, and the store logs an exception the listener throws for them. Compiles unchanged.
- [The deprecated `accept(..)` on the projection feeds is removed](#the-deprecated-accept-on-the-projection-feeds-is-removed). Call `acceptAndWait(..)` instead, which
  `accept(..)` already forwarded to. `UpgradeToOccurrent_0_34` renames the calls, but only while the project still
  depends on 0.33.0 or 0.34.0. Breaks the build.
- [A catch-up needs the event store itself](#a-catch-up-needs-the-event-store-itself). A catch-up subscription model
  throws `IllegalArgumentException` when you construct it over a decorator, a test double or your own implementation of
  the event store interfaces. Compiles unchanged.

- [A catch-up keeps its live start in the checkpoints it stores](#a-catch-up-keeps-its-live-start-in-the-checkpoints-it-stores).
  0.34 refuses the new checkpoints, so a rolling upgrade or a rollback needs care. A catch-up that loses its live
  start on every replay now throws `CatchupCannotResumeException`. Compiles unchanged.
- [A replayed event holds the checkpoint to resume from](#a-replayed-event-holds-the-checkpoint-to-resume-from).
  A blocking catch-up delivers each replayed event as a `CheckpointAwareCloudEvent`, which equals only another one
  with the same checkpoint. Store the checkpoint with your state to resume from it. **Breaks the build** if you
  `switch` exhaustively over `DcbStartAt` without a `default`.
- [A catch-up over both a stream and a DCB model refuses a position start without a filter](#a-catch-up-over-both-a-stream-and-a-dcb-model-refuses-a-position-start-without-a-filter).
  A subscription with no filter that starts at a position checkpoint throws `IllegalArgumentException`. Compiles
  unchanged.
- [A catch-up refuses a start that could skip an event committed below it](#a-catch-up-refuses-a-start-that-could-skip-an-event-committed-below-it).
  A start after a position above 0 with no live start, `DcbStartAt.afterPosition(n)` among them, and a replay from
  above the beginning whose live start is lost throw `CatchupCannotResumeException`. Compiles with a removal warning.
- [A stream catch-up over an event store without positions replays from position 0](#a-stream-catch-up-over-an-event-store-without-positions-replays-from-position-0).
  `StartAt.checkpoint(GlobalCheckpoint.of(0))` replays the history where it used to go live, and a position above 0
  throws `UnsupportedStartAtException`. Compiles unchanged.
- [A MongoDB subscription model refuses a catch-up's checkpoint](#a-mongodb-subscription-model-refuses-a-catch-ups-checkpoint).
  A subscribe at a `GlobalCheckpoint` or a `CatchupTimeCheckpoint`, or at a dynamic start that returns one, is refused
  with `UnsupportedStartAtException` instead of opening at the present. Compiles unchanged, except a record pattern
  over `NativeMongoSubscription`.
- [A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now).
  Every subscription a catch-up subscription runs on MongoDB, which in Spring Boot is every subscription by default.
  Compiles unchanged.
- [A resume token that MongoDB can't find reopens at its time](#a-resume-token-that-mongodb-cant-find-reopens-at-its-time).
  When MongoDB can't find the event of a resume token, for example after the filter changed, the three MongoDB
  subscription models open the change stream at the token's time. In 0.34.0 they retried the same token and delivered
  nothing. Compiles unchanged.
- [A blocking cancel doesn't wait for a subscribe whose `StartAt.dynamic` function runs](#a-blocking-cancel-doesnt-wait-for-a-subscribe-whose-startatdynamic-function-runs).
  A cancel made while the function runs returns first, and that subscribe subscribes nothing. Compiles unchanged.
- [A blocking cancel no longer promises a rebuild](#a-blocking-cancel-no-longer-promises-a-rebuild).
  A cancel on the blocking `CatchupThenPushSubscriptionModel` can leave a catch-up marker behind.
  Follow the [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md). Compiles unchanged.
- [A blocking catch-up's cancel and stop wait for a replayed event in the action](#a-blocking-catch-ups-cancel-and-stop-wait-for-a-replayed-event-in-the-action).
  The call waits up to a second for an action the replay already started, and logs a `WARN` past that. Compiles unchanged.
- [A blocking catch-up's pause holds a replay at once](#a-blocking-catch-ups-pause-holds-a-replay-at-once).
  The action gets no event of the replay once `pauseSubscription(id)` has returned, and a resume replays again from the
  last stored position. Compiles unchanged.
- [A blocking catch-up's `start(true)` starts the wrapped model with `start(false)`](#a-blocking-catch-ups-starttrue-starts-the-wrapped-model-with-startfalse).
  The catch-up resumes the subscriptions the wrapped model holds paused itself, and leaves paused one that was paused
  while the wrapped model started. A wrapped model of your own no longer gets `start(true)`. Compiles unchanged.
- [A blocking catch-up's start, stop and resume from inside an action take effect once the action has returned](#a-blocking-catch-ups-start-stop-and-resume-from-inside-an-action-take-effect-once-the-action-has-returned).
  A `start(..)`, `stop()` or `resumeSubscription(id)` from a replay's or a live call's action returns at once and takes
  effect once the action has returned. Compiles unchanged.
- [A dynamic `StartAt.now()` over `ReactorDurableSubscriptionModel` fails when the wrapped model answers nothing](#a-dynamic-startatnow-over-reactordurablesubscriptionmodel-fails-when-the-wrapped-model-answers-nothing).
  `waitUntilStarted()` fails where 0.34.0 started the subscription from wherever the feed had reached. Over
  `ReactorMongoSubscriptionModel` it fails only when MongoDB's reply to `hello` has no `localTime`, where 0.34.0 didn't
  start it either. Compiles unchanged.
- [A dynamic `StartAt.now()` that the wrapped model refuses fails `waitUntilStarted()` instead of `subscribe(..)`](#a-dynamic-startatnow-that-the-wrapped-model-refuses-fails-waituntilstarted-instead-of-subscribe).
  A refusal of the subscribe, for an unsupported filter for example, no longer throws from `subscribe(..)`. Compiles
  unchanged.
- [A dynamic start position that throws fails `waitUntilStarted()` instead of the call](#a-dynamic-start-position-that-throws-fails-waituntilstarted-instead-of-the-call).
  What a `StartAt.dynamic(..)` function throws no longer comes out of `subscribe(..)`, `resumeSubscription(..)` or
  `start(boolean)` of a `ReactorDurableSubscriptionModel` that drives its subscriptions itself. Compiles unchanged.
- [A resumed MongoDB subscription waits for the action that ran when it was paused](#a-resumed-mongodb-subscription-waits-for-the-action-that-ran-when-it-was-paused).
  A resumed `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` subscription calls its action only once the
  call from before the pause has returned. Compiles unchanged.
- [A MongoDB subscription at the present is refused when the server gives it no position](#a-mongodb-subscription-at-the-present-is-refused-when-the-server-gives-it-no-position).
  On a server that sends no operation time, a `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel`
  subscription at the present reads the change stream once to record its position, and `waitUntilStarted(..)` and
  `start(true)` throw `UnsupportedStartAtException` when that read gives none. Compiles unchanged.
- [A subscription on a stopped MongoDB model asks for the present before subscribe returns](#a-subscription-on-a-stopped-mongodb-model-asks-for-the-present-before-subscribe-returns).
  A `subscribe(..)` at the present on a stopped `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` asks
  MongoDB for its position on the calling thread, and blocks until that attempt fails while MongoDB can't be reached.
  Compiles unchanged.
- [The Spring Boot starters stop restarting a subscription whose history is lost](#the-spring-boot-starters-stop-restarting-a-subscription-whose-history-is-lost).
  `occurrent.subscription.mongodb.restart-on-change-stream-history-lost` now defaults to `false`, so a subscription
  whose history MongoDB no longer has fails instead of restarting from the current time. Set it to `true` for the
  0.34.0 default. Compiles unchanged.
- [A MongoDB subscription whose history is lost is refused when restarts are off](#a-mongodb-subscription-whose-history-is-lost-is-refused-when-restarts-are-off).
  When MongoDB reports lost history and all listeners asked about the loss return normally without taking over,
  or none is asked, the blocking models use `restartSubscriptionsOnChangeStreamHistoryLost`. With it off,
  `waitUntilStarted(..)` and `start(true)` throw `UnsupportedStartAtException` for the refused start. Through a
  mongos, a subscription with an earlier checkpoint counts as started once the change stream's first reply
  comes, whatever that setting is. Compiles unchanged.
- [A reactor MongoDB subscription whose history is lost fails with `HistoryLostException`](#a-reactor-mongodb-subscription-whose-history-is-lost-fails-with-historylostexception).
  With restarts off, a plain `subscribe(..)` on `ReactorMongoSubscriptionModel` fails with `HistoryLostException`
  instead of MongoDB's error, and a subscription with an id fails its `waitUntilStarted()` with it. Compiles unchanged.
- [A blocking MongoDB subscription refused for lost history throws `StartPositionLostException`](#a-blocking-mongodb-subscription-refused-for-lost-history-throws-startpositionlostexception).
  The refusal is a new subclass of `UnsupportedStartAtException` whose `lostFrom()` names the lost checkpoint, so a
  check for the exact class no longer matches it. Compiles unchanged.
- [A MongoDB subscription refuses a checkpoint with a missing operation time](#a-mongodb-subscription-refuses-a-checkpoint-with-a-missing-operation-time).
  The earlier rewind stays pending if a replacement start supplies the refused checkpoint directly or by calling
  the rewind's `get(..)`. A plain resume can encounter the same refusal. Pass a start with a valid checkpoint to resume
  without retrying the rewind. Compiles unchanged.
- [A subscription handle throws once the model gives the subscription up](#a-subscription-handle-throws-once-the-model-gives-the-subscription-up).
  A handle from `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` that answered `true` throws from
  `waitUntilStarted(..)` once the model refuses the subscription after a loss of history, or holds it paused after a
  restart that gets no position. In 0.34.0 it kept answering `true`. Compiles unchanged.
- [A catch-up listener registered while its id runs joins the listeners already told](#a-catch-up-listener-registered-while-its-id-runs-joins-the-listeners-already-told).
  A listener you pass to `listenForCatchup(id, listener)` while `id` runs is told from the next catch-up of `id`, next
  to the listeners already told. In 0.34.0 it replaced them at once. Compiles unchanged.
- [A blocking catch-up resume at a dynamic start uses the catch-up's answer](#a-blocking-catch-up-resume-at-a-dynamic-start-uses-the-catch-ups-answer).
  The live model resumes at the start a `StartAt.dynamic(..)` function answered the catch-up, where 0.34.0 let the live
  model ask the function for itself. Compiles unchanged.
- [A blocking catch-up refuses a resume at a position of a subscription that runs](#a-blocking-catch-up-refuses-a-resume-at-a-position-of-a-subscription-that-runs).
  `resumeSubscription(id, startAt)` throws `SubscriptionAlreadyRunningException` itself, where 0.34.0 passed the resume
  on to the live model and the MongoDB models threw `UnknownSubscriptionException` while the `subscribe(..)` replay ran.
  Compiles unchanged.
- [A catch-up marker on the reactor stack is a position to resume after](#a-catch-up-marker-on-the-reactor-stack-is-a-position-to-resume-after).
  A reactor `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` or `DomainEventFeed` start that reads a stored
  marker replays the events after it instead of skipping its replay, and a cancel no longer promises a rebuild.
  A 0.34.0 node skips its replay on an unconfirmed marker, on either stack, so read
  [Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes) before a rolling upgrade
  or a rollback. Compiles unchanged.
- [A blocking catch-up holds live events until it has delivered what it held](#a-blocking-catch-up-holds-live-events-until-it-has-delivered-what-it-held).
  `acceptOrDefer(..)` answers `DEFERRED` until the events held during the replay are delivered, where 0.34.0 went live
  before that, and a write to the in-memory event store and a `goLive()` wait meanwhile. An `acceptAndWait(..)` from
  the handler or event ID extractor of another blocking catch-up throws while the feed isn't live. Compiles
  unchanged.
- [Activation calls from another blocking catch-up's callback can run after it returns](#activation-calls-from-another-blocking-catch-ups-callback-can-run-after-it-returns).
  A `catchUp()` or `goLive()` that one blocking feed's callback makes on another feed is queued, and can run after the
  call has returned. Compiles unchanged.
- [A blocking feed can call its event ID extractor from several threads at once](#a-blocking-feed-can-call-its-event-id-extractor-from-several-threads-at-once).
  The `eventId` function of a `CatchupProjectionFeed` or `DomainEventFeed` must be thread-safe if several threads
  deliver to the feed, where 0.34.0 called it for one live event at a time. Compiles unchanged.
- [A full live buffer fails a blocking catch-up push subscription](#a-full-live-buffer-fails-a-blocking-catch-up-push-subscription).
  An event written once the buffer is full fails the catch-up, where 0.34.0 refused the event and went live without
  it. Compiles unchanged.
- [A write to a stopped blocking catch-up subscription throws](#a-write-to-a-stopped-blocking-catch-up-subscription-throws).
  A write to the in-memory event store that reaches a subscription stopped before it went live throws after the store
  has committed the event, unless the model reads from that same store. Compiles unchanged.
- [A blocking catch-up stopped while it delivers what it held ends there](#a-blocking-catch-up-stopped-while-it-delivers-what-it-held-ends-there).
  A stop that comes after the last replayed event writes no marker, where 0.34.0 still wrote it or still went live.
  Compiles unchanged.
- [A recording callback that throws fails only its own event on a blocking catch-up](#a-recording-callback-that-throws-fails-only-its-own-event-on-a-blocking-catch-up).
  A throw from `alreadyDeliveredByReplay(..)` for a held event fails that event alone, where 0.34.0 failed the whole
  catch-up. Compiles unchanged.
- [A blocking catch-up waits for its live feed before it replays](#a-blocking-catch-up-waits-for-its-live-feed-before-it-replays).
  A feeder you write yourself behind a blocking catch-up calls `liveFeedReady()` once, or the catch-up replays
  nothing and logs a warning. Compiles unchanged.
- [A source built after a catch-up started fails its build](#a-source-built-after-a-catch-up-started-fails-its-build).
  A `liveFeedReady()` call after a catch-up on the same model or feed started reading the event store throws, so a
  RabbitMQ or Kafka source built that late fails its `build()`. Compiles unchanged.
- [A reactor catch-up waits for its live feed before it replays](#a-reactor-catch-up-waits-for-its-live-feed-before-it-replays).
  A feeder you write yourself behind a reactor catch-up calls `liveFeedReady()` once, or the catch-up replays nothing
  and logs a warning. Compiles unchanged.
- [The reactor `HistoryLossReportingSubscriptions` gains a method](#the-reactor-historylossreportingsubscriptions-gains-a-method).
  **Breaks the build** if you implement the interface yourself.
- [A failure after the write doesn't run the command again](#a-failure-after-the-write-doesnt-run-the-command-again). A
  handler of a synchronous subscription that fails now makes `execute` throw, where a retry could run the command again.
- [A handler failure in a joined transaction doesn't stop the other handlers](#a-handler-failure-in-a-joined-transaction-doesnt-stop-the-other-handlers).
  When `execute` joins a transaction of yours, every synchronous handler gets the events also after one of them threw.
  In 0.34.0 the handlers behind the failing one never got them. Compiles unchanged.
- [A blocking `PushObserver` is told `DELIVERED` when a handler throws a checked exception](#a-blocking-pushobserver-is-told-delivered-when-a-handler-throws-a-checked-exception).
  A `PushObserver` that 0.34.0 told nothing for a handler's undeclared checked exception is told `DELIVERED`.
  Compiles unchanged.
- [A named reactor catch-up over MongoDB stores the events its reconciliation delivered](#a-named-reactor-catch-up-over-mongodb-stores-the-events-its-reconciliation-delivered).
  A restart no longer delivers those events again. A checkpoint holding them, stored for another collection, fails the
  subscribe with `IllegalArgumentException`. Compiles unchanged.
- [A named reactor catch-up runs one call of an action at a time](#a-named-reactor-catch-up-runs-one-call-of-an-action-at-a-time).
  A stop, a pause or a cancel no longer cancels a call that has started, and the next call for the id waits for it.
  Compiles unchanged.

### Spring Boot starter

- [A first position a checkpoint storage can only write unconditionally is refused](#a-first-position-a-checkpoint-storage-can-only-write-unconditionally-is-refused).
  A `CheckpointStorage` bean of your own that answers `false` from `evaluatesWriteConditionsFor` fails startup when the
  starter would store a live start as a subscription's first checkpoint, or fails the creation of a handler bean built
  after startup. Compiles unchanged.

- [A catch-up needs the event store itself](#a-catch-up-needs-the-event-store-itself). A context whose
  `EventStoreQueries`, event store or `DcbEventStore` bean is a decorator, a mock or your own implementation fails at
  startup when a catch-up runs over it. Compiles unchanged.

- [A catch-up keeps its live start in the checkpoints it stores](#a-catch-up-keeps-its-live-start-in-the-checkpoints-it-stores).
  A subscription with `resumeBehavior = SAME_AS_START_AT` goes live from the live start its catch-up read. Compiles
  unchanged.
- [A replayed event holds the checkpoint to resume from](#a-replayed-event-holds-the-checkpoint-to-resume-from). A
  `SubscriptionResumePoints` bean says where each annotated subscription resumes. Compiles unchanged.
- [A catch-up refuses a start that could skip an event committed below it](#a-catch-up-refuses-a-start-that-could-skip-an-event-committed-below-it).
  `startAtGlobalPosition` and `startAtDcbPosition` above 0 are refused at start, and deprecated for removal. Compiles
  with a removal warning.
- [A stream catch-up over an event store without positions replays from position 0](#a-stream-catch-up-over-an-event-store-without-positions-replays-from-position-0).
  `startAt = StartPosition.BEGINNING` replays the history over a store with stream position off, where from 0.30.0 to
  0.34.0 it got none of it. Compiles unchanged.
- [A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now).
  `restart-on-change-stream-history-lost` no longer affects a subscription the starter runs through a catch-up
  subscription, which is every subscription by default. Compiles unchanged.
- [A Spring Mongo event store sends a commit again when MongoDB can't say whether it succeeded](#a-spring-mongo-event-store-sends-a-commit-again-when-mongodb-cant-say-whether-it-succeeded).
  The starters now create `CommitRetryingMongoTransactionManager` and `CommitRetryingReactiveMongoTransactionManager`,
  and a blocking event store built by hand, or a reactive one built from a `ReactiveTransactionManager`, logs a warning
  until it uses one. Compiles unchanged.
- [A restart follows `resumeBehavior` for `startAt = BEGINNING_OF_TIME` and `startAt = NOW`](#a-restart-follows-resumebehavior-for-startat--beginning_of_time-and-startat--now).
  On the reactive stack a restart no longer replays the history of a `BEGINNING_OF_TIME` `@StreamSubscription`, and a
  `NOW` subscription no longer misses the events written while the application was down. On the blocking stack `NOW` with
  `SAME_AS_START_AT` starts at the present on every restart and no longer competes with the other instances, so every
  instance is delivered every event. If you supply your own durable blocking model without competing consumers, `NOW`
  with the default `resumeBehavior` now continues from its checkpoint. A reactive `NOW` subscription with the default `resumeBehavior` also asks the
  server where the feed is each time it registers and needs the answer only when no checkpoint is stored, so when it
  waits for its start, which is the default in `auto` subscription mode, the application does not start when no
  checkpoint is stored and the MongoDB server cannot answer. Compiles unchanged.
- [A subscription with no start position resumes from a catch-up's checkpoint](#a-subscription-with-no-start-position-resumes-from-a-catch-ups-checkpoint).
  On the blocking stack a subscription with `startAt` unset no longer skips the events written while the application
  was down when a catch-up's replay stopped before it went live. Compiles unchanged.
- [A handler method the bean inherits is registered](#a-handler-method-the-bean-inherits-is-registered). An annotated
  method that a bean's class inherits from a superclass, or gets as an interface default method, starts running, and
  replays the history on its first start when its `startAt` or `source = PUSH` asks for that. The application fails
  at startup when two beans run one annotated method, for example a bean of the class that declares it and a bean of
  a subclass, or when a bean behind a CGLIB proxy inherits a final subscription handler. A method without a handler
  annotation that shares its name and parameters with a package-private annotated method in another package fails at
  startup instead of running in that method's place. A method that repeats the handler annotation of such a method, or
  of a private superclass method, runs together with it, and with the same id the application fails at startup. A
  static method that hides an annotated static factory method of a superclass fails at startup the same way. A
  handler declared with a type variable gets only the type the bean's class gives it, which can narrow a handler that
  ran in 0.34.0, one of the bridge kind or one on a JDK proxy that can't be unwrapped. Compiles unchanged.
- [A write through the application service is refused while the application starts](#a-write-through-the-application-service-is-refused-while-the-application-starts).
  A blocking write from a `@PostConstruct` method, an `InitializingBean` or a `@Bean` method fails startup with
  `WriteRefusedException`, and so does a reactive one whose error reaches that method, for example because it blocks
  on the `Mono`. A reactive write subscribed without an error consumer stores nothing, and the application starts. A
  context whose event store bean is a Mockito mock fails startup with an `IllegalStateException`. Under `MANUAL` the
  synchronous handlers run from the start on writes through the application service. A handler that starts live,
  `@Projection` and `@Saga` by default among them, can get what is written directly to the event store while the
  application starts, except in the cases that section lists. A write while the
  synchronous subscription model is stopped, or one a paused synchronous subscription matches, is refused, also
  without a starter. Compiles unchanged.
- [A synchronous event dispatcher you implement breaks on `beforeWrite()`](#a-synchronous-event-dispatcher-you-implement-breaks-on-beforewrite).
  **Breaks the build** if you implement `SynchronousEventDispatcher` or `ReactiveSynchronousEventDispatcher` yourself,
  and an implementation compiled against 0.34.0 throws `AbstractMethodError`.
- [A synchronous handler the startup scan can't see fails the creation of its bean](#a-synchronous-handler-the-startup-scan-cant-see-fails-the-creation-of-its-bean).
  A `@Lazy` bean whose declared type hides its synchronous handler, created after the startup scan, throws an
  `IllegalStateException`. Compiles unchanged.
- [Five types the Spring Boot starters share move to an internal package](#five-types-the-spring-boot-starters-share-move-to-an-internal-package).
  `SubscriptionAnnotations`, `PushCatchupStatusImpl`, `AsynchronousSubscribables`, `AppliedAppendRecordingRegistry`
  and `PolledCatchupSignals` move to `org.occurrent.springboot.common.internal`, and `UpgradeToOccurrent_0_35` rewrites
  the references. Code that calls `invokeDescriptorFactory`, `runsImplementationOf` or `resolveTypeFilter` directly
  sees the changes the starters make to find inherited handlers. **Breaks the build** if you refer to one of the five.
- [Two RabbitMQ helpers that only the sources use move to an internal package](#two-rabbitmq-helpers-that-only-the-sources-use-move-to-an-internal-package).
  `RabbitMqDeliveryWorker` and `RabbitMqDeliveryFailureAction` move to `org.occurrent.broker.rabbitmq.blocking.internal`,
  and `UpgradeToOccurrent_0_35` rewrites the references. **Breaks the build** if you import either.
- [`PositionOrderedEventStores` moves to an internal package](#positionorderedeventstores-moves-to-an-internal-package).
  It moves to `org.occurrent.springboot.reactor.internal`, and `UpgradeToOccurrent_0_35` rewrites the references.
  **Breaks the build** if you import it.
- [A quarantined saga instance can be released, and quarantine is on by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default).
  `occurrent.saga.quarantine-after` defaults to 5 minutes, so a `@Saga` quarantines unless you set
  `occurrent.saga.quarantine-enabled=false`. A blank value fails startup and names `quarantine-enabled=false`. The
  `sagaSubscription-<id>` bean releases an instance. Compiles unchanged.

- [The MongoDB starter adds two health contributors for competing consumers](#the-mongodb-starter-adds-two-health-contributors-for-competing-consumers).
  With Spring Boot Actuator, `/actuator/health` is down when a competing consumer subscription was given up or keeps
  failing, or when the lease refresh keeps failing. Compiles unchanged.
- [`CompetingConsumerStrategy.hasLock` returns without waiting for other strategy calls](#competingconsumerstrategyhaslock-returns-without-waiting-for-other-strategy-calls).
  A strategy of your own whose `hasLock` waits for another call to the strategy delays a status read and the health
  response. Compiles unchanged.
- [A second push registration on a feed a parent context holds fails at startup](#a-second-push-registration-on-a-feed-a-parent-context-holds-fails-at-startup).
  A child context that registers a second `@Projection` or `@Saga` on a `PushSubscriptionModel` bean of its parent
  fails its refresh, where 0.34.0 refused it only within one context. Compiles unchanged.
- [A DCB subscription on a wrapped `CatchupThenPushSubscriptionModel` fails the startup](#a-dcb-subscription-on-a-wrapped-catchupthenpushsubscriptionmodel-fails-the-startup).
  A `@DcbSubscription`, or a DCB `@Projection` or `@Snapshot`, on a `ManualStartSubscriptionModel` or a
  `CompetingConsumerSubscriptionModel` around a `CatchupThenPushSubscriptionModel` throws
  `UnsupportedSubscriptionFilterException` at startup. Compiles unchanged.
- [A source built after a catch-up started fails its build](#a-source-built-after-a-catch-up-started-fails-its-build).
  A second RabbitMQ or Kafka source on one model or feed, built in an `ApplicationRunner`, a listener or a `@Lazy`
  bean after the catch-up started, fails its `build()`. Compiles unchanged.

### Brokers

- [A catch-up over both a stream and a DCB model refuses a position start without a filter](#a-catch-up-over-both-a-stream-and-a-dcb-model-refuses-a-position-start-without-a-filter).
  `CloudEventForwarder.forward(subscriptionId, startAt)` and `DomainEventForwarder.forward(subscriptionId, startAt)` are
  refused at a position checkpoint over such a model. Compiles unchanged.

#### RabbitMQ

- [A RabbitMQ source keeps the order of a queue and retries failed deliveries locally](#a-rabbitmq-source-keeps-the-order-of-a-queue-and-retries-failed-deliveries-locally).
  At a `prefetchCount` above 1, the events behind a failed one wait until it's acknowledged, where 0.34.0 applied them
  first. Keep `localRetryWindow` below the broker's `consumer_timeout`, and `stopAtDeliveryCount` below the queue's
  delivery limit. Compiles unchanged.
- [Wrapped RabbitMQ connections with automatic recovery](#wrapped-rabbitmq-connections-with-automatic-recovery).
  For automatic recovery, pass the Java client's own `AutorecoveringConnection` directly to either source builder.
  Both builders throw `IllegalArgumentException` if a wrapped connection or its channel implements `Recoverable`.
- [A RabbitMQ source consumes again after a recovery without topology recovery](#a-rabbitmq-source-consumes-again-after-a-recovery-without-topology-recovery).
  A source on the Java client's own recovering connection can register a new consumer after a recovery with topology
  recovery turned off. A source stops in three cases where it kept running in 0.34.0. Two log lines change their text.
  Compiles unchanged.
- [A blocking catch-up waits for its live feed before it replays](#a-blocking-catch-up-waits-for-its-live-feed-before-it-replays).
  A source built after its catch-up started no longer loses an event published before the source bound its queue,
  except a Kafka source set to `latest` or `by_duration`. An annotated subscription, projection, saga or snapshot
  whose source isn't built yet when it would wait for its catch-up catches up in the background and logs a warning.
  With `declareTopology(false)` a missing queue fails `build()`. Compiles unchanged.
- [A source built after a catch-up started fails its build](#a-source-built-after-a-catch-up-started-fails-its-build).
  A source built after a catch-up on its model or feed started reading fails its `build()`. Compiles unchanged.
- [A RabbitMQ build hands its retry the source whose ready was accepted](#a-rabbitmq-build-hands-its-retry-the-source-whose-ready-was-accepted).
  A retry after the accepted ready gets the same source, and a retry callback that waits for a catch-up or a delivery
  can wait forever. Compiles unchanged.

#### Kafka

- [A source built after a catch-up started fails its build](#a-source-built-after-a-catch-up-started-fails-its-build).
  A source built after a catch-up on its model or feed started reading fails its `build()`. Compiles unchanged.

### Snapshots

- [DCB snapshots resume from marker versions](#dcb-snapshots-resume-from-marker-versions). The DCB deciders and
  a `@Snapshot` DCB view save at marker versions, and ignore a snapshot 0.34.0 saved at a position. `Snapshot` gains two
  components. **Breaks the build** if you use a record pattern over `Snapshot`. A DCB application service with
  synchronous subscriptions on `noTransaction()` or a Spring executor no longer runs your domain function in its
  transaction executor's transaction outside a Spring transaction scope of yours. On the blocking service that holds only
  for a command that asks for marker versions, as a snapshot decider's does.
- [The reactive `executeAndReturnState` emits a non-null state](#the-reactive-executeandreturnstate-emits-a-non-null-state).
  The emitted state is declared non-null. Breaks the build only for a Kotlin `Mono<State?>` written by hand.

- [The snapshot stores and PositionBackfill retry a failing MongoDB call](#the-snapshot-stores-and-positionbackfill-retry-a-failing-mongodb-call).
  `SpringMongoSnapshotStore`, `ReactiveSpringMongoSnapshotStore` and `PositionBackfill` retry a transient failure by
  default, where 0.34.0 failed on the first one. Compiles unchanged.

- [A record pattern over `PositionBackfillResult` stops compiling](#a-record-pattern-over-positionbackfillresult-stops-compiling).
  `PositionBackfillResult` gains the component `streamsReordered`. **Breaks the build** if you use a record pattern
  over it.

### CloudEvent type mapping

- [A simple `ReflectionCloudEventTypeMapper` refuses a class it can't map back](#a-simple-reflectioncloudeventtypemapper-refuses-a-class-it-cant-map-back).
  An annotated subscription for such a class fails at startup, and an application service throws when it converts an
  event of that class. Compiles unchanged.

### The rewrite recipe

Run `UpgradeToOccurrent_0_35` while the project still depends on 0.34.0, and then move the dependency to 0.35.0.
`MoveAttemptNotMade_0_35`, `MoveSpringBootCommonTypesToInternal_0_35` and `MoveRabbitMqInternalTypes_0_35` look for each type at its old name, and once
the dependency is 0.35.0 no type has that name, so they change nothing.

- `org.occurrent.MigrateDcbDeciderConstructor_0_35` changes `new DcbDecider<>(decider, criteria, tags)` to
  `DcbDecider.from(decider, criteria, tags)`. See [DcbDecider holds a DecisionBoundary](#dcbdecider-holds-a-decisionboundary).
- `org.occurrent.MigrateDcbMarkerVersionsRecordPattern_0_35` adds the new bindings to a record pattern over
  `DcbAppendResult`, `DcbEventStream`, `DcbReadOptions` or `Snapshot`. See
  [DCB reads can resume from marker versions](#dcb-reads-can-resume-from-marker-versions) and
  [DCB snapshots resume from marker versions](#dcb-snapshots-resume-from-marker-versions).
- `org.occurrent.MigrateInMemorySubscriptionModelConstructor_0_35` changes a `new InMemorySubscriptionModel(..)` that
  passes `Executors.newCachedThreadPool()` and, if present, `LinkedBlockingQueue::new` to the constructor without them.
  See [An in-memory subscription holds a failed event](#an-in-memory-subscription-holds-a-failed-event).
- `org.occurrent.MigrateNativeMongoSubscriptionRecordPattern_0_35` adds the new binding to a record pattern over
  `NativeMongoSubscription`. See
  [A record pattern over `NativeMongoSubscription` stops compiling](#a-record-pattern-over-nativemongosubscription-stops-compiling).
- `org.occurrent.MoveAttemptNotMade_0_35` changes each reference to `RetryExecution.AttemptNotMade` to
  `org.occurrent.retry.AttemptNotMade`. See
  [A held event is withdrawn instead of delivered without the lease](#a-held-event-is-withdrawn-instead-of-delivered-without-the-lease).
- `org.occurrent.MoveSpringBootCommonTypesToInternal_0_35` changes each reference to `SubscriptionAnnotations` and its
  nested types, `PushCatchupStatusImpl`, `AsynchronousSubscribables`, `AppliedAppendRecordingRegistry` and
  `PolledCatchupSignals` to the package `org.occurrent.springboot.common.internal`. See
  [Five types the Spring Boot starters share move to an internal package](#five-types-the-spring-boot-starters-share-move-to-an-internal-package).
- `org.occurrent.MoveRabbitMqInternalTypes_0_35` changes each reference to `RabbitMqDeliveryWorker` and
  `RabbitMqDeliveryFailureAction` to the package `org.occurrent.broker.rabbitmq.blocking.internal`. See
  [Two RabbitMQ helpers that only the sources use move to an internal package](#two-rabbitmq-helpers-that-only-the-sources-use-move-to-an-internal-package).
- `UpgradeToOccurrent_0_35` itself changes each reference to `PositionOrderedEventStores` to the package
  `org.occurrent.springboot.reactor.internal`. See
  [`PositionOrderedEventStores` moves to an internal package](#positionorderedeventstores-moves-to-an-internal-package).
- No recipe rewrites a `DcbConsistencyToken` or the streams that create one. See
  [A consistency token holds the criteria it was read with](#a-consistency-token-holds-the-criteria-it-was-read-with).
- No recipe rewrites a record pattern over `SagaEnvelope`, `SagaEnvelope.TimerEntry`, `SagaFailure` or
  `SagaRunnerConfig`, for the reason in [this section](#why-there-is-no-recipe-1), and none changes how quarantine is
  configured. See
  [A quarantined saga instance can be released, and quarantine is on by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default).
- No recipe rewrites a record pattern over `PositionBackfillResult`. See
  [A record pattern over `PositionBackfillResult` stops compiling](#a-record-pattern-over-positionbackfillresult-stops-compiling).
- No recipe ports a `SagaStateStore` of your own, or adds the components the removed `SagaEnvelope` and `SagaFailure`
  constructors filled in. See [A `SagaStateStore` stores an encoded saga](#a-sagastatestore-stores-an-encoded-saga)
  and
  [The shorter `SagaEnvelope` and `SagaFailure` constructors are removed](#the-shorter-sagaenvelope-and-sagafailure-constructors-are-removed).

## A global position is no longer a saga redelivery key

A saga recognises a redelivered event by its `streamid` together with its `streamversion`, and by nothing else. From
0.31.0 to 0.34.0 it also recognised an event without a stream key by its `position`, and that skipped events it had
never applied. The reason is in [ADR 150](../architecture/decisions/0150-a-global-position-is-not-a-saga-redelivery-key.md),
and the report is [#1298](https://github.com/johanhaleby/occurrent/issues/1298).

### Who is affected

A saga that receives events with a `position` and no `streamid` and `streamversion`. Events read from an Occurrent
event store have both, so a saga fed only from the store is not affected.

A custom feed that drops the stream key is affected, and so is an event whose `streamid` or `streamversion` cannot be
read. 0.34.0 treated an unreadable value as absent.

### What changes

| The event | `REQUIRED` (the default) | `BEST_EFFORT` |
| --- | --- | --- |
| Has `streamid` and `streamversion` | Applied, a redelivery is skipped | Applied, a redelivery is skipped |
| Has only a `position`, or nothing | Refused with `SagaRedeliveryDetectionException` | Applied with a warning, and a redelivery runs the reactions again |
| Has a `streamid` or `streamversion` that cannot be read | Refused with `SagaRedeliveryDetectionException` | Refused with `SagaRedeliveryDetectionException` |

An event the saga applies without a key can no longer be quarantined, since quarantine identifies the event it stopped
on by its key. Releasing a quarantined instance can apply such an event again, when the instance applied the same event
before it was quarantined.

### What to do

Forward `streamid` and `streamversion` from the feed, and the saga recognises its redeliveries.

If the feed cannot supply them, set `RedeliveryDetection.BEST_EFFORT` with `@Saga(redeliveryDetection = ..)` or
`SagaRunnerConfig.withRedeliveryDetection(..)`. Do that only when every command the saga issues is safe to receive
more than once.

If the exception reports an unreadable `streamid` or `streamversion`, fix the feed that wrote the value. Neither setting
lets the event through.

### Stored saga state

A saga instance saved by 0.31.0 to 0.34.0 may hold a `positionWatermark`. 0.35.0 loads it and ignores it, and the field
is gone from that instance's document after its next save. A document without the field reads as `null`, and
`SagaEnvelope.positionWatermark()` is deprecated.

0.35.0 reads a document that 0.34.0 saved. 0.34.0 can't read an instance that 0.35.0 stored as `ACTIVE_MARKED`, and
going back to 0.34.0 needs one step for those, as
[the stored saga state for late versions](#stored-saga-state-1) describes. Stop every 0.34.0 node that runs
sagas before any 0.35.0 node starts, and stop every 0.35.0 node before 0.34.0 starts again, as
[Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it) says.

A failure record whose input is `position:N` was written for a position-only event. On an `ACTIVE` instance 0.35.0
treats it as no record, so the next failure starts a fresh budget and the next successful delivery clears it.

A `QUARANTINED` instance keeps its record and stays quarantined. This finds the ones that hold such a record:

```javascript
db.<collection>.find({ failureInput: /^position:\d+$/ })
```

The [runbook for a quarantined saga instance](../runbooks/quarantined-saga-instance.md) says what to do with them.

### Why there is no recipe

No signature changes, so there is nothing for `UpgradeToOccurrent_0_35` to rewrite. Whether a feed can supply the
stream key, or should use `BEST_EFFORT`, depends on the feed.

## A resume at a position through a `DurableSubscriptionModel` stores the checkpoint

In 0.33.0 and 0.34.0, `RepositionableSubscriptions.findIn(durableModel)` answered the model the
`DurableSubscriptionModel` wraps, since the durable model didn't implement `RepositionableSubscriptions` and the
lookup went past it. A `resumeSubscription(subscriptionId, startAt)` through that answer resumed the subscription at
`startAt` and stored nothing, so a restart before the next event resumed from the checkpoint stored earlier.

From 0.35.0 the lookup answers the `DurableSubscriptionModel` itself when the model it wraps can resume at a position,
and empty otherwise. Its `resumeSubscription(subscriptionId, startAt)` stores the position as the subscription's
checkpoint, then resumes the wrapped model there.

* `StartAt.checkpoint(..)` stores that checkpoint.
* `StartAt.now()` stores the position the wrapped model's `globalCheckpoint()` answers. When it answers `null`, the
  call throws `IllegalStateException`, nothing is stored and the subscription stays paused.
* `StartAt.subscriptionModelDefault()` resumes from the stored checkpoint, as `resumeSubscription(subscriptionId)`
  does.
* A subscription the wrapped model reports as running throws `SubscriptionAlreadyRunningException`, and nothing is
  stored or resumed.
* Any other subscription subscribed without checkpointing, or one the wrapped model doesn't report as paused, is passed
  on to the wrapped model and nothing is stored.
* A checkpoint the wrapped model's new `restartsAt(..)` answers `false` for is passed on to the wrapped model and
  nothing is stored. The method answers `false` unless the model overrides it. The MongoDB subscription models answer
  `false` for a `GlobalCheckpoint`, a `CatchupTimeCheckpoint`, a time and every other checkpoint their change stream
  can't open at. They open at the present when they subscribe at one, so a stored one would make a restart skip
  events.

The checkpoint is written with the same write condition as every other checkpoint the durable model writes. A node
whose write the checkpoint storage refuses, because another node has written with a newer lease, gets
`CheckpointWriteConditionNotFulfilledException` and the subscription stays paused. When the wrapped model's resume
throws after the write, the checkpoint stored before is put back with the write condition the position was stored
with and the exception is thrown, so a failed reposition leaves the stored position as it was before the call. When
nothing was stored before, the new checkpoint stays.

The MongoDB subscription models stop waiting for a running event handler one second into a pause, so a handler can
still be running when the resume stores the position. Once it returns, the checkpoint of its event isn't stored over
that position, and neither is a quiet position read before the resume. A restart then resumes from the position you
asked for. A plain `resumeSubscription(id)` drops those saves the same way when it asks the wrapped model to resume at
the stored checkpoint. That includes a catch-up's position or a time on the MongoDB models, which go on from their own
position for those checkpoints. A plain resume of a subscription the wrapped model reports as
running throws `SubscriptionAlreadyRunningException` and drops nothing. A subscription that runs again by the time the
resume reads the stored checkpoint, after a resume that didn't go through the durable model, such as the wrapped
model's own `start()`, has its saves dropped too. A restart before a later event stores its checkpoint then delivers
again the events whose saves were dropped, and none is skipped. After such a resume, when the wrapped model goes on from its own position, no quiet
position is saved over a checkpoint another node stored during the pause until the resumed subscription stores the
checkpoint of an event. An evaluation of the start position that found no checkpoint stored before such a resume, or
a restart after a lost history, stored a position records no first position over it. One that read a stored checkpoint
before then doesn't store this node's version with that checkpoint, since on the MongoDB storages that write could
replace a later operation time the resume stored with the earlier one read. One that read it once `subscribe(..)` had
decided the start position throws `IllegalStateException`, as one that found no checkpoint does, and evaluating again
starts from the stored checkpoint. One that read it while `subscribe(..)` decided the start position reads the stored
checkpoint again and starts from it.

A catch-up model whose live delegate is a `DurableSubscriptionModel` now has the position stored when it resumes the
durable model at one. [Section 29 of the 0.34.0 upgrade guide](upgrading-to-0.34.0.md#29-a-blocking-subscription-that-resumes-from-another-nodes-catch-up-position-replays-from-it) says such a resume stores nothing until the first live
position or the quiet save. That section stays as it was released, and over a durable model it no longer holds.

A blocking catch-up model with checkpoint storage that resumes a subscription at a checkpoint or at now also replaces a
stored position a catch-up replays from, such as the one its replay stored, whatever its live delegate, when a restart
can start from what it stores instead. So a `resumeSubscription(subscriptionId)` after a later pause doesn't replay
from that position, as it could in 0.34.0. At now it stores the present position, and throws `IllegalStateException`
when it can read none. At a time after the beginning without a live start, a stream catch-up stores that time with the
present position as its live start, in the `position:time;v:2;` form that
[A catch-up keeps its live start in the checkpoints it stores](#a-catch-up-keeps-its-live-start-in-the-checkpoints-it-stores)
describes, and 0.34 refuses that form. While a replay that `subscribe(..)` started is still running for a subscription
paused during that replay, it stores nothing and reads no present position.
[When a catch-up loses its live start on every replay](#when-a-catch-up-loses-its-live-start-on-every-replay) lists
the positions such a resume stores and the ones it doesn't.

There is nothing to change in your code unless it depends on the checkpoint staying where it was after a resume at a
position. A `DurableSubscriptionModel` over a repositionable subscription model you wrote yourself stores nothing on a
resume at a position, as in 0.34.0. To have the position stored, override `RepositionableSubscriptions.restartsAt(..)`
in that model to answer `true` for every checkpoint a subscription it subscribes there starts reading at. Apart from a
time a stream catch-up stores in the `;v:2;` form, nothing stored changes format, and there is no OpenRewrite recipe for
this. See
[ADR 151](../architecture/decisions/0151-a-capability-that-acts-on-a-subscription-is-not-found-past-a-wrapper.md) and
[#1253](https://github.com/johanhaleby/occurrent/issues/1253).

## A first position a checkpoint storage can only write unconditionally is refused

A durable subscription that starts at the model default, with no checkpoint stored, records its first position before
anything is delivered. `DurableSubscriptionModel` and `ReactorDurableSubscriptionModel` write it with
`CheckpointWriteCondition.ifAbsent()`, so of two nodes recording one at the same moment, only one write is stored. Both
models record one for a `StartAt.dynamic(..)` that answers `StartAt.subscriptionModelDefault()` too, and the Spring
Boot starters store a live start as the first checkpoint the same way. With a write version, `DurableSubscriptionModel`
first asks the storage to store the position and the version in one write, as
[A durable subscription's first position is stored with the write version](#a-durable-subscriptions-first-position-is-stored-with-the-write-version)
describes.

### Who is affected

An application with a `CheckpointStorage` of its own that answers `false` from `evaluatesWriteConditionsFor(String)`,
which every implementation does unless it overrides `evaluatesWriteConditions()` or `evaluatesWriteConditionsFor`.
The `UpgradeToOccurrent_0_33` recipe from the 0.33.0 upgrade, through its `AddCheckpointStorageConditionalWriteStubs`
step, adds stubs that keep `evaluatesWriteConditions()` at `false`, so a storage it migrated is affected until it implements the conditions.

Every `CheckpointStorage` Occurrent ships answers `true` apart from `SpringRedisCheckpointStorage` for two kinds of
id. In Cluster-safe mode it answers `false` for an id Redis Cluster can't put in one slot with its version key, such
as `{}orders`, and its javadoc says no id an application would choose is built like that by accident. It also answers
`false` for an id in the reserved namespace of its version key, but its `read(..)`, `exists(..)` and `save(..)` refuse
such an id with `IllegalArgumentException`. Occurrent reads the stored checkpoint before it decides on a first
position, so a subscription with such an id fails on that read, as it did in 0.34.0.

### What changes

In 0.34.0 such a storage got the first position written unconditionally, and the model logged a warning. Two nodes
recording a first position at the same moment could then overwrite each other's and lose the events between the two
positions for good.

From 0.35.0 the subscription is refused with `IllegalStateException` before anything is written for it:

* `DurableSubscriptionModel` throws from `subscribe(..)`, where it refuses a subscription that has no start position to
  record. When a cancel on another node deletes the stored checkpoint before the subscription first starts, the
  subscription starts from the checkpoint read during `subscribe(..)` and records no first position, so it can deliver
  events again but skips none.
* `ReactorDurableSubscriptionModel` signals it on `Subscription.waitUntilStarted()`.
* Both Spring Boot starters fail startup when they would store a live start as the subscription's first checkpoint.
  For a handler on a bean built after startup, the creation of that bean fails instead.

Under `CompetingConsumerSubscriptionModel`, the exception reaches `subscribe(..)` on a node that holds the lease when
the subscription is made, and on every node whose model is stopped then. Every other node logs it as a warning when it
gets the lease and gives the lease back, and does that again each time it gets the lease.

A subscription that records no first position isn't refused, whatever the storage answers. That covers a checkpoint
already stored, a `StartAt` of your own that doesn't resolve to the model default, `StartAt.now()` and a dynamic one
answering it included, and a starter subscription at `NOW` with `resumeBehavior = SAME_AS_START_AT`.

### What to do

Make the storage evaluate `CheckpointWriteCondition.ifAbsent()` and answer `true` from `evaluatesWriteConditions()`,
or from `evaluatesWriteConditionsFor(String)` for the ids it evaluates conditions for. Or use one of the storages
Occurrent ships.

To keep the 0.34.0 behaviour and accept the loss, configure

```java
new DurableSubscriptionModelConfig(EveryN.everyEvent()).startWhenFirstPositionCanBeOverwritten(true)
```

or the same method on `ReactorDurableSubscriptionModelConfig`. With a Spring Boot starter, set

```properties
occurrent.subscription.start-when-first-position-can-be-overwritten=true
```

The starter reads only the property before it stores a first checkpoint, so the config method alone doesn't stop that
refusal. The MongoDB starters pass the property to the durable subscription model they build, so the property is all
that model needs. An application that defines its own `SubscriptionModel` bean gets no durable model from the starter,
and the one it builds reads only its own config, so it needs the config method as well as the property. There is no OpenRewrite recipe for this. See
[ADR 184](../architecture/decisions/0184-a-first-position-a-checkpoint-storage-can-only-write-unconditionally-is-refused.md).

## A durable subscription's first position is stored with the write version

### Who is affected

An application whose `DurableSubscriptionModel` has a `CheckpointWriteVersionSource`, such as the
`CompetingConsumerCheckpointWriteVersionSource` the Spring Boot starter uses for a competing consumer, and either
records the first position of a subscription that starts at the model default with no checkpoint stored, or
subscribes from a checkpoint already stored, such as the start position the Spring Boot starter stores for the
subscription at registration, or resumes a paused subscription with `resumeSubscription(id)` while a checkpoint is
stored. Compiles unchanged.

### What changes

In 0.34.0 that first position was written with `CheckpointWriteCondition.ifAbsent()` and no write version, so a node
that had lost its lease could write over it until the new lease holder saved its next checkpoint. From 0.35.0 the
model first calls the new `CheckpointStorage.resolveFirstCheckpointRace(subscriptionId, candidate, writeVersion)`,
which stores the first position and the version in one write. `NativeMongoCheckpointStorage`,
`SpringMongoCheckpointStorage`, `SpringRedisCheckpointStorage` and `InMemoryCheckpointStorage` implement it, so once
every node runs 0.35.0, a first position stored with the newest version refuses the old lease holder's writes from
then on.

When two nodes record a first position at the same moment, what happens depends on what the other node stored:

| Stored by the other node | 0.35.0 |
| --- | --- |
| A newer version than this node's | The call writes nothing, and `subscribe` throws `CheckpointWriteConditionNotFulfilledException`, since the node that stored that version holds a newer lease. Under `CompetingConsumerSubscriptionModel`, `subscribe` returns instead, and the subscription waits until this node gets the lease, unless the wrapped model still holds the subscription because cancelling it there failed. `subscribe` then throws the refusal, with the failed cancel added to it. 0.34.0 handled this like any other lost race, without looking at the version. |
| The position this node read, with the same version, an older one or none | This node's version is stored with it, and the subscription starts from it. |
| Another operation time on the MongoDB storages, with the same version, an older one or none | The earlier of the two positions is stored with this node's version, and the subscription starts from it. |
| A resume token or generic checkpoint on the MongoDB storages whose delivery started later than this node's position, with the same version, an older one or none | This node's position is stored over it with this node's version, and the subscription starts from it. See [the section on where a delivery started](#a-first-position-race-compares-a-resume-token-by-where-its-delivery-started). |
| Any other checkpoint, with the same version, an older one or none | The call writes nothing, and `subscribe` throws `StartPositionAlreadyPinnedException`, as in 0.34.0. On the Redis and in-memory storages this is every other stored checkpoint. On the MongoDB storages it is a resume token or generic checkpoint whose delivery started no later than this node's position or that is stored without a `lineageOrigin`, and a legacy one stored under `subscriptionPosition`. |

When the MongoDB subscription models decide the start position after `subscribe` has returned,
`CheckpointWriteConditionNotFulfilledException` is logged at `ERROR` there and not retried. Under
`CompetingConsumerSubscriptionModel` the subscription is paused once the lease strategy reports that another node
holds the lease, and this node competes for it again.

During a rolling upgrade, a 0.34.0 node that has lost its lease settles a lost race without a version, so on the
MongoDB storages it can replace a first position a 0.35.0 node stored with an earlier one, which delivers events
again but skips none.

A subscribe that starts from a checkpoint already stored now stores this node's version with it first, through the
new `CheckpointStorage.storeWriteVersion(subscriptionId, writeVersion)`, and starts from the checkpoint the call
answers. The same four storages implement it, and it leaves the stored checkpoint as it is, whatever checkpoint that
is. When nothing is stored any more, because a cancel on another node deleted the checkpoint after the read, it writes
nothing, and the subscription starts from the checkpoint read without a version, as in 0.34.0. So does an evaluation
of the start position after a later `subscribe` of the same id stopped the checkpoint writes of the subscription. That
covers the start position the Spring Boot starter stores at registration, which it writes
without a version, and on the MongoDB storages a checkpoint an older Occurrent version stored under the legacy
`subscriptionPosition` field. In 0.34.0 a node that had lost its lease could store the checkpoint of a later event
over the position the new lease holder started from. When the new holder stopped before its first save, the next one resumed
after the events in between and never delivered them. When the storage holds a newer version, `subscribe` throws
`CheckpointWriteConditionNotFulfilledException`, and under `CompetingConsumerSubscriptionModel` it returns and the
subscription waits for the lease, unless the wrapped model still holds it, as for a first position above.

A plain `resumeSubscription(id)` stores this node's version with the stored checkpoint the same way before it resumes.
That includes a resume where the wrapped model goes on from its own position, because the stored checkpoint is still
the one stored before a subscribe at a checkpoint of the caller's own. This node's version stored with that checkpoint
doesn't count as a change by another node, also when the write that stored it threw, so a later resume still goes on
from the wrapped model's own position. When the storage holds a newer version, it throws `CheckpointWriteConditionNotFulfilledException`,
nothing is resumed and the subscription stays paused. When `CompetingConsumerSubscriptionModel` resumes the
subscription because this node got the lease, it gives the lease back and the node stays a candidate for it.

### What to do

If you catch `StartPositionAlreadyPinnedException` from `subscribe` to alert or to subscribe again, a lost race
against a node with a newer version throws `CheckpointWriteConditionNotFulfilledException` instead. So do a
subscribe and a plain `resumeSubscription(id)` from a stored checkpoint whose version is newer than this node's.
Under `CompetingConsumerSubscriptionModel` the new exception reaches `subscribe` only when the wrapped model still
holds the subscription because cancelling it there failed. Otherwise the subscription waits for the lease.

A storage of your own that doesn't override the three-argument `resolveFirstCheckpointRace`, or answers it empty,
gets the `ifAbsent()` write and no version, as in 0.34.0. Until the next checkpoint write stores the version, a node
that had lost its lease can write over the first position, which delivers events again but skips none. To get the
version stored with the first position in one write, override the three-argument `resolveFirstCheckpointRace` as its
javadoc describes. One that doesn't override `storeWriteVersion` stores no version with a checkpoint already stored,
and the subscription starts from that checkpoint as in 0.34.0. Override it as its javadoc describes to close that.
There is no OpenRewrite recipe for this.

## A save from a later position is refused once a start position moved it earlier

### Who is affected

An application whose blocking `DurableSubscriptionModel` has a `CheckpointWriteVersionSource` and stores its
checkpoints in `NativeMongoCheckpointStorage` or `SpringMongoCheckpointStorage`, with the same subscription started on
more than one node, as under `CompetingConsumerSubscriptionModel`. Compiles unchanged. For the reactor stack, see
[A reactor node starts again from a checkpoint another node moved earlier](#a-reactor-node-starts-again-from-a-checkpoint-another-node-moved-earlier).

### What changes

Node H stores its first position and its version, and delivers from that position. When node B starts the same
subscription at the present, at an earlier position, B's position is stored and keeps H's version. In 0.34.0 the next
save of H stored a later position over B's, and no node delivered the events between the two.

From 0.35.0 the native and Spring MongoDB checkpoint storages refuse that save. A `notOlderThan` write of a resume token or an operation
time throws `CheckpointWriteConditionNotFulfilledException`, with a stored version that isn't newer than the version
of the write, until a write replaces the stored checkpoint. Storing a version with the stored checkpoint, as a plain
`resumeSubscription(id)` does, ends the refusal too.

The durable model calls `handleStoredPositionMovedEarlier` on each `StartRefusalListener` added with
`addStartRefusalListener`, or logs an error when none is added, and throws the refusal on. The MongoDB subscription
models log it and stop delivering to the subscription, and nothing resumes it on its own.
`CompetingConsumerSubscriptionModel` pauses the subscription and resumes it while this node holds the lease. The
resume replays from B's position, so the events after H's position are delivered again.

A `resumeSubscription(id, startAt)`, on the durable model or on a stream catch-up model, and the position the durable
model stores after a lost change stream history, store this node's version with the stored checkpoint when the storage
refuses them this way, and write once more. When the wrapped model's resume then throws, the durable model puts back
the checkpoint it stored the version with, B's position, and not the one it read before B's position was stored.

`ReactorCheckpointStorage` refuses such a save by a generation it stores with the checkpoint, not by its version, and
the reactor durable model then starts the subscription again from the stored checkpoint on its own. See
[A reactor node starts again from a checkpoint another node moved earlier](#a-reactor-node-starts-again-from-a-checkpoint-another-node-moved-earlier).

### What to do

Under `CompetingConsumerSubscriptionModel`, nothing. Without it, add a `StartRefusalListener` to the durable model, or
watch for the error log, and pause and resume the subscription with `pauseSubscription(id)` and
`resumeSubscription(id)`. Make the listener's work asynchronous, since the model calls it on the delivering thread,
which a pause from that thread would wait for.

If you treat every `CheckpointWriteConditionNotFulfilledException` as a moved lease, a stored version that isn't newer
than the version of the write means this refusal instead.

There is no OpenRewrite recipe for this.

## A reactor node starts again from a checkpoint another node moved earlier

### Who is affected

An application whose `ReactorDurableSubscriptionModel` wraps a `ReactorMongoSubscriptionModel` and stores its
checkpoints in `ReactorCheckpointStorage`, with the same subscription started on more than one node. Compiles
unchanged.

### What changes

Node H stores its first position and delivers from it. Node B starts the same subscription from an earlier position,
for example one read when B registered the subscription while its model was stopped, and `resolveFirstCheckpointRace`
writes B's position over H's checkpoint. In 0.34.0 the next save of H, after an event or of a quiet position, stored a
later position over B's. When B stopped before it had delivered the events between the two positions, no node
delivered them.

From 0.35.0 `ReactorCheckpointStorage` stores a `generation` field with the checkpoint, and adds one to it each time
`resolveFirstCheckpointRace` writes a position over a stored checkpoint. The durable model sends each save with the
generation its start read, and the storage refuses a save made under an older generation in the same write. The stored
checkpoint stays at B's position, and H starts the subscription again from it on its own, with a WARN log. H's
handler then gets the events after B's position again, so they arrive at least once, and on both nodes. They also
arrive out of order, since H's handler gets them after it has handled later events, up to the one whose save was
refused. A second move of the checkpoint makes H start again once more.

When the subscription is paused, cancelled or shut down on H before H has started it again, H keeps that call. A
paused subscription starts again paused and delivers nothing until it is resumed, and a cancelled one doesn't start
again.

A subscription started from a `StartAt` passed to the subscribe, such as `StartAt.now()`, reads the stored generation
when it starts, so its first save is refused too when B moves the checkpoint earlier after that. In 0.34.0 that first
save stored H's position over B's. The subscription starts and delivers events without waiting for that read, and only
its saves wait for it, so a storage that doesn't answer delays its saves, not its start.

A cancel on H still deletes the stored checkpoint, as in 0.34.0. When B moves the checkpoint earlier after the cancel
read it, the delete leaves B's checkpoint in place, also when the delete failed and is tried again. A subscribe of the id on H that starts while that cancel runs
doesn't write H's checkpoint back over B's either, and starts from B's position. In 0.34.0 the delete could remove
B's checkpoint, and the subscribe could write H's checkpoint back over it.

The `subscribe(filter, startAt)` that returns a `Flux` stores no checkpoint, so none of this applies to it.

A checkpoint stored by 0.34.0 has no `generation` and counts as 0 until a node on 0.35.0 writes a position over it.
During a rolling upgrade a 0.34.0 node writes its checkpoints without the field, so it behaves as in 0.34.0. Its saves
are never refused, each of its writes removes the generation again, and a position it writes over a stored checkpoint
makes no 0.35.0 node start again.

### What to do

Make sure the handler copes with an event that arrives again after a later one. The WARN log `Checkpoint save of
subscription <id> was refused, since another node moved its checkpoint to an earlier position` shows when it happens.
When no checkpoint is stored by the time H starts again, for example because another node cancelled the id, H logs
`Delivery of subscription <id> ends, since it could not start again from its stored checkpoint after its checkpoint
save was refused` at ERROR, and a new subscribe of the id on H starts it. A call to `ReactorCheckpointStorage.save`
that doesn't come from the durable model is never refused this way.

There is no OpenRewrite recipe for this.

## A first-position race compares a resume token by where its delivery started

### Who is affected

An application that stores checkpoints in `NativeMongoCheckpointStorage`, `SpringMongoCheckpointStorage` or
`ReactorCheckpointStorage` and starts the same subscription on more than one node, and code of your own that calls
the two-argument `resolveFirstCheckpointRace` on one of them. Compiles unchanged.

### What changes

From 0.35.0 these storages store a `lineageOrigin` field with a checkpoint, the operation time of the first position
its delivery started from. An operation time written over nothing stored gets itself as its `lineageOrigin`, and any
other checkpoint written over nothing stored gets none. The exception is a save in `ReactorCheckpointStorage`, over
nothing stored, of the checkpoint that storage last read for the id with a `lineageOrigin`. That save stores the
origin it read. A read that finds nothing, or a checkpoint without one, doesn't change what that storage remembers,
and it remembers at most 1024 ids, dropping first the id whose last save, or last read that found a `lineageOrigin`,
came longest ago. A first-position race that writes an operation time as its candidate sets it to that operation
time, and every other write keeps the stored one.

Node H stores its first position and then the resume token of an event it delivered. Node B read an earlier position
before that and stores it only now. In 0.34.0 the two-argument `resolveFirstCheckpointRace` answered empty for H's
resume token, B kept it, and no node delivered the events between B's position and H's. From 0.35.0 the call writes
B's position over the resume token when its `lineageOrigin` is later than B's position, and answers B's position. The
native and Spring storages also store the `positionMovedEarlier` mark with it, which refuses H's next `notOlderThan`
save, as
[a save from a later position is refused once a start position moved it earlier](#a-save-from-a-later-position-is-refused-once-a-start-position-moved-it-earlier)
describes. B starts there. The
three-argument `resolveFirstCheckpointRace` compares the same way.

A checkpoint that a version before 0.35.0 stored has no `lineageOrigin`, and is compared as in 0.34.0. So is a
checkpoint that a node still on 0.34.0 writes again, since that write doesn't keep the field. An ordinary restart keeps
its stored checkpoint, because its `lineageOrigin` is earlier than the position the restart reads.

A resume token or a generic checkpoint that 0.35.0 stores without `lineageOrigin` is compared as in 0.34.0 too, so B
keeps it, and when B starts from it the events between B's position and the first position of the delivery
that stored it are skipped. 0.35.0 stores one that way whenever it writes a checkpoint that isn't an operation time
over nothing stored, apart from the `ReactorCheckpointStorage` save above, and a resume token or generic checkpoint
written over a checkpoint stored without one keeps none. For example:

- The first checkpoint a node stores is a resume token, such as the first event save of a subscribe at an explicit
  `StartAt.now()`, which records no first position.
- A `cancelSubscription(id)` on another node deletes the checkpoint while H goes on delivering, and H's next write
  isn't of an operation time, such as the save of an event, a quiet save, or a `resumeSubscription(id, startAt)` at a
  resume token.
- A `ReactorDurableSubscriptionModel` subscribe takes over the checkpoint delete of a cancel and writes the resume
  token back over nothing stored, after that `ReactorCheckpointStorage` read the id with a different checkpoint stored
  with a `lineageOrigin`, or dropped the read from what it remembers.

### What to do

Nothing, unless code of your own reads the checkpoint documents. Those now have the `lineageOrigin` field. Upgrade
every node of an application to 0.35.0 before you rely on this, since a node on 0.34.0 removes the field each time it
writes a checkpoint.

There is no OpenRewrite recipe for this.

## A quiet position whose save throws a checked exception is logged

### Who is affected

An application whose blocking `DurableSubscriptionModel` saves quiet positions with `saveQuietPositionEvery(..)`, over
a `CheckpointStorage` that throws a checked exception without declaring it, as a storage written in Kotlin can.
Compiles unchanged.

### What changes

In 0.34.0 the model logged a `RuntimeException` from the save of a quiet position and tried again after the interval,
and a checked exception reached the wrapped subscription model that asked for the save. From 0.35.0 a checked exception
is logged at `WARN` and tried again after the interval too. A `CheckpointWriteConditionNotFulfilledException` and an
`Error` still reach the wrapped model.

After any checkpoint write that throws, the next quiet save reads the stored checkpoint first, since the write may or
may not have stored its position. It saves the quiet position only when what it reads is the checkpoint of the latest
event or a position the model wrote after that event. A read that throws is logged and tried again after the interval.

### What to do

Nothing, unless an error handler of the wrapped model counts on seeing that checked exception. `DurableSubscriptionModel`
logs it instead, at `WARN` with the message "Failed to save the quiet position of subscription". There is no
OpenRewrite recipe for this.

## `start(true)`, `stop()` and `shutdown()` of a blocking MongoDB model no longer call your overrides

### Who is affected

An application with a subclass of `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` that overrides
`resumeSubscription(String)`, `pauseSubscription(String)` or `cancelSubscription(String)` and counts on the model calling
that override from `start(true)`, `stop()` or `shutdown()`. An application whose executor runs a task on the thread that
hands it over, such as a `ThreadPoolExecutor` with `CallerRunsPolicy` or a Spring `SyncTaskExecutor`, and whose action
reads thread-bound context such as the MDC or a `ThreadLocal`, is affected too. Compiles unchanged.

### What changes

In 0.34.0 `start(true)` resumed each paused subscription through `resumeSubscription(String)`, `stop()` paused each
running one through `pauseSubscription(String)`, and `shutdown()` cancelled each one through
`cancelSubscription(String)`, all while the model held its monitor. An override that was slow, or that waited for
something, kept `pauseSubscription`, `cancelSubscription` and `subscriptionIds()` of every other subscription waiting
too. The same monitor was held while `subscribe` applied the filter, called `asString()` on a custom checkpoint and
handed the subscription to the executor, so a slow filter stage, a slow `asString()` or an executor with
`CallerRunsPolicy` had the same effect.

From 0.35.0 the model resumes, pauses and cancels these subscriptions itself, so your override is called only when your
own code or a model that wraps the MongoDB model calls it. A blocking catch-up's `start(true)`, for example, calls
`resumeSubscription(String)` on the model it wraps, as
[its section](#a-blocking-catch-ups-starttrue-starts-the-wrapped-model-with-startfalse) describes. `subscribe`, `resumeSubscription(..)` and `start(true)` hand the subscription to the executor after
the model releases its monitor, and `subscribe` applies the filter and checks the start position before it takes the
monitor. `resumeSubscription(String)` and `resumeSubscription(String, StartAt)` are no longer `synchronized`, and take
the monitor themselves while they resume. `start(true)` hands each resumed subscription to the executor from a thread of
its own, so with `CallerRunsPolicy` or a `SyncTaskExecutor` that change stream runs on that thread instead of on the
thread that called `start(true)`, and an MDC or a `ThreadLocal` set on the caller isn't seen by its action.

`ReactorMongoSubscriptionModel` already resumed, paused and cancelled through its own methods. From 0.35.0 it also
applies the filter and checks the start position of `subscribe` before it takes its monitor.

### What to do

Nothing, unless a subclass of yours overrides one of these methods to do something on every resume, pause or cancel.
Move that work into an override of `start`, `stop` or `shutdown` that calls `super`. To see each resume of a
`start(true)`, start the model without resuming and resume each paused subscription yourself:

```java
public class AuditedSubscriptionModel extends NativeMongoSubscriptionModel {

    // constructors omitted

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        super.start(false);
        if (resumeSubscriptionsAutomatically) {
            subscriptionIds().stream()
                    .filter(this::isPaused)
                    .map(this::resumeSubscription)
                    .forEach(Subscription::waitUntilStarted);
        }
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        audit("resume", subscriptionId);
        return super.resumeSubscription(subscriptionId);
    }
}
```

`stop()` and `shutdown()` work the same way. Do the work for each id in `subscriptionIds()` and then call `super.stop()`
or `super.shutdown()`.

It's important to keep in mind that an override that is `synchronized` and calls `super.resumeSubscription(..)` holds
the model's monitor while the subscription is handed to the executor, as in 0.34.0. Drop `synchronized` from the
override, or synchronize on an object of your own, to keep other subscriptions from waiting for it.

If the action of a subscription that `start(true)` resumes reads an MDC or a `ThreadLocal`, set it inside the action, or
use an executor that runs its tasks on its own threads. There is no OpenRewrite recipe for this.

## A capability that acts on a subscription is not found past a wrapper

In 0.33.0 and 0.34.0 the blocking `capability(type)` answered the model itself when it implemented `type`, and
otherwise unwrapped a `SubscriptionModelWrapper` and asked the model beneath. Every `findIn(..)` method calls it. So
`RepositionableSubscriptions.findIn(competingConsumerModel)` answered the model the `CompetingConsumerSubscriptionModel`
wraps, and a `resumeSubscription(subscriptionId, startAt)` through that answer ran the subscription while the competing
consumer still had it as paused and held no lease for it. A node that didn't hold the lease could then run the
subscription next to the node that did.

From 0.35.0 a wrapper is unwrapped only for a capability that a wrapper's own state doesn't depend on:

* `IntrospectableSubscriptions` and `ReplayAwareSubscriptions`, which answer questions about subscriptions.
* `QuietPositionReportingSubscriptions`, which adds and removes a listener that is told positions.
* `Pushable`, which takes events in at the bottom of the stack.
* `HistoryLossReportingSubscriptions`, which a catch-up model reaches under a durable model.
* `StartRefusalReportingSubscriptions`, which a competing consumer model reaches under a durable model, so it can
  give back the lease of a subscription whose start the MongoDB model refused. A blocking catch-up model implements it
  itself. It passes the listener on to the MongoDB model under it, and also tells the listener when it holds a
  subscription paused because the live start of its replay is gone.

Every other capability is found only on a model that implements it. That is `RepositionableSubscriptions`,
`Subscribable`, `CancellableSubscriptions`, `SubscriptionModelLifeCycle`, `SubscriptionModel`,
`CheckpointAwareSubscriptionModel`, `StreamSubscriptionModel` and `DcbSubscriptionModel`.

* `RepositionableSubscriptions.findIn(..)` on a `CompetingConsumerSubscriptionModel` or a
  `ManualStartSubscriptionModel` answers empty. There is no way to resume a competing subscription at a position yet.
  Pause and resume it through the `CompetingConsumerSubscriptionModel`. Over a `DurableSubscriptionModel` the resume
  starts from the stored checkpoint. The exception is a subscription subscribed at a `StartAt.checkpoint(..)` of its own
  that has stored no checkpoint yet, while the checkpoint and write version stored for the id are the ones read when it
  was subscribed, or that read failed. Its resume goes on from the position the model it wraps has read to. [#1304](https://github.com/johanhaleby/occurrent/issues/1304) decides how a resume at
  a position through a competing consumer should work.
* `capability(CheckpointAwareSubscriptionModel.class)`, or another model type, on a wrapper that doesn't implement it
  answers empty where it used to answer the model beneath. On the stack the Spring Boot starter builds, a
  `CompetingConsumerSubscriptionModel` over a `CatchupSubscriptionModel` over a `DurableSubscriptionModel`, it used to
  answer the `DurableSubscriptionModel`, and a `subscribe` through it went around both the catch-up and the competing
  consumer. Subscribe through the outermost model instead.
* A `SubscriptionModelWrapper` of your own is found for an acting capability only if it implements it. Implement it on
  the wrapper, update the wrapper's own state for the subscription and then forward to the model it wraps. The
  observing capabilities are still found through your wrapper without any change. A wrapper of your own that a
  `CatchupSubscriptionModel` or a `StreamCatchupSubscriptionModel` wraps has to implement `RepositionableSubscriptions`
  and forward to the model beneath. Otherwise the catch-up model treats it as a model that can't be resumed at a
  position, and resuming a subscription from a position the catch-up model stored throws `IllegalStateException`.

[Section 29 of the 0.34.0 upgrade guide](upgrading-to-0.34.0.md#29-a-blocking-subscription-that-resumes-from-another-nodes-catch-up-position-replays-from-it) says a resume at a position reached through `RepositionableSubscriptions.findIn(..)`
on a `CompetingConsumerSubscriptionModel` goes to the catch-up model under it. That section stays as it was released, and
from 0.35.0 there is no such resume.

The code compiles unchanged, and there is no OpenRewrite recipe, because the method signatures are the same and only
what the lookup answers changes. Nothing stored changes. See
[ADR 151](../architecture/decisions/0151-a-capability-that-acts-on-a-subscription-is-not-found-past-a-wrapper.md) and
[#1251](https://github.com/johanhaleby/occurrent/issues/1251).

## A `CompetingConsumerListener` can be told the same thing twice, and after the call returns

In 0.34.0 a `CompetingConsumerListener` added to `SpringMongoLeaseCompetingConsumerStrategy` or
`NativeMongoLeaseCompetingConsumerStrategy` was told each change of a lease once. A `registerCompetingConsumer`,
`releaseCompetingConsumer` or `unregisterCompetingConsumer` told the listeners of the change it made before it
returned, and threw what they threw. An `OutOfMemoryError` at the wrong moment could lose a grant or a prohibition for
good, which [#1349](https://github.com/johanhaleby/occurrent/issues/1349) fixes, and the fix needs both promises to go.

### Who is affected

Code that implements `CompetingConsumerStrategy.CompetingConsumerListener` itself and adds it to one of the two MongoDB
lease strategies with `addListener`. `CompetingConsumerSubscriptionModel` adds itself as a listener and handles
everything below, so a competing consumer built on it needs no change.

### What changes

* A listener can be told the same thing twice in a row. That can happen, for example, after an `OutOfMemoryError` cut a
  call short, when a lease is lost while the strategy works out what to tell, and in every round for as long as a
  listener keeps throwing an `Error`.
* A listener can be told a prohibition with no grant before it. A grant that was undone before the strategy got to tell
  it may never be told, but the prohibition after it is.
* A register, release or unregister may call the listeners before it returns, and throw what they throw, but only for
  the change it made itself and only while nothing else is calling them about that consumer, and anything else they
  are told, which can include that change, comes on a notifier thread, before or after the call returns, where what
  they throw is logged. A listener's `Error` that came out of `subscribe`, `resume` or `cancel` in 0.34.0 can end up
  only in the log, at ERROR.

### What to do

* Act on each call as "this is now true" rather than as "this just changed". On `onConsumeGranted`, start consuming
  unless the subscriber already does. On `onConsumeProhibited`, stop unless it has already stopped. A second call with
  the same answer then does nothing.
* Don't expect the listener to have been called once `registerCompetingConsumer`, `releaseCompetingConsumer` or
  `unregisterCompetingConsumer` returns. Use the `boolean` that `registerCompetingConsumer` returns when the caller
  needs to know at once whether it got the lease, and ask `hasLock(subscriptionId, subscriberId)` before it consumes.
  `hasLock` answers `false` while the listeners are still owed a prohibition for that consumer, so right after a
  register that returned `true` it can answer `false` until they have heard it. See
  [A held event is withdrawn instead of delivered without the lease](#a-held-event-is-withdrawn-instead-of-delivered-without-the-lease).
* Don't count on catching what the listener throws around one of those calls. Handle the failure inside the listener,
  since on a notifier thread the strategy only logs it.

The code compiles unchanged, and there is no OpenRewrite recipe, because no signature changes. Nothing stored changes.
See [ADR 156](../architecture/decisions/0156-a-refresh-round-tells-the-listeners-what-they-have-not-heard.md).

## A held event is withdrawn instead of delivered without the lease

`CompetingConsumerSubscriptionModel` asks `CompetingConsumerStrategy.hasLock` before it runs the action of a competing
subscription for an event, and holds the event while the answer is no. In 0.34.0 a pause on the loss of the lease, a
cancel, a stop, a shutdown, or a call that only asked whether the wrapped model ran the subscription let the held event
through to the action. The node that held the lease could run the same event, so it reached the handler on two nodes.
[#1195](https://github.com/johanhaleby/occurrent/issues/1195) fixes that.

### Who is affected

* A subscription model of your own that a `CompetingConsumerSubscriptionModel` wraps, directly or under
  `DurableSubscriptionModel`, a blocking catch-up model or `ManualStartSubscriptionModel`.
* A `SubscriptionModelWrapper` of your own between a `CompetingConsumerSubscriptionModel` and a MongoDB subscription
  model.
* A `CompetingConsumerStrategy` of your own.
* Code that names `org.occurrent.retry.internal.RetryExecution.AttemptNotMade`.

A competing consumer built only from Occurrent's own blocking models over MongoDB, with one of the MongoDB lease
strategies, needs no change. The Spring Boot starter builds one.

### What changes

* Over a wrapped model that declares the new `RedeliveringSubscriptions` capability with `true`, a held event is
  withdrawn instead of let through. The action throws `org.occurrent.retry.AttemptNotMade`, and the wrapped model moves
  no position past the event and delivers it again on a later resume or start. That happens once a pause or cancel of
  the subscription, or a stop of the wrapped model, has returned, once the shutdown of the wrapped model has begun, and
  when an interrupt ends the wait once `shutdown()` has begun. A call that only asks about a subscription, or starts the
  wrapped model, leaves the event waiting for the lease.
* `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel` declare it. `DurableSubscriptionModel`, the blocking
  catch-up models and `ManualStartSubscriptionModel` answer what the model they wrap answers.
  `InMemorySubscriptionModel` doesn't declare it.
* Over such a model, three rare cases still let the event through without the lease, and log a WARN each time. They are a subscription
  the competing consumer has forgotten, an interrupt before `shutdown()` has begun, and an event delivered on a thread
  that is inside a call the competing consumer makes into the wrapped model.
* Over a wrapped model that doesn't declare it, the event is let through as in 0.34.0, and the competing consumer logs a
  WARN that names `RedeliveringSubscriptions` the first time it does that.
* `hasLock` on `SpringMongoLeaseCompetingConsumerStrategy` and `NativeMongoLeaseCompetingConsumerStrategy` answers
  `false` while the strategy still owes its listeners a prohibition for that consumer, also when the node holds the
  lease again by then. The `CompetingConsumerStrategy.hasLock` contract asks the same of every strategy.
* A blocking catch-up replay that a subscribe started, and whose action withdrew an event, runs again once the
  subscription is resumed or `start(true)` is called.
* A blocking catch-up replay that runs again starts from the checkpoint another node stored meanwhile, when it can use
  it. When that node had already gone live, this node then tries to go live from the stored checkpoint without a
  replay, which can fail.
  Otherwise the replay starts from the last position this node stored. The cases where events are delivered again are
  listed below.
* `AttemptNotMade` moves from the nested `RetryExecution.AttemptNotMade` to `org.occurrent.retry.AttemptNotMade`.

The event is delivered again from the stored checkpoint only on a stack with a `DurableSubscriptionModel`, directly or
under a catch-up model. Over a bare MongoDB subscription model the node delivers again from its own position in memory.

Delivery stays at-least-once in these cases:

* A node that stalls after `hasLock` answered `true`, for example in a long GC pause, runs the action once it wakes up,
  also when its lease expired meanwhile.
* A MongoDB clock that runs ahead of the node's can make `hasLock` answer `true` after another node took the lease, as
  the `CompetingConsumerStrategy.hasLock` javadoc describes.
* An action still running when the node loses its lease runs on. A pause or a stop keeps the lease until the action has
  ended, as
  [A competing consumer keeps its lease until its delivery has ended](#a-competing-consumer-keeps-its-lease-until-its-delivery-has-ended)
  describes, with the cases where it doesn't.
* A catch-up replay that loses the lease while it reads history is held by the pause at once, and runs again once the
  node gets the lease back. It delivers again the events that the checkpoint it starts from doesn't cover, up to 999
  with the Spring Boot starter, which stores a position every 1,000 events. As after a restart, it can deliver more
  again when an event was written while the history was read, or when MongoDB no longer has the change stream history
  from the checkpoint's live start, see
  [ADR 144](../architecture/decisions/0144-a-catch-up-checkpoint-keeps-the-live-start-it-read-before-the-replay.md).
  In 0.34.0 the replay went on until the
  handover, so the next event reached the action after the pause had returned. See
  [#1256](https://github.com/johanhaleby/occurrent/issues/1256) and
  [#1528](https://github.com/johanhaleby/occurrent/issues/1528).
* A catch-up replay that runs again starts from this node's own last stored position when it can't rely on the stored
  checkpoint, and then delivers again what another node delivered meanwhile. That happens when the checkpoint is gone or
  can't be read, when MongoDB no longer has the change stream history from it, and when you subscribed with an explicit
  start position while an older checkpoint was stored for the id.
  [ADR 161](../architecture/decisions/0161-a-held-event-is-withdrawn-instead-of-delivered-without-the-lease.md) lists
  every case. See [#1514](https://github.com/johanhaleby/occurrent/issues/1514).
* A catch-up replay built with `dontUseCheckpointStorage()` has stored no position, so when it runs again after a
  withdrawn event it starts from where the subscription asked to start, and this node delivers again the events it
  replayed before the withdrawn one.

With checkpoint fencing on, `occurrent.subscription.competing-consumer.fence-checkpoints` in Spring Boot, a checkpoint
write from the node that lost the lease is refused, so the stored checkpoint doesn't move backwards. The fencing
doesn't stop the action.

### What to do

* For a subscription model of your own, implement `RedeliveringSubscriptions` and answer `true` from
  `redeliversAnAttemptNotMade()` only when the model honours the contract in its javadoc. When the action throws
  `AttemptNotMade`, the model moves no position past the event, doesn't retry it or report it as a failure, and
  delivers it again when the subscription is resumed or started. It waits for the delivering thread only in a pause,
  cancel, stop or shutdown, and there only for a limited time. It never waits for it in any other call, a subscribe, a
  resume and a start included, since the competing consumer waits for such a call to return before it shuts the model
  down. If the model can't do that, leave the capability out. The competing consumer then lets the held
  event through as in 0.34.0 and logs a WARN.
* For a `SubscriptionModelWrapper` of your own, implement `RedeliveringSubscriptions` and answer what the model beneath
  answers, as `DurableSubscriptionModel` does, as long as the wrapper stores no position past an event whose action
  threw `AttemptNotMade`. `findIn` doesn't look past a wrapper for this capability, so without it the competing
  consumer treats the whole stack as one that doesn't deliver the event again.
* For a `CompetingConsumerStrategy` of your own, answer `false` from `hasLock` while the strategy still owes its
  listeners an `onConsumeProhibited` for a lock the subscriber lost, also when it holds the lock again by then. A
  strategy that answers `true` then lets the held event run under the new lock, although another node may have
  delivered it in between.
* Change a reference to `org.occurrent.retry.internal.RetryExecution.AttemptNotMade` to
  `org.occurrent.retry.AttemptNotMade`. `UpgradeToOccurrent_0_35` does that for you.

The code compiles unchanged unless it names `RetryExecution.AttemptNotMade`. Nothing stored changes. See
[ADR 161](../architecture/decisions/0161-a-held-event-is-withdrawn-instead-of-delivered-without-the-lease.md).

## A competing consumer keeps its lease until its delivery has ended

In 0.34.0 `CompetingConsumerSubscriptionModel` gave up the lease of a subscription as soon as the wrapped model's
`pauseSubscription(..)` or `stop()` returned. Over `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` that
is at most a second after the call, also when the action is still running or `DurableSubscriptionModel` is still storing
the checkpoint. Another node then got the lease and ran the same event while the first node was still in it. A pause
called from inside the action gave the lease up at once, and `shutdown()` gave up every lease whether or not an action
was still running. [#1513](https://github.com/johanhaleby/occurrent/issues/1513) fixes that.

### Who is affected

* An application that runs competing consumers over a MongoDB subscription model, directly, under
  `DurableSubscriptionModel` or under a blocking catch-up model, and pauses, stops or shuts them down while an action
  can be running. The Spring Boot starter builds one.
* Code that expects another node to take over a subscription within about a second of a pause or a stop.

### What changes

* `pauseSubscription(..)` and `stop()` return as fast as before. The node keeps the lease until the delivery the wrapped
  model was running has ended, which covers the action, its retries and the checkpoint save, and gives it up then. Until
  then the node goes on renewing the lease, and no other node gets the subscription while the renewals reach MongoDB.
* A pause called from inside the action keeps the lease until that action has returned and the checkpoint is stored.
* A `resumeSubscription(..)` before the delivery has ended keeps the lease, so the node goes on consuming.
* The lease is kept for as long as the delivery runs. A WARN that says the competing consumer still holds its lease
  after it was paused or stopped is logged every 10 seconds until then.
* `shutdown()` waits at most 5 seconds for the deliveries, counted from when it begins shutting the wrapped model down,
  and the MongoDB lease strategies go on renewing the leases while it waits. A subscription still delivering after that keeps its lease, which is
  no longer renewed and expires after the lease time, so the subscription starts on another node only then. Giving up
  the other leases takes at most 5 seconds more.
* A `shutdown()` called from an action doesn't wait for the delivery that runs that action, since that delivery ends
  only once `shutdown()` has returned. The node gives up that lease once the action has returned and the checkpoint is
  stored, if that happens within the same 5 seconds. The MongoDB lease strategies stop renewing that lease before
  `shutdown()` returns, so when the action runs longer than the lease time after that, another node can take the
  subscription over while the action still runs.
* A pause after the lease was lost, and a cancel, give the lease up at once as before.
* Over a blocking catch-up model the lease is also kept while the catch-up replays, hands over to the live model,
  repositions or holds a parked replay for the subscription, until each replayed event the catch-up let through is
  handled and its position stored, when the catch-up stores one.
* Over a wrapped model of your own, a pause or stop gives the lease up once the pause or stop of the wrapped model has
  returned, and `shutdown()` once the wrapped model's `shutdown()` has returned, as in 0.34.0. A slow action there can
  still run on two nodes at once.

### What to do

* In a rolling upgrade, the node that gives a lease up is the one that waits, so the takeover changes only once the
  departing node runs 0.35.0.
* If an action can run for a long time, expect its node to keep the subscription that long after a pause or stop, and
  watch for the WARN.
* If you count on a quick takeover at shutdown, keep the actions short enough to end within the 5 seconds.

The code compiles unchanged, and there is no OpenRewrite recipe, because no signature changes. Nothing stored changes.
See [ADR 198](../architecture/decisions/0198-a-competing-consumer-gives-up-its-lease-once-its-delivery-has-ended.md).

## An in-memory subscription holds a failed event

In 0.34.0, when the `RetryStrategy` of an `InMemorySubscriptionModel` subscription gave up on an event, the thread that
ran the subscription ended and Occurrent logged nothing. `isRunning(id)` still answered `true`, `accept(..)` kept
queueing events nobody handled, and `waitUntilAllEventsProcessed` returned normally.
[#1098](https://github.com/johanhaleby/occurrent/issues/1098) fixes that for the in-memory model.

### Who is affected

* Tests and applications that use `InMemorySubscriptionModel` with a retry strategy that gives up, such as
  `RetryStrategy.none()` or one with `maxAttempts(..)`.
* Code that constructs an `InMemorySubscriptionModel` with an `ExecutorService` or a queue supplier.
* A subscription whose filter can throw, for example through a `DataFieldReader` that fails on a payload.

### What changes

* When the retries give up, the subscription holds the event and logs the failure once at `ERROR`. A hold on the action
  calls no action until it's recovered, but the filter still runs on the events admitted after the held one. Those the
  filter rejects are dropped at once, and those it accepts wait behind the held one in order. A hold on the filter calls
  nothing more, and every event admitted after it waits behind it. An event whose action throws `AttemptNotMade` is
  still dropped and logged at `DEBUG`.
* `InMemorySubscription.hold()` returns the `Hold`, with `stage()` (`MATCHING` or `HANDLING`), `event()` and `cause()`.
  `subscribe(..)` is still declared to return `Subscription`, so cast it to `InMemorySubscription`.
  `Hold.recover()` runs the retry strategy again from the stage that failed, and answers `ACCEPTED`. A later call on the
  same `Hold` answers `ALREADY_REQUESTED`, and a call once the subscription is cancelled answers `CANCELLED`.
* While a subscription holds an event, `isRunning(id)` answers `false`. `isPaused(id)` still answers whether someone
  paused it, and `accept(..)` still admits events to it unless it's paused.
* `waitUntilAllEventsProcessed(..)` waits for the events admitted when it's called, and an event admitted during the wait
  no longer extends it. It throws `IllegalStateException` as soon as one of those subscriptions holds an event, with the
  handler's or matcher's failure as the cause. It also throws when such a subscription is cancelled before its events
  are handled. A timeout message names the busy subscriptions, followed by `(retrying after ...)` and the latest failure
  when a retry is under way.
* Each subscription calls its filter's matcher on its own thread, and `accept(..)` calls no matcher. When the matcher
  throws, the exception no longer comes out of `accept(..)` as in 0.34.0. The subscription calls the matcher again under
  the retry strategy, and a matcher that keeps throwing holds the event at `MATCHING`.
* Each subscription runs on a platform thread of its own, which isn't a daemon thread, the same as the cached pool in
  0.34.0. `shutdown()` waits up to 5 seconds for those threads and then interrupts the ones still running.
* A held subscription keeps every event admitted behind it in memory until it's recovered or cancelled. An event its
  filter rejects is never kept.
* The constructors `InMemorySubscriptionModel(ExecutorService, RetryStrategy)`,
  `InMemorySubscriptionModel(ExecutorService, RetryStrategy, Supplier<BlockingQueue<CloudEvent>>)` and
  `InMemorySubscriptionModel(ExecutorService, RetryStrategy, Supplier<BlockingQueue<CloudEvent>>, DataFieldReader)` are
  removed. `InMemorySubscriptionModel(RetryStrategy, DataFieldReader)` is new.

The default retry strategy, `RetryStrategy.fixed(200)`, retries forever, so a subscription that uses it never holds an
event. A failure then shows only in `InMemorySubscription.retryCause()` and in the timeout message of the wait.

### What to do

* Run `UpgradeToOccurrent_0_35`. It rewrites a `new InMemorySubscriptionModel(..)` that passes the 0.34.0 defaults,
  `Executors.newCachedThreadPool()` and `LinkedBlockingQueue::new`, and removes the imports nothing uses any more:

  | 0.34.0 | 0.35.0 |
  | --- | --- |
  | `new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy)` | `new InMemorySubscriptionModel(retryStrategy)` |
  | `new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy, LinkedBlockingQueue::new)` | `new InMemorySubscriptionModel(retryStrategy)` |
  | `new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy, LinkedBlockingQueue::new, dataFieldReader)` | `new InMemorySubscriptionModel(retryStrategy, dataFieldReader)` |

* Change any other call by hand, such as one with an executor of your own, a bounded queue, a Kotlin source or a
  subclass that calls `super(executor, retryStrategy)`. Drop the executor and the queue supplier. The model no longer
  lets you choose its threads or its queue.
* If a test expected `waitUntilAllEventsProcessed` to return once a failing handler's retries ran out, expect the
  `IllegalStateException` instead, or recover the hold and wait again.
* If you watch a subscription's health, read `hold()` or `isRunning(id)`, and `retryCause()` for a retry that never
  gives up.

See [ADR 199](../architecture/decisions/0199-an-in-memory-subscription-holds-an-event-whose-retries-gave-up.md).

### A competing consumer refuses to compete over an in-memory model

A `CompetingConsumerSubscriptionModel` built on an `InMemorySubscriptionModel` now throws an `IllegalStateException`
from `subscribe(..)` when the subscription would compete for its lease. The same holds for one built on a
`ManualStartSubscriptionModel` around an `InMemorySubscriptionModel`. It throws before it asks the lease strategy or the
in-memory model for anything. The in-memory model keeps no history, so in 0.34.0 a consumer that took the lease
over never got the events the previous owner had queued and not yet handled.

A subscription whose `StartAt` returns `null` for the competing consumer model doesn't compete, and every node gets
every event:

```java
StartAt doesNotCompete = StartAt.dynamic(context ->
        context.subscriptionModelType() == CompetingConsumerSubscriptionModel.class ? null : StartAt.now());
competingConsumerModel.subscribe("subscriberId", "subscriptionId", null, doesNotCompete, this::handle);
```

If only one node may handle each event, build the competing consumer model on a durable subscription model, such as
the MongoDB one, instead.

## A saga applies a stream version that arrives after a higher one

Up to 0.34.0 a saga kept the highest stream version it had applied for each stream, and skipped every later event at or
below it. That loses an event whenever a stream's events reach the saga out of order. `KafkaTopicPerTypeDestinationResolver`
orders one stream's events of one type and nothing across types, so a saga that listens to two event types of a stream
can see version 1000 of one type before version 2 of the other. The reason is in
[ADR 154](../architecture/decisions/0154-a-saga-tells-a-late-stream-event-from-a-redelivery-per-event-type.md), and the
report is [#1305](https://github.com/johanhaleby/occurrent/issues/1305).

### Who is affected

A saga fed through a broker or a partitioner that does not keep a stream's events in version order. A saga fed straight
from an Occurrent event store, in order, applies events as before. Every saga on `SpringMongoSagaStateStore` is
affected by how 0.35.0 stores its instances, whatever feeds it. Stop every 0.34.0 node that runs sagas before any
0.35.0 node starts, and run an `updateMany` before you go back to 0.34.0, as [the stored saga state for late versions](#stored-saga-state-1) describes.

### What changes

The saga keeps the highest applied version per stream and event type. For an event of a stream:

| The event's stream version | What the saga does |
| --- | --- |
| Above the highest applied version of its event type | Applies it |
| Equal to that version, or one the saga recorded as applied | Skips it as a redelivery |
| Below it by less than the reorder window and not recorded | Applies it, since it arrived late |
| Below it by the reorder window or more, and not pending | Skips it and logs a warning once per stream |
| Pending, however far below it | Applies it and removes it from pending |

A reaction that ran for a late event runs once. A redelivery of that event is skipped.

An event from the start event's stream with a lower version than the start event is skipped whatever its type, as in
0.34.0, since it happened before the instance started. A start event that arrives late follows the table above.

An event is pending when it was handed to the saga and failed. The instance records its stream version before the
exception reaches the subscription, whether or not quarantine is on, so a broker that parks the event afterwards does
not lose it. An operator who replays the parked event after the instance has applied more than a window of later
versions still gets it applied, once. An instance keeps every pending version until it applies, and logs a warning
naming the stream and the type when a failure takes one stream's pending versions of one type past the window.

An instance that failed on an event under 0.34.0 or earlier holds that failure in its failure record, which names the
event but not its type. If another event fails before the first is offered again, the failure record is replaced, and the
instance keeps the first event's stream version in `legacyFailed` for its stream. The version is applied when it comes
back however far behind it is, and it is removed from the list once it is applied or fails again with its type known.

### The reorder window

The window is 256 by default. Change it with `SagaRunnerConfig.withReorderWindow(int)` when the feed reorders further:

```java
SagaRunnerConfig config = SagaRunnerConfig.defaults().withReorderWindow(1024);
```

A saga declared with `@Saga` always uses the default, since there is no annotation attribute or Spring property for it.
An event further behind than the window that did not fail in the saga is lost in the way it was lost before 0.35.0, and
the warning says which stream it came from. That is the precondition for exactly-once. The feed keeps a stream's order to
within the window per event type, or the event failed in the saga. Feeds that can reorder deeper than 256 versions are a
listener that delivers from several threads, and a Kafka topic whose partition count was raised after events were
produced. A larger window keeps more numbers in every instance. Raising the window later does not bring back what an
instance has already forgotten, because the `horizon` keeps every version at or below it skipped. The larger window
applies to the versions that arrive after the change.

### A saga can keep an event that comes before its start event

An event that reaches an instance before its start event is acknowledged and skipped for good, as in 0.34.0. To have
the saga store the event and apply it right after the start event, turn keeping on:

```java
SagaRunnerConfig config = SagaRunnerConfig.defaults().withKeepEventsBeforeTheStart(true);
```

In Spring Boot set `occurrent.saga.keep-events-before-the-start=true`, which applies to every `@Saga`.

Turn it on in these two cases:

- The feed can deliver events out of order, such as a Kafka topic with several partitions, several RabbitMQ consumers
  on a queue, or a source that parks a start event that keeps failing and goes on with the next event. Kept events
  don't help when a later start event of the same stream then starts the instance, as the list below says.
- An event of another stream can come before the start event and has to count, such as a payment in a stream of its own
  that is written before the order that starts the instance.

Leave it off when the saga handles events that often belong to no instance. With it on:

- Every event of an instance that never starts is stored with an instance that hasn't started, and nothing removes them
  until the start event comes or you call `SagaStateStore.delete(sagaId)`. `SagaInstances` lists such an instance as
  `ACTIVE`.
- An event of another stream is applied after the start event however old it is. An event from the start event's own
  stream with a lower version is never applied. It's removed once the instance starts, and the saga logs a `WARN` that
  names it. That includes the events kept between a start event the source parked and a later start event of the same
  stream that started the instance.
- The state store has to write atomically, so `SpringMongoSagaStateStore` needs a replica set, which can have one
  member, or a sharded cluster, also with quarantine off.

An instance that is quarantined on its start event records the events that reach it after that, with keeping on or off,
and `SagaSubscription.release(sagaId)` applies them after the start event, in the order they arrived. When you turn keeping off again, an instance
that holds events still applies them after its start event.

### Stored saga state

A saga instance document gains a `streamMarks` field. It holds, per stream, a `floor` and a list of event types, and
each type has its highest applied `mark`, the `applied` versions below it and a `horizon`, the highest version it has
stopped remembering, and a `pending` list of event types with the `versions` of each that failed. A document without
`pending` reads as nothing pending. A `legacyFailed` list of stream versions, kept per stream beside `floor`, holds the
failures described above, and a document without it reads as an empty list. It also holds the version of a 0.35.0
failure record that the store couldn't take in full, once another input's failure replaces it while `pending`
doesn't list its version. The saga writes such a record without its message and lists its version as pending only
when it is at or below `floor`, or when a later failure of the same event could write the listing. The stream of the
event that started the instance also holds that event's version, in `startVersion`. `pending` is a list rather than a map because
stream ids and event types can contain dots. An instance holds at most 256 `applied` versions per stream and event
type, so a document grows by some kilobytes for an instance that listens to a few streams, and every save rewrites them.
A release of a quarantined instance also keeps every version it applies, and the write that ends the release, which
makes the instance `ACTIVE`, completes it or quarantines it again, trims them back to the reorder window.

A document saved by 0.31.0 to 0.34.0, or by an earlier 0.35.0 build, has no `streamMarks`. It reads as a floor equal to
each stream's watermark, so everything the instance has already seen stays skipped, and a version above the watermark
is applied as before. Late versions are recognised from the instance's next save on.

`streamWatermarks` is still written with the highest version of each stream. 0.34.0 knows nothing of `streamMarks`,
and a 0.34.0 save that applies an event replaces the whole document and drops them. The next 0.35.0 node would then skip a
version that failed and waits to be applied again, or a late version, as applied already. To stop that, 0.35.0 stores
an `ACTIVE` instance that holds `streamMarks` with the status `ACTIVE_MARKED` (`SpringMongoSagaStateStore.ACTIVE_MARKED`)
and reads it back as `SagaStatus.ACTIVE`. Every event with a stream version adds marks, so that is every instance a
0.35.0 node has handled such an event for, and the instance keeps the status while it holds marks. 0.34.0 decodes the
status with `SagaStatus.valueOf` and throws on `ACTIVE_MARKED`, so a 0.34.0 node fails on such an instance instead of
saving it. The subscription, or the source's delivery failure policy, decides what then happens to the event.

`ACTIVE_MARKED` is there so that a deploy that runs a 0.34.0 node next to a 0.35.0 node fails loudly instead of
dropping the marks, and it doesn't make that deploy safe. A 0.34.0 node can park or lose the event, as the rest of
this section describes, and nothing a 0.35.0 node does stops that. So stop every 0.34.0 node that runs sagas before any
0.35.0 node starts, which takes the service that hosts the sagas down between the two, as
[Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it) says.

If a 0.34.0 node runs anyway, a saga fed from a Kafka or RabbitMQ source gets that failure in its handler on that node, and the source's
`DeliveryFailurePolicy` decides what happens to the message. With `REDELIVER`, the default, the source delivers the
message again once per poll for as long as a 0.34.0 node consumes it, and the messages behind it on that partition or
queue wait. With `PARK`, the source publishes the message to its parking topic or exchange and acknowledges it, so the
instance never gets it. Occurrent has no tool that moves a parked message back. Once every saga node runs 0.35.0,
publish each parked message again to the topic or exchange the saga consumes, with the headers and body it was parked
with. A message with a stream id and version that the instance applied already is skipped, as on any
redelivery. A 0.34.0 node recorded nothing for a message it parked, so 0.35.0 handles the republished message like any
late version. When its version is `reorderWindow` (256 by default) or more behind what the instance has applied of
that stream and event type, the saga skips it and logs a warning once per stream. So republish soon after the
deploy. An event that a 0.35.0 node parked after it failed in the saga is different, since that failure recorded it
as pending, and the saga applies it whenever it arrives again.

What a 0.34.0 node that runs next to a 0.35.0 node does with an event for an `ACTIVE_MARKED` instance depends on what
feeds the saga:

- An Occurrent subscription, or a Kafka or RabbitMQ source with `REDELIVER`, delivers the event again and again, so the
  saga's subscription, or the partition or queue, stalls on it, the same way it stalls on a quarantined instance, as
  [Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it) describes.
  With a competing-consumer strategy, or a partition or queue that a 0.35.0 consumer takes over, the stall ends once a
  0.35.0 node gets the event. Without competing consumers every node gets every event, so the 0.34.0 node's own
  subscription stalls until that node stops. Stopping every 0.34.0 node ends it either way.
- A Kafka or RabbitMQ source with `PARK` parks the event and acknowledges it, as the previous paragraph says. It parks
  every event it gets for such an instance, which is every instance a 0.35.0 node has handled an event with a stream
  version for. In a Kafka consumer group each restart rebalances the partitions, so a partition a 0.35.0 node consumed
  can move to a 0.34.0 consumer, which then parks every event for the instances that 0.35.0 node handled. Publish the
  parked messages again once every saga node runs 0.35.0. A message whose version is `reorderWindow` or more behind
  what the instance has applied is skipped with a warning.
- A `PushSubscriptionModel` that your own code pushes events into throws the exception back to that code. When your
  code doesn't push the event again, the instance never gets it. Push each event that failed again once every saga
  node runs 0.35.0. One whose version is `reorderWindow` or more behind what the instance has applied is skipped with a
  warning.

A 0.34.0 node's timer poller asks for `ACTIVE` instances only, so the timers of an `ACTIVE_MARKED` instance wait while a 0.34.0 node
holds the timer lease.

`findByStatus(ACTIVE, ..)` matches both strings. A query you wrote by hand for `status: "ACTIVE"`, and an alert built
on one, doesn't find an `ACTIVE_MARKED` instance, so match both strings:

```javascript
db.getCollection("saga-order-fulfilment")
  .find({ status: { $in: ["ACTIVE", "ACTIVE_MARKED"] } }, { state: 0 })
```

With quarantine on, which is the default, an instance may be stored as `QUARANTINED_RECORDING` too, so go back to
0.34.0 with the steps in
[Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it), which include
the ones here. To go back to 0.34.0, stop every 0.35.0 node. Then list the `ACTIVE_MARKED` instances that hold a version
that failed and waits to be applied again, in `pending` or `legacyFailed`. 0.34.0 skips every version at or below the
stream's watermark, so it never applies such a version once a later version of its stream was applied. The query lists
every instance that holds such a version, so it lists more instances than the ones that lose one:

```javascript
db.getCollection("saga-order-fulfilment")
  .find({ status: "ACTIVE_MARKED", $or: [
      { "streamMarks.pending.versions.0": { $exists: true } },
      { "streamMarks.legacyFailed.0": { $exists: true } } ] }, { state: 0 })
```

Give every `ACTIVE_MARKED` instance back its plain status before a 0.34.0 node starts:

```javascript
db.getCollection("saga-order-fulfilment")
  .updateMany({ status: "ACTIVE_MARKED" }, { $set: { status: "ACTIVE" } })
```

0.34.0 ignores the marks, and a 0.34.0 save that applies an event replaces the whole document and drops them. A version
that failed and waits to be applied again is then skipped when a later version of its stream was applied, and a late
version below the stream's watermark is skipped too, as on 0.34.0. Upgrading again reads an instance whose marks were
dropped as an old document.

### A record pattern over `SagaEnvelope` or `SagaRunnerConfig` stops compiling

A record pattern has to name every component of the canonical constructor. `SagaEnvelope` gains `streamMarks` as its
14th component, and `SagaRunnerConfig` gains `reorderWindow`, `keepEventsBeforeTheStart` and `historyWithoutEffects` as
its 6th, 7th and 8th:

```java
// Before, stops compiling
case SagaRunnerConfig(var pollInterval, var batchLimit, var maxCas, var detection, var quarantineAfter) -> ...

// After
case SagaRunnerConfig(var pollInterval, var batchLimit, var maxCas, var detection, var quarantineAfter,
                      var reorderWindow, var keepEventsBeforeTheStart, var historyWithoutEffects) -> ...
```

The same applies to `SagaEnvelope`, which needs a `var streamMarks` after its `failure` binding and a
`var quarantineSkipCount` after that, and to an `instanceof` pattern as much as a `switch` case. `SagaCodec` stores
`SagaEnvelope.StreamMarks` and `SagaEnvelope.TypeMark` with the rest of the instance, so a `SagaStateStore` needs
nothing for them.

The five-argument `SagaRunnerConfig` constructor stays. It fills in a window of 256 and `false` for both
`keepEventsBeforeTheStart` and `historyWithoutEffects`. The 13-argument `SagaEnvelope`
constructor is removed, as
[The shorter `SagaEnvelope` and `SagaFailure` constructors are removed](#the-shorter-sagaenvelope-and-sagafailure-constructors-are-removed)
describes. `SagaExecutionSupport.EventMeta` gains an `eventType` component too, and it lives in an `internal` package.

### Why there is no recipe

`UpgradeToOccurrent_0_35` does not rewrite these patterns. A record pattern's arity is a compiler-enforced fact, so
the way `UpgradeToOccurrent_0_34` appends `var appendId` to a `WriteResult` pattern could be extended to these two
records, but the 0.34.0 change to the same two records got a guide entry and no recipe, and this follows that.

## A saga's quarantine budget runs per failing event

Up to 0.34.0 the quarantine budget belonged to the instance. The first failure wrote a `firstFailedAt`, and a later
failure of a different event kept it. Under a broker's PARK action a failure parked and forgotten days ago then made the
first failure of an unrelated event quarantine the instance. 0.35.0 gives each failing event its own clock. The reason
is in [ADR 157](../architecture/decisions/0157-a-sagas-quarantine-budget-runs-per-input.md), and the report is
[#1318](https://github.com/johanhaleby/occurrent/issues/1318).

### Who is affected

Every saga that quarantines, which
[0.35.0 does by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default), and a saga you
turn quarantine on for while some of its events are failing. An event that failed while quarantine was off keeps the instant it first failed.

### What changes

The saga measures how long an event has been failing from the instant on its pending entry, or from the failure record's
`firstFailedAt` when the record names that event, or from now. So `SagaFailure.firstFailedAt()` is when the event the
record names first failed.

| Sequence | 0.34.0 | 0.35.0 |
| --- | --- | --- |
| Versions 7, 8, 7, 8 fail in turn | measured from the first failure | each measured from its own first failure, so 7 still reaches the budget |
| Version 7 fails and is parked, version 8 fails once a week later | 8 quarantines the instance on its first failure | 8 starts its own clock |
| Version 7 is parked, replayed after `quarantineAfter`, and fails again | measured from the first failure | quarantines the instance on that first replay failure |
| Version 7 fails while quarantine is off, quarantine is turned on a day later, and 7 fails again | a fresh budget from that failure | quarantines the instance on that failure when a day is past `quarantineAfter` |

The last two rows are intended, since the event has been failing for longer than the budget. Fix the cause before
replaying a parked event on an instance with quarantine on, or before turning quarantine on for a saga with failing
events.

### Stored saga state for the clock

Each pending version records when it first failed, in a `pendingSince` list beside `pending` in `streamMarks`. A
document without it falls back to the failure record's `firstFailedAt` for the event the record names, and any other
event starts its clock on its next failure.

## A quarantined saga instance can be released, and quarantine is on by default

In 0.34.0 nothing brought a quarantined saga instance back, so `SagaStateStore.delete(sagaId)` was the only way out, and
that is why quarantine was off by default. 0.35.0 adds `SagaSubscription.release(sagaId)`, which replays what the
instance skipped, and turns quarantine on by default again. The design is in
[ADR 178](../architecture/decisions/0178-a-quarantined-saga-instance-records-what-it-skips-and-is-released-by-replaying-it.md),
and the issue is [#1259](https://github.com/johanhaleby/occurrent/issues/1259).

### Who is affected

- A saga that never configured quarantine, built from `SagaRunnerConfig.defaults()`, run with a `SagaRunner.run`
  overload that takes no `SagaRunnerConfig`, or a `@Saga` with `occurrent.saga.quarantine-after` left out. It now
  quarantines an instance whose event keeps failing.
- A Spring Boot application with at least one `@Saga` that set `occurrent.saga.quarantine-after` blank to keep
  quarantine off. It fails at startup unless it sets `occurrent.saga.quarantine-enabled=false`.
- A saga fed by a push feed, such as a `PushSubscriptionModel` or a Kafka or RabbitMQ source, with or without a
  `CatchupThenPushSubscriptionModel` in front of it. 0.34.0 never quarantined it, and now it quarantines like any other
  saga.
- A saga on a standalone MongoDB server, with no replica set or sharded cluster. It refuses to start unless you turn
  quarantine off, with `occurrent.saga.quarantine-enabled=false` or `SagaRunnerConfig.disableQuarantine()`.
- An application that erases or redacts events with the `deleteEventStream`, `deleteEvent`, `delete` or `updateEvent`
  methods of `EventStoreOperations`, such as for a GDPR request. A quarantined instance now keeps a copy of every event
  it skips, in `<collection>_skipped_inputs` and `<collection>_skipped_input_chunks`, and erasing the event from the
  event store doesn't delete that copy. Release or delete the quarantined instances that hold an event before you
  erase it, as [the quarantined saga instance runbook](../runbooks/quarantined-saga-instance.md) describes.
- A `SagaStateStore` of your own.
- An instance that 0.34.0 quarantined.
- A record pattern over `SagaFailure` or `SagaEnvelope`.
- A `SpringMongoSagaStateStore` on a collection whose name ends in `_skipped_inputs` or `_skipped_input_chunks`, which
  includes a `@Saga` whose id makes the default `saga-<id>` name end in either. The constructor throws an
  `IllegalArgumentException`, with quarantine on or off.
- A `SpringMongoSagaStateStore` whose `MongoOperations` reads from secondaries. The store now reads saga instances and
  skipped inputs from the primary.
- Every `SpringMongoSagaStateStore`, which creates a `<collection>_skipped_inputs` collection with two indexes on it,
  and a `<collection>_skipped_input_chunks` collection with one, when it is constructed, with quarantine on or off.
- An upgrade from 0.34.0, which stops every 0.34.0 node that runs sagas before any 0.35.0 node starts, and a rollback
  to 0.34.0, as [Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it) describes.

### What changes

`SagaRunnerConfig.defaults()` quarantines an instance once one event has kept failing for 5 minutes. The Spring Boot
starter does the same when `occurrent.saga.quarantine-after` is left out, and
`occurrent.saga.quarantine-enabled=false` turns it off. In 0.34.0 both left quarantine off. The 3- and 4-argument
`SagaRunnerConfig` constructors still never quarantine. With quarantine on, a 0.34.0 node that runs next to a 0.35.0
node can stall a saga's subscription or lose an event, so every 0.34.0 node that runs sagas stops before any 0.35.0
node starts, as [Upgrading from 0.34.0 and rolling back to it](#upgrading-from-0340-and-rolling-back-to-it) describes.
Turning quarantine off doesn't make it safe to run a 0.34.0 node next to a 0.35.0 node, since a 0.34.0 node also fails
on every `ACTIVE_MARKED` instance, as [the stored saga state for late versions](#stored-saga-state-1) describes.

A blank `occurrent.saga.quarantine-after` kept quarantine off in 0.34.0. In 0.35.0 the application fails at startup
on one, and the message says to set `occurrent.saga.quarantine-enabled=false` to keep quarantine off.

Quarantine applies on every subscription model. 0.34.0 turned it off with a `WARN` on a model that couldn't guarantee
it holds every event it delivers, which was every push feed. In 0.35.0 a push saga
quarantines an instance like any other saga, with or without a catch-up in front of the feed.

The write that quarantines an instance records the event the instance stopped on. While it is quarantined, the
instance records the events of the inputs it skips, in the order they arrive. A skip used to write nothing, and now
writes the instance and the record together, in one transaction on MongoDB. The records are kept outside the
instance's document, so a quarantine can record any number of inputs.

`SagaSubscription.release(sagaId)` applies the event the instance stopped on from its record, and then does the same
for each recorded input, in order. It reads nothing from the event store. The instance stays `QUARANTINED` while that runs, and becomes
`ACTIVE` once no recorded input is left. It returns a `SagaSubscription.ReleaseResult`, and
[the quarantined saga runbook](../runbooks/quarantined-saga-instance.md#5-you-release-the-instance) says what each one
means and what to do next. In Spring Boot the saga's `SagaSubscription` is the `sagaSubscription-<id>` bean.

The timer poller goes on with a release that failed on an input or was interrupted. One poll replays at most
`timerBatchLimit` records, 100 by default, shared evenly among the releasing instances it lists, at least one each, and
the next poll goes on where the last one stopped. A `release` call has no such bound. The poller goes on with an
instance only once its `updatedAt` is a whole `timerPollInterval` old. A release writes the instance for every input it
applies and the first time an input fails, and an input the instance skips doesn't change `updatedAt`, so the poller
skips a release that is still running on any node. The poller and a release, or two polls, can still replay the same
input and dispatch its commands twice, in five cases, which
[the quarantined saga runbook](../runbooks/quarantined-saga-instance.md#5-you-release-the-instance) lists:

- A release takes longer than `timerPollInterval` over one input.
- A poller's clock is `timerPollInterval` or more ahead of the clock of the node that wrote.
- A `release` call made while the poller replays the instance goes on beside the poller.
- A release spends longer than `timerPollInterval` on inputs the stream marks show as applied. Its writes for them
  leave `updatedAt` as it is, so the poller goes on beside it, though neither dispatches anything until the first input
  that isn't applied.
- Two polls read the instance at the same time and both go on with it. Without a competing-consumer strategy every
  node polls, and with one, two nodes can poll at once while the timer lease moves from one to the other.

A timer that came due while the instance was quarantined fires after every recorded input has been replayed, because a
saga's timers run on processing time. For a saga that uses a timer as a deadline, a replayed input from after the
deadline that cancels or re-arms the timer means the timeout never fires.

The records are the only copy of the skipped events that the saga keeps. Deleting a quarantined instance with
`SagaStateStore.delete(sagaId)` deletes its records with it, so release the instance first when the events it skipped
matter. The MongoDB store logs a `WARN` with the number of records it deletes. Inside a MongoDB transaction of yours,
it logs it before you commit, so a rollback can leave a `WARN` for a delete that was never kept. When the store throws
on a commit of its own whose result MongoDB can't tell, it logs none. A TTL index or a retention job that
removes quarantined instances from the collection deletes none of their records. The records stay with no instance,
where no release can replay them and nothing deletes them, so keep quarantined instances out of such a job. Erasing an event from the event store doesn't erase its copy in a
record, so release or delete the quarantined instances before you erase an event.

`release` throws an `IllegalStateException` for an instance that 0.34.0 quarantined, since it recorded none of the
inputs it skipped, and for an instance whose state no longer decodes, with a message that names the decoding failure.
An instance whose state stops decoding while it is releasing stays releasing, and each poll that fails to read it
counts against the budget of the record the release is on, the way an input that fails again does. Once the budget
runs out, it's quarantined again on that record. A held record whose event no longer decodes counts against its own
budget the same way. The runbook covers the instances quarantined again on such a record.

When the replay that saved a state that no longer decodes applied the last record, no record is left to count the
failure against. The release then ends the quarantine and returns `RELEASED`. It writes no state, so the stored state
stays as the replay saved it. The next input to the instance fails on the decoding the way it does for any `ACTIVE` instance.

### Stored saga state for a release

`SagaCodec` stores a release in three fields, `failureReleasedAt`, `failureQuarantineId` and `quarantineSkipCount`,
which `SpringMongoSagaStateStore` writes as top-level fields of the instance's document. The skipped inputs are documents in a collection
of their own, named after the saga collection with `_skipped_inputs` appended, one per skipped input and one for the
input the instance stopped on, each with `sagaId`, `quarantineId`, `seq`, `key` and `event`, and `extensions`,
`dataDocument`, `data` and `dataClass` when the event has them. A record too large for one document holds `chunks` and
`size` in place of the event, and the event is in a collection named after the saga collection with
`_skipped_input_chunks` appended. A document 0.34.0 wrote has none of these fields, and reads as an instance that is
not releasing, with no quarantine id. The constructor now throws an `IllegalArgumentException` for a saga collection
whose name ends in `_skipped_inputs` or `_skipped_input_chunks`, because a store on the name without that suffix would
keep its skipped inputs or their chunks in the same collection. Rename such a collection before you upgrade.

`event` holds the event's attributes as a CloudEvents JSON string, and `extensions` its extensions. A `URI`, an
`OffsetDateTime`, a `Byte`, a `Short`, a `Float`, a `BigInteger` and a `BigDecimal` extension is stored as a string
with a tag that names the class. A `String` with an unpaired surrogate is stored as its UTF-16 code units with the tag
`utf16`. A subclass of `BigInteger` or `BigDecimal` is stored with the `bigInteger` or `bigDecimal` tag, and a `Number` of any other
class than those and `Integer`, `Long`, `Double` and `Decimal128`, such as an `AtomicLong`, with the tag `number` and
the name of its class. Any other extension is stored as it is. Data delivered
as a map, which is how the MongoDB event store delivers a JSON object, is held in `dataDocument`, with its bytes in
`data` unless they are the document's own JSON. Other data is held in `data` as its bytes in BSON binary, and a release
hands it to the converter as a `BytesCloudEventData`.

A release hands back every extension as it was delivered, except a subclass of `BigInteger` or `BigDecimal` and one
stored with the tag `number`. A subclass comes back as a plain `BigInteger` or `BigDecimal` with its value, and a `BigDecimal` keeps its scale. One
stored with the tag `number` comes back with its value as a `Long` when the value is an integer that fits in one,
otherwise as a `BigDecimal` with its value and scale, and as a `Double` when the number's `toString` isn't a decimal,
such as for `NaN` or an infinity. The value is the decimal the number's `toString` writes, and a `Double` is the
number's `doubleValue`. Once the record is written, the store logs a `WARN` that names the instance, the input, the
extension, the delivered class and the class a release hands back. It logs nothing for an event it refuses, a write
that loses its compare-and-set, or an event whose key it has recorded already. Inside a MongoDB transaction of yours,
it logs once the record is written in that transaction, before you commit it. When you then roll back, the `WARN` is for a
record that was never kept, and the store logs one again only when a redelivery records the event. Outside such a
transaction, it logs once its own transaction commits. When MongoDB can't tell whether that commit took effect, and the
commit still fails after the retries the store's `RetryStrategy` allows, the store throws and logs no `WARN`. When that
commit took effect, a redelivery finds the key recorded and logs none either. The MongoDB event store never delivers such an extension,
so it comes from an in-memory event store or one of your own. `InMemorySagaStateStore` hands such an extension back by
the same rule and logs the same `WARN`, and it hands a `Decimal128` extension back as the same `Decimal128`.

Before it writes anything, `compareAndSaveSkipped` checks the record with a round trip. It encodes the record to BSON
the way MongoDB stores it, decodes it, and reads the event back the way a release does. It writes the copy of the
record it checked, decoded from the record's BSON, so a change your application makes to the delivered event after the
check doesn't reach the record. It reads each extension once and checks a copy of a `byte[]`, so an extension your
application changes during the check is recorded as it was first read. When the data read back isn't
the data that was delivered, or doesn't encode at all, the record holds the data's bytes in `data` instead and the
name of the data's class in `dataClass`, and once the record is written the store logs a `WARN` that names the
instance, the input and the difference. It logs that `WARN` at the same point as the `WARN` for a number, inside a
MongoDB transaction of yours and outside one, and logs neither when it throws on a commit of its own whose result MongoDB can't
tell. A `BigDecimal` in a map comes back as a `Decimal128`, a map at any depth with a key that isn't a `String`
doesn't encode, and the `JsonCloudEventData` the CloudEvents JSON format reads a JSON object into comes back as a
`BytesCloudEventData`, so all three are held this way. A release hands the converter a `JsonCloudEventData` read from
those bytes when `dataClass` names one, and a `BytesCloudEventData` for data of any other class, so a converter that
reads a map or an object from the data gets its bytes instead. The bytes are read the way a `JsonFormat` with its
default options reads them, so a JSON format you register with `withForceJsonDataToBase64()` doesn't turn the
`JsonCloudEventData` into a `BytesCloudEventData`. When a `double` can't hold one of the decimal numbers in the data,
such as `1234567890.123456789`, every decimal number in it is read as a `BigDecimal`, so each number comes back with
its value, though `1.10` may come back as `1.1`.

A record that doesn't fit in the 16 MiB MongoDB stores in one document is split into chunks of 8 MiB in
`<sagaCollection>_skipped_input_chunks`, each with `sagaId`, `quarantineId`, `key`, `chunk` and `bytes`. The record
then holds `chunks`, the number of chunks, and `size`, their total size in bytes, in place of the event, and a release
joins the chunks again.

`compareAndSaveSkipped` throws an `IllegalStateException`, so the instance and its records stay as they were, only when
an attribute or an extension doesn't come back as it was delivered, such as a `UUID` that a `CloudEventExtension` sets
as an extension, when the record doesn't encode even with the data held as its bytes, when JSON data reads back from its bytes as
another value, such as a binary value that comes back as its base64 text, or when the saga id, the quarantine id and the
key take about 8 MiB between them and leave no room for a chunk. The message names the instance, the input and, when
it's known, where in the event the difference is. A subscription that retries such an event stops on it.

An instance that 0.35.0 quarantined is stored with the status `QUARANTINED_RECORDING` instead of `QUARANTINED`. Both
read back as `SagaStatus.QUARANTINED`, and the store's own queries match both. A query you wrote by hand for
`status: "QUARANTINED"`, and an alert built on one, doesn't find such an instance, so match both strings:

```javascript
db.getCollection("saga-order-fulfilment")
  .find({ status: { $in: ["QUARANTINED", "QUARANTINED_RECORDING"] } }, { state: 0 })
```

A saga with quarantine on needs a store that implements the new interface `SagaStateStoreSkippedInputs` next to
`SagaStateStore`, since a quarantined instance records there the inputs it skips. So does a saga that
[keeps the events that come before its start event](#a-saga-can-keep-an-event-that-comes-before-its-start-event). The
in-memory store and `SpringMongoSagaStateStore` implement it. `SagaRunner.run` throws an `IllegalStateException` when
the store of such a saga doesn't implement it, whatever subscription model feeds the saga. The message names the
interface. On the annotation path, such a `@Saga` fails at startup. With both off, a store without the interface runs
the saga as it did on 0.34.0.

A store that implements it keeps the skipped inputs, each with its event, and returns the event from
`findSkippedInputs` and `findWithFirstSkippedInput`. A release converts the event again, so a store returns the event as it was delivered, with the
same attributes, the same data class, the same values of the same Java classes at any depth and the same extension
classes. A map or a list inside the data may come back as another implementation of `Map` or `List`. A store that
can't hold the data that way may hold its bytes instead, and then returns a `JsonCloudEventData` read from those bytes
with the same JSON value for data that was one, and a `BytesCloudEventData` with the same bytes for data of any other
class. A number in the JSON keeps its value but may come back as another node class, such as `1.10` as `1.1`. A store whose
writes have a size limit splits a record that goes over it. A store throws an `IllegalStateException` from
`compareAndSaveSkipped` before it writes anything for an event it can't hold even so.
`findSkippedInputKeys` lists the records by their seq and key alone, and `findSkippedInput` reads one record by its
key. The runner picks the next held event with the first and reads it with the second, so a held event that no longer
decodes counts towards the instance's quarantine budget and the held events ahead of it still apply. Both have
defaults that read through `findSkippedInputs`. A store whose records can fail to decode overrides them, so the first
reads no event, and a decorator passes both on.
`SpringMongoSagaStateStore` finds out what it can hold with a round trip, as
[Stored saga state for a release](#stored-saga-state-for-a-release) describes. Apart from `delete(sagaId)`, it changes the records only in three
compare-and-sets on the instance, `compareAndSaveSkipped`, `compareAndSaveReplayed` and
`compareAndSaveQuarantineEnded`. Each writes the instance and its records in one atomic write, and on a version
conflict returns `false` and writes neither. `compareAndSaveReplayed` also returns `false` and writes neither when
the record it replays is gone or has another `seq`, since another release applied that input already. It's given the
`seq` and `key` of that record alone, as a `RecordKey`, so the runner can delete a held event the instance applied
already without reading the event, which may no longer decode. When the
instance it saves is completed, it deletes every record under the quarantine id. `compareAndSaveQuarantineEnded`
returns `false` and writes neither while a record is under the quarantine id. It's given an instance without its state
and saves it under the rule of `compareAndSaveWithoutState`, so it doesn't change the stored state, and a release ends
the quarantine on an instance whose state no longer decodes too. The write that quarantines an instance is a `compareAndSaveSkipped` too,
and with an expected version of 0 it inserts an instance the store doesn't hold yet. In `delete(sagaId)` it deletes the records under
the quarantine id of the instance it removes, in the same atomic write as the instance. A call that returns normally
has to have made its write survive a failover, since the runner acknowledges the input right after it. It implements
`findWithFirstSkippedInput(sagaId)`, which a release reads with. It returns the instance and the first record under
its quarantine id, by `seq` and then by `key`, as one write left them, so a read of the instance followed by a read of
its records doesn't do, since each can miss a different write. A store that keeps both in one table can read them in
one transaction that sees both as they were at the same moment. An empty result has to hold every write acknowledged before the call started, as for
`find`. A store that can't read the two from one moment where it is called throws a `SagaReadRefusedException` instead,
before it reads anything, as `SpringMongoSagaStateStore` does inside a MongoDB transaction of the caller's and inside a
Spring transaction of another resource that synchronizes its resources. `release`
throws that exception as it is. For a plain `IllegalStateException` it reads the instance again first, to tell whether
its state decodes. It implements `findWithFirstSkippedInputKey(sagaId)`, which reads as `findWithFirstSkippedInput`
under the same rules but returns only the `seq` and `key` of the first record and may leave out the instance's state. A
release reads with it when the read with the event failed, such as on a record whose event no longer decodes, so it
can count the failure against that record, or end the quarantine when no record is left. It implements `findReleasingSagaIds(after, limit)`, which returns the ids of the instances that are `QUARANTINED` with `releasedAt`
set, in ascending order, after the id `after` (all of them when it is `null`), and at most `limit` of them. The timer
poller asks for them on every poll and goes on with their release, starting each poll after the last id the previous
one listed and from the first id again once a poll lists fewer than `limit`. It implements `requireAtomicTransitions()`,
which `SagaRunner.run` calls before the saga gets its first input. It throws an
`IllegalStateException` when the store can't make those writes atomic in the database it's connected to, and does
nothing otherwise. It implements `holdsEventsBeforeTheStart()`, which returns whether it holds a record under
`quarantineId: "held"` for any instance. `run` asks only a store whose `requireAtomicTransitions()` throws, for a saga
with quarantine and keeping both off, and refuses the saga when the answer is `true`. A store that always writes
atomically can return `false`, and a decorator passes both calls on to the store it wraps. It implements
`fits(candidate)`, which a release calls before every write it makes that writes the
whole instance, and for the write that applies a record before it dispatches the record's commands. A live input calls it too, for
the write that applies the input, on every compare-and-set attempt before that attempt dispatches the input's commands.
When it returns `false` there, that attempt dispatches nothing and the input fails like any other failing input, see
[a saga input whose instance the store cannot write fails before it dispatches](#a-saga-input-whose-instance-the-store-cannot-write-fails-before-it-dispatches). An
earlier attempt can have dispatched its commands already and then lost its compare-and-set. A live input that fails also calls
it before a failure record that inserts the instance. It returns `false`
when the store can't write `candidate`, such as an instance whose write would go over a size limit of the store's, and
`true` otherwise, without reading the database. A store with a limit that returns `true` anyway makes a live input or
a release dispatch the commands of an input whose write then fails, on every attempt. It implements
`fitsWithoutState(saga, expectedVersion)`, which a release calls before every write that leaves the stored state where
it is, the one that ends the quarantine included. A live input that fails calls it before its failure record, the
write that lists it as pending and the write that quarantines the instance, unless that write inserts the instance. It returns what `fits` returns for the instance as stored with the
fields `compareAndSaveWithoutState` sets taken from `saga`, and `true` when no instance is stored under the id or it is
stored at another version than `expectedVersion`. It may read the database for that, and it doesn't decode the stored
state, since a release calls it after a read of the instance failed to decode, and a throw there would leave the
instance releasing with nothing counted. A store with no size limit returns `true` from both, as the in-memory store
does. Only `findSkippedInputKeys` and `findSkippedInput` have a default.

A store that keeps the `StoredSaga` it's given as it is keeps the quarantine id and the skip count with it. A store
that maps each field to a column of its own has to persist both, or reading an instance it quarantined throws an
`IllegalStateException` that names the missing field.

### What to do

If you don't want quarantine, turn it off with `SagaRunnerConfig.defaults().disableQuarantine()` or
`occurrent.saga.quarantine-enabled=false`. A blank `occurrent.saga.quarantine-after` no longer keeps it off, and an
application with at least one `@Saga` fails at startup on one while quarantine is enabled.

When your sagas run on a standalone MongoDB server, run MongoDB as a replica set, which can have a single member. Or
turn quarantine off, as above. A saga with quarantine on refuses to start on a standalone server, as
[Saga writes on MongoDB wait for a majority to journal them](#saga-writes-on-mongodb-wait-for-a-majority-to-journal-them)
describes.

When you have a `SagaStateStore` of your own, implement `SagaStateStoreSkippedInputs` on it, as [Stored saga state for a release](#stored-saga-state-for-a-release) describes,
and on every decorator around it. Otherwise the application refuses to start while quarantine is on.

An instance that 0.34.0 quarantined can't be released. Delete it as
[the quarantined saga runbook](../runbooks/quarantined-saga-instance.md#6-you-delete-the-instance-once-you-have-decided-not-to-recover-it)
describes, once you have decided not to recover it.

Add the new bindings to a record pattern over `SagaFailure` or `SagaEnvelope`. No recipe does it.

Rename a `SpringMongoSagaStateStore` collection whose name ends in `_skipped_inputs` or `_skipped_input_chunks`, or
the `@Saga` id behind it. Let the MongoDB user the store connects with create the `<collection>_skipped_inputs` and
`<collection>_skipped_input_chunks` collections and their indexes. When you
sent saga reads to secondaries to spare the primary, expect that load on the primary now.

### Upgrading from 0.34.0 and rolling back to it

Upgrade the nodes that run sagas with a stop-then-start deploy. Stop every 0.34.0 node that runs sagas before any
0.35.0 node starts. That takes the service that hosts the sagas down between the two. For a `@Saga` with
`source = PUSH`, a rollback also needs the steps in
[Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes).

A 0.35.0 node can quarantine an instance and store it as `QUARANTINED_RECORDING`. A 0.34.0 node throws on every event
addressed to such an instance, because it decodes the status with `SagaStatus.valueOf`. Its timer poller never selects
such an instance, since it asks for `ACTIVE` ones only, and `findByStatus` on 0.34.0 never returns one, while
`SagaInstances.find(sagaId)` throws for it. The same holds for an `ACTIVE_MARKED` instance, which
`findByStatus(ACTIVE, ..)` on 0.34.0 never returns. Both statuses are there so that a deploy that breaks the rule
fails loudly on the 0.34.0 node, instead of that node skipping the input without a record or dropping the instance's
stream marks, but neither keeps the input. When the instance gets its events from a Kafka or RabbitMQ source with
`PARK`, the source parks the event the 0.34.0 node fails on and acknowledges it. A `PushSubscriptionModel` throws the
failure back to the code that pushed the event, and the instance never gets it unless that code pushes it again. The
0.34.0 node records nothing, so a release doesn't replay such an event. Publish each parked message again, or push
each event that failed again, once every saga node runs 0.35.0, as
[the stored saga state for late versions](#stored-saga-state-1) describes.

The rest of this section says what happens when a 0.34.0 node runs next to a 0.35.0 node anyway, and after a rollback.
A MongoDB subscription model writes its position or checkpoint only after the action returns,
so the event the 0.34.0 node fails on, and everything after it, is still ahead of the stored position and is delivered
again. What a push feed does with that event is in the paragraph on `PARK` above.

On a live MongoDB subscription the 0.34.0 node retries the event in place with the subscription model's retry
strategy, which by default backs off from 100 ms to 2 s and never gives up. In a catch-up replay that a subscribe
started, the replay fails and the subscription doesn't go live on that node until the node restarts, which its
upgrade does. A replay that a resume started runs again from its last stored checkpoint with the same backoff.

The 0.34.0 node keeps the saga's competing-consumer lease while it retries, because the lease is refreshed on a
schedule of its own whatever the subscription is doing, so the saga's subscription stalls. The node gives the lease up
when it is stopped for its upgrade, but the next node to take it may still run 0.34.0 and stall on the same event, so
the stall ends once a 0.35.0 node holds the lease. It also ends when a 0.35.0 node deletes the instance, because the
0.34.0 node reads the instance again on every retry and a deleted one is not there to decode. A release doesn't end
it, because a released instance keeps the stream marks of every event with a stream version it has handled, so it is stored
as `ACTIVE_MARKED`, which 0.34.0 can't decode either, as [the stored saga state for late versions](#stored-saga-state-1) describes. A catch-up
replay that a subscribe started is not retried, so a node whose replay failed doesn't go live until it restarts,
whatever happens to the instance.

Without a competing-consumer strategy every node runs the saga's subscription. The 0.35.0 nodes handle the event, and
only the 0.34.0 node's own subscription stalls, until the node is upgraded or the instance is deleted.

The subscription delivers one event at a time, so the stall holds up every later event of that saga subscription, for
every instance of the saga, not only the events of the quarantined instance.

After a rollback to 0.34.0 there is no 0.35.0 node left to take the lease, so the stall lasts until the instance is
stored with a status 0.34.0 reads, as step 6 does, or deleted, with competing consumers or without. It ends then
because the 0.34.0 node reads the instance again on every retry, and no 0.35.0 node is left to store it as
`QUARANTINED_RECORDING` or `ACTIVE_MARKED` again. A node whose catch-up stopped on the event also has to restart before
its subscription goes live. To downgrade without that stall, do steps 1 to 5 while the nodes run 0.35.0:

1. Turn quarantine off on every node, with `SagaRunnerConfig.disableQuarantine()` or
   `occurrent.saga.quarantine-enabled=false`, and have that running on every node before step 2. A node that still has
   quarantine on can quarantine another instance after you have listed them.
2. List the quarantined instances and call `release` on each whose failure record has a quarantine id. On MongoDB,
   `db.getCollection("saga-order-fulfilment").find({ status: "QUARANTINED_RECORDING" }, { _id: 1 })`, with your saga's
   collection, lists exactly those, and its cursor reaches every one. On another store,
   `findByStatus(QUARANTINED, ..)` returns at most `limit` instances and has no cursor, so you know a call listed them
   all only when it returns fewer than its `limit`. Raise the limit until it does.
3. When a release returns `STILL_RELEASING`, an input failed again. With quarantine off there is no budget to run out,
   so the instance stays releasing and the timer poller retries the input until it succeeds. Fix what makes the input
   fail and call `release` again. When the release's `ERROR` says instead that the store can't write the instance,
   nothing moves that release on, and the instance counts as one that keeps failing in step 5. Don't delete the instance while a 0.35.0 node runs. `SagaStateStore.delete(sagaId)`
   takes no expected version, so a delete that reaches the store after the poller has finished the release deletes
   the released instance.
4. When a release throws, the instance stays quarantined. Fix the cause the exception names, such as a state that no
   longer decodes, and release the instance again.
5. Repeat steps 2 to 4 until every instance step 2 lists has a release that returned `RELEASED`, or that keeps
   failing for a cause you can't fix. With quarantine off, a release returns `QUARANTINED_AGAIN` only when the store
   couldn't write the instance with the next input applied, or with that input's failure recorded, and its `ERROR` says
   what to do. When it says
   to release the instance again, call `release` again on that instance, since after step 6 nothing replays the inputs
   it still holds recorded. When it says a further release stops on that input too, the instance can't be released and
   stays quarantined through the downgrade, like an instance that keeps failing. Every instance that keeps failing
   still holds records of inputs that were acknowledged and never applied, and after step 6 no release replays them.
6. Stop every 0.35.0 node. Before you change any instance, dump every record still in
   `<sagaCollection>_skipped_inputs`, and every chunk in `<sagaCollection>_skipped_input_chunks`, with `mongodump`.
   Those records are the only copy of the inputs the instances that keep failing never applied, so handle them by hand
   from that dump. On MongoDB, run this for each saga's collection, with your own connection string, which names the
   database the saga collection is in:

   ```
   mongodump --uri "<connection string>" --collection "saga-order-fulfilment_skipped_inputs" --out skipped-inputs-dump
   mongodump --uri "<connection string>" --collection "saga-order-fulfilment_skipped_input_chunks" --out skipped-inputs-dump
   ```

   `mongodump` writes the records as BSON to `skipped-inputs-dump/<database>/saga-order-fulfilment_skipped_inputs.bson`,
   and the chunks to `saga-order-fulfilment_skipped_input_chunks.bson` next to it, where `<database>` is the database
   in your connection string. BSON keeps the type of every value, so the dump is the copy to keep and to rebuild events
   from. It holds personal data when the events hold any, so keep it where such data
   may be kept.

   Don't rebuild events from a JSON export, such as the one `mongoexport` writes, also with `--jsonFormat=canonical`.
   Extended JSON writes a `Long` as `{"$numberLong": "42"}`, and it writes a map in the data that holds the key
   `$numberLong` the same way, so a parser of Extended JSON, such as `Document.parse` in the Java driver, reads that map
   back as a `Long`. A map with the key `$date` or `$binary` reads back as a date or as binary data in the same way.

   To read the records, restore the dump into a database of its own, here `skipped-inputs`, with a connection string
   that names no database:

   ```
   mongorestore --uri "<connection string without a database>" --nsInclude "<database>.saga-order-fulfilment_skipped_inputs" \
     --nsFrom "<database>.saga-order-fulfilment_skipped_inputs" --nsTo "skipped-inputs.saga-order-fulfilment_skipped_inputs" \
     skipped-inputs-dump
   mongorestore --uri "<connection string without a database>" --nsInclude "<database>.saga-order-fulfilment_skipped_input_chunks" \
     --nsFrom "<database>.saga-order-fulfilment_skipped_input_chunks" --nsTo "skipped-inputs.saga-order-fulfilment_skipped_input_chunks" \
     skipped-inputs-dump
   ```

   `--nsInclude` names the one collection to restore. Without it `mongorestore` restores every collection in
   `skipped-inputs-dump`, and `--nsFrom` and `--nsTo` only rename the one they match. A dump of another saga's
   collection in the same directory, or of a collection you have deleted since, would then be written back into the
   database it came from.

   Read the restored collection with a MongoDB driver that has the UUID representation of the application's client,
   such as the one `spring.mongodb.representation.uuid` sets. With another one, the Java driver reads a UUID in the data
   as an `org.bson.types.Binary`. Each record holds `sagaId` and `quarantineId`, and `seq` and then `key` give the order
   the instance would have applied them in. A record holds its event in up to five fields:

   | Field | What it holds |
   | --- | --- |
   | `event` | The attributes, such as `id`, `source`, `type` and `time`, as a CloudEvents JSON string, with no data and no extensions. |
   | `extensions` | The extensions, when the event has any. |
   | `dataDocument` | The data, when it was delivered as a map. |
   | `data` | The data as bytes. A record with `dataDocument` has `data` only when the delivered bytes differ from the JSON of `dataDocument`. |
   | `dataClass` | The class of the data, when the record holds as bytes data it couldn't hold as it was delivered. |

   A record too large for one document holds `chunks` and `size` in place of those fields. Its chunks are the
   documents in the restored `saga-order-fulfilment_skipped_input_chunks` with the record's `sagaId`, `quarantineId` and
   `key`. Take those whose `chunk` is below `chunks`, in order of `chunk`, and join their `bytes`, read as bytes the
   way binary data in an extension is. The joined bytes, `size` of them, are a BSON document that holds the record's
   `seq` and the five fields above. Decode it, such as with `new RawBsonDocument(bytes).decode(codec)` in the Java
   driver, and rebuild the event from that document. A record whose chunks are missing, or whose joined bytes aren't
   `size` long, can't be rebuilt from this dump.

   Rebuild each event from its record the way a release in `SpringMongoSagaStateStore` reads it:

   - Read the attributes from `event` with the CloudEvents JSON format.
   - Add each entry of `extensions` as an extension. A string, a 32-bit or 64-bit integer, a double, a decimal128 or a
     boolean is the value of the extension as it is, and the Java driver reads a decimal128 as an
     `org.bson.types.Decimal128`. Binary data is its bytes. The Java driver reads it as an
     `org.bson.types.Binary`, and its bytes are `getData()`. A value the driver gives as a `byte[]` is those bytes. A
     document holds a value in `value` and its class in `type`. For `uri`, `timestamp`, `byte`, `short`, `float`,
     `bigInteger` and `bigDecimal` the value is a string, and the extension is a `URI`, an `OffsetDateTime`, a `Byte`, a
     `Short`, a `Float`, a `BigInteger` or a `BigDecimal` of it.
   - For `utf16` the value is binary, and the extension is the `String` whose UTF-16 code units, big-endian, are its
     bytes. Read them without a charset decoder, such as with `ByteBuffer.wrap(bytes).asCharBuffer().toString()`, since
     a decoder replaces an unpaired surrogate.
   - For `number` the extension is the one a release hands back. A 64-bit integer is a `Long`, a double a `Double`,
     and a string a `BigDecimal` of it.
   - When the record has `dataClass`, the data is `data`, read as bytes the way binary data in an extension is. When
     `dataClass` is `io.cloudevents.jackson.JsonCloudEventData`, it is a `JsonCloudEventData` of those bytes read as
     JSON, the way the CloudEvents JSON format reads the data of an event whose `datacontenttype` is JSON. When a
     `double` can't hold one of its decimal numbers, read it with Jackson's `USE_BIG_DECIMAL_FOR_FLOATS` instead, so
     the number keeps its value. Data of any other class is a `BytesCloudEventData` of those bytes.
   - When the record has `dataDocument`, the data is a `PojoCloudEventData` of that document. Its bytes are `data` when
     the record has it, read as bytes the way binary data in an extension is, and otherwise the document as the Java
     driver's `Document.toJson()` writes it, in UTF-8.
   - When the record has `data` and neither `dataDocument` nor `dataClass`, the data is those bytes, read as bytes the
     same way.
   - A record with neither field holds an event without data.

   Then, from a process that runs no `SagaRunner`, store every instance that is still
   `QUARANTINED_RECORDING` as `QUARANTINED`, without its quarantine id, skip count and release time, and every
   `ACTIVE_MARKED` instance as `ACTIVE`. A released instance is `ACTIVE_MARKED` when it holds stream marks. On MongoDB,
   run this on each saga's collection:

   ```
   db.getCollection("saga-order-fulfilment").updateMany(
     { status: "QUARANTINED_RECORDING" },
     { $set: { status: "QUARANTINED" }, $unset: { failureQuarantineId: "", quarantineSkipCount: "", failureReleasedAt: "" } })
   db.getCollection("saga-order-fulfilment").updateMany({ status: "ACTIVE_MARKED" }, { $set: { status: "ACTIVE" } })
   ```

   Before the second update, list the instances that hold a version 0.34.0 may never apply, with the query in
   [the stored saga state for late versions](#stored-saga-state-1), which also says what else 0.34.0 loses. A store of your own needs the
   same change in the form it stores. With no `SagaRunner` running, nothing releases an instance or delivers it an
   input while the updates run.
7. Start the 0.34.0 nodes.

No step deletes an instance. 0.34.0 reads an instance that step 6 updated as one it quarantined itself, with its state
and the input it stopped on. It skips every input addressed to the instance and fires none of its timers, and the
instance stays quarantined until you delete it, as in 0.34.0. After a later upgrade to 0.35.0, `release` refuses it,
because 0.34.0 skipped inputs without recording them. The records of the inputs it skipped on 0.35.0 stay in
`<sagaCollection>_skipped_inputs`, with their chunks in `<sagaCollection>_skipped_input_chunks`. Each one holds a full
copy of the event it stands for, personal data included when the event holds any, and 0.34.0 never reads or deletes
them. Step 6 removed the quarantine ids they are filed under, so no release can replay them either, also after a later
upgrade to 0.35.0. Delete them once step 6 has run, and only when the collections restored from the dump in step 6
hold as many records as `<sagaCollection>_skipped_inputs` and as many chunks as
`<sagaCollection>_skipped_input_chunks`, since the delete removes the last copy of every input that was never applied.
A JSON export is not such a copy. Rebuild the events you still need from the restored records first, as step 6
describes:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").deleteMany({})
db.getCollection("saga-order-fulfilment_skipped_input_chunks").deleteMany({})
```

## A saga input whose instance the store cannot write fails before it dispatches

Up to 0.34.0 a saga dispatched an input's commands and then saved the instance. When the save failed, such as for an
instance of more than 16 MiB on `SpringMongoSagaStateStore`, the commands had gone out for an input the instance never
stored, and every redelivery dispatched them again. The report is
[#1583](https://github.com/johanhaleby/occurrent/issues/1583).

### Who is affected

- Code that catches the exception a saga state store throws when it can't write an instance, such as the driver's
  `BsonMaximumSizeExceededException` from `SpringMongoSagaStateStore`, in a `RetryStrategy`, an error handler or a
  source that decides whether to offer the event again.
- A `SagaStateStore` of your own that implements `SagaStateStoreSkippedInputs`, since the runner now asks its `fits`
  for every live input, not only in a release.
- A `SagaCodec` of your own that can throw on encode.

### What changes

- On every compare-and-set attempt of a live input, the runner asks the store's `fits` whether it can write the
  instance with the input applied, before that attempt dispatches. When the answer is `false`, the attempt dispatches
  nothing and the input fails with an `IllegalStateException` that names the instance and has no cause, with
  quarantine on or off. The store is never asked to make the write, so it doesn't throw its own exception.
- The message says how many commands the earlier attempts of this delivery of the event, or this poll of the timer,
  dispatched before they lost their compare-and-set to another writer. An earlier delivery or poll can have dispatched
  them too.
- An event that fails this way fails like any other failing event, so with quarantine on the instance is quarantined
  once the event's budget runs out. A timeout never quarantines the instance. Its timer stays due and later polls try
  it again.
- When the store can't take the failure record either, the runner writes it without its message, and when it can't
  take that, it writes nothing and logs an `ERROR` that names the event, at most once per quarantine budget for that
  event, see
  [the quarantined saga runbook](../runbooks/quarantined-saga-instance.md).
- The runner encodes the instance before it dispatches, on every store, so a codec that throws on encode fails the
  input before any command goes out.
- The runner refuses to start on a store that doesn't implement `SagaStateStoreSkippedInputs`, with quarantine on or
  off, so every store it runs on is asked.

### What to do

- Where code catches the store's exception for an instance it can't write, catch the `IllegalStateException` too.
  When `fits` answers `false`, that's the exception the input fails with.
- In a store of your own with a size limit, answer `false` from `fits` for an instance whose write would go over it,
  as [the stored saga state for a release](#stored-saga-state-for-a-release) describes. A store that answers `true`
  anyway keeps the 0.34.0 behaviour for that input.
- For an instance that keeps failing this way, follow the section on writes that don't fit in
  [the quarantined saga runbook](../runbooks/quarantined-saga-instance.md).

## A saga timer that keeps failing waits behind the timers already due

Up to 0.34.0 the timer poll took at most `timerBatchLimit` due instances in any order, and a timer whose reaction threw
stayed due at the same `firesAt`. Once `timerBatchLimit` instances kept failing their timers, no other instance's timer
fired. The reason for the change is in
[ADR 173](../architecture/decisions/0173-a-failing-saga-timer-is-tried-again-after-the-timers-already-due.md), and the
report is [#1003](https://github.com/johanhaleby/occurrent/issues/1003).

### Who is affected

- Code that uses a record pattern over `SagaEnvelope.TimerEntry`, or compares entries with `equals`.
- A `SagaStateStore` of your own.
- Anything that reads the MongoDB field `nextTimerFiresAt` directly, for example a monitoring query.

### What changes

- `TimerEntry` gains `nextAttemptAtEpochMilli`, which is null until the timer fails. When a timer's reaction throws, the
  poller writes the instant just after its poll there. A timer is due at the later of `firesAt` and that instant.
- `findWithDueTimers` returns the earliest due instance first. Instances due at the same instant come back in no
  particular order.
- On MongoDB, a failed timer's subdocument holds `nextAttemptAtEpochMilli`, and `nextTimerFiresAt` is the earliest due
  time across the instance's timers. For a timer that keeps failing that is its last failed attempt, not its `firesAt`.
- `SagaInstance.nextTimerAt()` still returns the earliest `firesAt`, so an instance stuck on a failing timer still
  shows a time in the past.
- The write that records a failed timer keeps the instance's version. It reaches `compareAndSaveWithoutState` with a
  `StoredSaga` whose version equals `expectedVersion`. Every other save still raises the version by one.

### What to do

- Add the third component to a record pattern over `TimerEntry`. The two-argument constructor still compiles and
  sets it to null.
- In a store of your own, return `findWithDueTimers` ordered by `SagaIndex.nextTimerDueAtEpochMilli()`. A store that
  ignores the order keeps working, with the 0.34.0 order.
- In a store of your own, store the version of the `StoredSaga` as it comes, even when it equals `expectedVersion`. A
  store that refuses that save refuses every record of a failed timer, so the poller logs a `WARN` for each failed fire
  and the instance keeps the 0.34.0 order. A store that sets the version itself, for example with a JPA `@Version`
  column, raises it on the record too, and an event that takes longer than the poll interval between its read and its
  save can then lose its compare and set on every attempt and fail with `SagaConcurrencyException`.
- Point a monitoring query at `SagaInstance.nextTimerAt()` rather than at `nextTimerFiresAt`, if it looks for instances
  whose timers have been due for a long time.

### Stored saga state

Nothing to migrate. A 0.34.0 document has no `nextAttemptAtEpochMilli`, which reads as a timer that has not failed,
and its `nextTimerFiresAt` is already the earliest due time. 0.34.0 reads only `name` and
`firesAtEpochMilli` from a timer subdocument, so it ignores the new field, and a 0.34.0 write drops it, which gives
that instance the 0.34.0 order again. A 0.34.0 node never saves an instance stored as `ACTIVE_MARKED`, see
[the stored saga state for late versions](#stored-saga-state-1).

## A `SagaStateStore` stores an encoded saga

Up to 0.34.0 a `SagaStateStore` took a `SagaEnvelope` and decided how to write each of its fields. Every field a
release added, such as the stream marks and the quarantine id of 0.35.0, was then one more field a store of your own
had to save and read back. In 0.35.0 `SagaCodec` turns the instance into a `StoredSaga`, and the store persists that
as it is. The design is in
[ADR 180](../architecture/decisions/0180-occurrent-owns-the-stored-form-of-a-saga-instance.md).

### Who is affected

- A `SagaStateStore` of your own. Its methods take and return `StoredSaga` instead of `SagaEnvelope`, and it has to
  implement the new `stateCodec()`, so it stops compiling.
- Code that calls `find`, `findWithoutState`, `findWithDueTimers` or `SagaStateStoreQueries.findByStatus` on a store
  directly, for example a test that reads an instance back from `SagaStateStore.inMemory()`. These return `StoredSaga`.
- Code that calls `compareAndSave` or `compareAndSaveWithoutState` on a store directly, for example a test that seeds
  an instance. These take a `StoredSaga`, and `compareAndSaveWithoutState` throws an `IllegalArgumentException` at
  version 0, where 0.34.0 inserted the instance. Insert it with `compareAndSave`.
- A flow saga on `SagaStateStore.inMemory()`.
- A test on `SagaStateStore.inMemory()` that compares an instance's timestamps with a clock finer than a millisecond.
  The store now keeps `createdAt`, `updatedAt`, `completedAt` and the failure's timestamps to the millisecond, and
  `findByStatus` doesn't return an instance updated in the same millisecond as `updatedBefore`.
- A flow saga on a `SpringMongoSagaStateStore` you build yourself with a `CloudEventConverter` other than the runner's.
  0.34.0 wrote the received events with the store's converter, and 0.35.0 reads them with the runner's, so an instance
  0.34.0 wrote is read through a converter that never wrote it. The Spring Boot starter gives both the same converter
  bean.
- A saga whose initial state is a `FlowState` of your own, which `SagaRunner.run` now refuses.

An application that only hands `SpringMongoSagaStateStore` or `SagaStateStore.inMemory()` to the runner compiles
unchanged.

### What changes

`SagaCodec` is in the `org.occurrent.dsl.saga.codec` package of `occurrent-saga-dsl-common`. Occurrent encodes every
instance with it before a save and decodes it after a read, on every store. A `StoredSaga` has four components:

| Component | What it holds |
| --- | --- |
| `sagaId` | The saga instance id |
| `version` | The compare-and-set version |
| `encoded` | An `EncodedSaga`, the fields of the instance by name, in the order a store should write them |
| `index` | A `SagaIndex`, the values a store queries on, `storedStatus`, `nextTimerDueAtEpochMilli`, `updatedAtEpochMilli`, `releasing` and `quarantineId` |

A store decides only how the state of a core saga is represented, and returns that as a `SagaStateCodec` from
`stateCodec()`. `SagaCodec` writes the state of a flow saga itself, with its received events as `CloudEvent` values
that the runner's `CloudEventConverter` makes.

The methods change like this:

| 0.34.0 | 0.35.0 |
| --- | --- |
| No such method | `SagaStateCodec<S> stateCodec()` |
| `Optional<SagaEnvelope<S>> find(String sagaId)` | `Optional<StoredSaga> find(String sagaId)` |
| `default Optional<SagaEnvelope<S>> findWithoutState(String sagaId)` | `Optional<StoredSaga> findWithoutState(String sagaId)`, with no default |
| `boolean compareAndSave(String sagaId, SagaEnvelope<S> envelope, long expectedVersion)` | `boolean compareAndSave(StoredSaga saga, long expectedVersion)` |
| `default boolean compareAndSaveWithoutState(String sagaId, SagaEnvelope<S> envelope, long expectedVersion)` | `boolean compareAndSaveWithoutState(StoredSaga saga, long expectedVersion)`, with no default |
| `List<SagaEnvelope<S>> findWithDueTimers(Instant now, int limit)` | `List<StoredSaga> findWithDueTimers(Instant now, int limit)` |
| `List<SagaEnvelope<S>> findByStatus(SagaStatus status, Instant updatedBefore, int limit)` on `SagaStateStoreQueries` | `List<StoredSaga> findByStatus(SagaStatus status, Instant updatedBefore, int limit)` |

`delete(String sagaId)` is unchanged.

`SagaStateStore.inMemory()` keeps the state object as it is and every other field in the form `SagaCodec` gives it. A
flow saga on it converts every received event to a `CloudEvent` on each save and back on each read, so a step that
keeps many events costs more per save than in 0.34.0.

`SagaRunner.run` throws an `IllegalArgumentException` for a saga whose initial state is a `FlowState` other than the
one the flow executor creates, before it subscribes, on `SagaStateStore.inMemory()` too. 0.34.0 ran such a saga on the
in-memory store.

The `CloudEventConverter` you pass to the `SpringMongoSagaStateStore` constructor only marks the store as a flow
saga's store. The runner's converter writes and reads the received events. A `null` converter with `FlowState.class`
as the state type still throws an `IllegalArgumentException`.

`SagaCodec` logs the warning for a flow saga instance that retains 1,000 received events, so you get it on every store.
A logger setting for that warning goes on `org.occurrent.dsl.saga.codec.SagaCodec`, not on `SpringMongoSagaStateStore`.

### What to do

Port a store of your own in these steps. `InMemorySagaStateStore` and `SpringMongoSagaStateStore` implement each of
them.

1. Implement `stateCodec()`. Return `SagaStateCodec.identity()` when the store keeps the state object as it is, or a
   codec that turns the state into a value your database can write and back, the way `SpringMongoSagaStateStore` does
   with the application's `MongoConverter`. The codec must not return `null` for a state, because a save whose codec
   does throws a `NullPointerException` before anything is stored.
2. In `compareAndSave`, keep the compare-and-set rule, where an `expectedVersion` of 0 inserts. Store `saga.sagaId()`,
   `saga.version()` and every field of `saga.encoded().fields()`. Store the version as it comes, also when it equals
   `expectedVersion`.
3. Store each value so it reads back as the same type. A value is a `String`, `Integer`, `Long`, `Boolean`, `Instant`
   or `CloudEvent`, or a `List` or `Map` of those, and the `state` field holds whatever your `SagaStateCodec` returned.
4. In `compareAndSaveWithoutState`, under the same compare-and-set rule, set each field of
   `SagaCodec.fieldsExceptState()` that `saga` has a value for, remove the ones it has none for, and touch no other
   field. The stored state and `currentStep` stay as they are. Throw an `IllegalArgumentException` for an
   `expectedVersion` of 0, since the runner inserts with `compareAndSave`.
5. Build what you read as `new StoredSaga(sagaId, version, encoded, SagaCodec.indexOf(encoded))`. `find` reads every
   field. `findWithoutState` needs only `SagaCodec.fieldsWithoutState()`, and `findWithDueTimers` and `findByStatus`
   need only `SagaCodec.instanceFields()`, so those three can leave the state unread.
6. Query on the index. `findWithDueTimers` returns the instances whose `storedStatus` is in
   `SagaCodec.storedStatuses(SagaStatus.ACTIVE)` and whose `nextTimerDueAtEpochMilli` is at or before `now`, earliest
   first. `findByStatus` matches `SagaCodec.storedStatuses(status)`, with the same `updatedBefore` filter and order as
   before. `findReleasingSagaIds` returns the instances whose `releasing` is `true`, and `delete` removes the skipped
   inputs under the deleted instance's `quarantineId`.

Each index value comes from one or two of the encoded fields, so a store can index and query those fields instead.
`SagaCodec.indexOf` shows which ones, and `SagaCodec` has a constant for each field name, such as `SagaCodec.STATUS`
and `SagaCodec.NEXT_TIMER_FIRES_AT`.

Code that read an instance from a store directly can read its lifecycle through `SagaInstances` instead. When it needs
the `SagaEnvelope`, decode the `StoredSaga` with a codec built from the store:

```java
SagaCodec<OrderFulfilment> codec = SagaCodec.of(stateStore.stateCodec(), null);
Optional<SagaEnvelope<OrderFulfilment>> envelope = stateStore.find("order-4711").map(codec::decode);
```

Code that wrote an envelope to a store directly encodes it with the same codec first:

```java
stateStore.compareAndSave(codec.encode(envelope), 0);
```

`encode` throws an `IllegalStateException` for an envelope quarantined with a quarantine id and no `quarantineSkipCount`, with the
message a read of such an instance gives, since no read could take that instance back.

For a flow saga, pass the application's `CloudEventConverter` instead of `null`. A codec built with `null` throws
`IllegalArgumentException` when it encodes a `FlowState`.

### Stored saga state

`SpringMongoSagaStateStore` writes the fields 0.34.0 wrote with the same names, value types and order, so there's
nothing to migrate. The fields and statuses 0.35.0 adds are in
[the stored saga state for late versions](#stored-saga-state-1) and
[the stored saga state for a release](#stored-saga-state-for-a-release). A store of your own that holds data in a layout of its own has to read that data
into the fields `SagaCodec` expects, or migrate it.

### Why there is no recipe

`UpgradeToOccurrent_0_35` doesn't port a store, since how a store keeps the fields and queries the index depends on its
database.

## Saga writes on MongoDB wait for a majority to journal them

`SpringMongoSagaStateStore` writes every saga instance at write concern `majority` with `j: true`, whatever write
concern your `MongoTemplate` has, and reads it at read concern `majority`. 0.34.0 wrote and read the instance at the
template's concerns. A saga acknowledges its input as soon as the write returns, so a write that a failover rolls back
loses the input.

A quarantined instance and the inputs it skips now change together, in one MongoDB transaction, so quarantine on
MongoDB needs a replica set or a sharded cluster. So does a saga that
[keeps the events that come before its start event](#a-saga-can-keep-an-event-that-comes-before-its-start-event), since
it keeps them with the same transactional writes. A saga runs on a standalone server that journals its writes only with
both off. Quarantine is on by default, and keeping is off.

### Who is affected

- An application whose `MongoTemplate`, client, database or server default sets a write concern below `majority`, such
  as `w: 1`. Saga writes no longer use it.
- A replica set of a primary, a secondary and an arbiter. With the secondary down, a majority can't journal a write, so
  every saga write fails, where `w: 1` succeeded.
- An application that runs sagas against a standalone MongoDB server and doesn't turn quarantine off, which 0.35.0
  turns on by default. The saga refuses to start, before it gets its first input, since the server refuses the
  transactions that quarantine writes.
- A MongoDB server that runs without journaling. Every saga write asks for `j: true`, and MongoDB answers such a write
  with an error on a server without journaling, so every saga write fails there, with quarantine off too.
- Code that builds a `SpringMongoSagaStateStore` with a `MongoOperations` that isn't a `MongoTemplate`, such as a
  wrapper or a mock.
- An application of the Spring Boot starter with a `MongoOperations` bean of its own that isn't a `MongoTemplate`,
  such as a decorator marked `@Primary`. The starter now builds the store of a `@Saga` on the `MongoTemplate` bean, as
  it builds the event store, so saga reads and writes no longer go through the decorator. Spring Boot creates no
  `MongoTemplate` bean when the application declares a `MongoOperations` bean, so an application with no
  `MongoTemplate` bean of its own fails to start its sagas.

### What changes

`compareAndSave` and `compareAndSaveWithoutState` stay a single-document write each, and wait until a majority of the
replica set has the write in its on-disk journal. When a majority doesn't acknowledge it within 10 seconds, the write
throws, and outside a transaction of yours the store's `RetryStrategy` tries it again. On a client with a `timeoutMS` above 0, where the driver sends
no `wtimeout`, your `timeoutMS` bounds each attempt instead. A write that the driver refuses with a
`BsonMaximumSizeExceededException`, or that the server refuses as a document of more than 16 MiB, throws on its first
attempt, whatever the strategy retries, since it's as large on every attempt. 0.34.0 sent it again, up to 9 more times
by default. A write that timed out can still be on the primary. Reads
at read concern `majority` don't return it until a majority has it, so the saga doesn't act on it before then.

The insert of a new instance writes an `instanceId` field, an `ObjectId` that every later write of the instance keeps,
and `delete` matches the instance it read by that field. A validator on the saga collection that refuses fields it
doesn't list has to allow `instanceId`.

A document 0.34.0 wrote has no `instanceId`, and keeps none when 0.35.0 replaces it, so the field adds no bytes to it. `delete`
matches such a document on its `createdAt` instead. A replacement that fits in 16 MiB only without the field matches
only a document that has none, so when the document is deleted and an instance with an `instanceId` takes its place at
the same version, the replacement loses its compare-and-set rather than going over 16 MiB.

`find` and `findWithoutState` read an instance they don't find at `majority` again at read concern `linearizable`,
with a `maxTimeMS` of 10 seconds. MongoDB documents that such a read returns every write a majority acknowledged before
it started, in [read concern "linearizable"](https://www.mongodb.com/docs/manual/reference/read-concern-linearizable/). Right after a failover, a
majority read on the new primary can miss an instance the old primary wrote, and the saga would then skip an input
addressed to it. So the first input of a new instance costs a second read. A standalone server has no failover and
refuses read concern `linearizable`, so there the store skips the second read.

The three writes of `SagaStateStoreSkippedInputs`, the `delete` of a quarantined instance, and on a replica set the
`delete` of any instance, run in a transaction that
commits at `majority` with `j: true` and reads at read concern `snapshot`. A commit that a majority doesn't acknowledge
fails after 10 seconds, or after your `timeoutMS` when it is above 0. On a client with a `timeoutMS` of 0 the commit
waits without limit, since the driver then sends no `wtimeout` and `MongoTransactionManager` passes it no transaction
timeout. The store retries a transaction that fails with the `TransientTransactionError` label, and commits again after
an `UnknownTransactionCommitResult`, both with its `RetryStrategy`. The store throws any other failure of the
transaction at once, whatever the strategy retries, and that includes a strategy you implement yourself.

The store asks the server for its deployment once, with `hello`, when it is constructed. So restart the application
after you convert a standalone server to a replica set. Until then the store still refuses quarantine and skips the
second read of an instance it doesn't find, which right after an election can make it miss an instance that exists.

On a standalone server, `SagaRunner.run` throws an `IllegalStateException` when quarantine or keeping is on, before
the saga gets its first input, and such a `@Saga` fails the same way while the application context starts, a push saga under
`occurrent.subscription.mode=manual` included. The message says to run MongoDB as a replica set, which can
have a single member, or as a sharded cluster, or to run the saga with both off. Quarantine is off with
`occurrent.saga.quarantine-enabled=false` on Spring Boot or `SagaRunnerConfig.disableQuarantine()` on a `SagaRunner`,
and keeping is off unless you turned it on. With both off a saga runs on a standalone server that journals its writes,
since the runner then makes none of the three transactional writes.

An instance 0.35.0 quarantined while the data was on a replica set, such as data restored from one onto the standalone
server, can't record the inputs it skips there. The delivery of an input it has to record as skipped fails, so
the input isn't acknowledged and is delivered again. That includes a redelivery of an input it recorded as skipped on
the replica set, which a replica set acknowledges. A redelivery of an input it applied before it was quarantined needs
no record, so it's skipped and acknowledged as on a replica set. A subscription that delivers an event again before
any later one, as a MongoDB subscription does, holds up every later event of that saga subscription meanwhile, for every instance of the saga, not only the events of the quarantined instance. That lasts until you move
the data back to a replica set and release the instance there, or delete it by hand in the database, as the
[quarantined saga instance runbook](../runbooks/quarantined-saga-instance.md) describes.

An event that an instance held on the replica set because it came before the instance's start event isn't applied on
the standalone server, quarantined instance or not. A held event is applied only on a store that writes atomically, so
once the start event applies there the instance goes on without it, and the replica set acknowledged it already. Each
one is a record with `quarantineId: "held"` in `<sagaCollection>_skipped_inputs`. Before you move the data, check that
this finds nothing, with your saga's collection in place of `saga-order-fulfilment`:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").find({ quarantineId: "held" }, { sagaId: 1, key: 1 })
```

On the replica set, an instance that has not started applies the events it holds once its start event applies, and
one that has started applies what is left at its next event. Wait for that before you move the data, or delete the instance by
hand, which loses the events it holds.

A saga with quarantine and keeping both off refuses to start on the standalone server while this query finds a record,
with an `IllegalStateException`. The `sagaId` of each record names an affected instance. Move the data back to a replica
set and apply the events there, or stop every saga writer and delete those instances together with their held records
and chunks, as the
[quarantined saga instance runbook](../runbooks/quarantined-saga-instance.md#preventing-the-next-one) describes. The Java
`delete(sagaId)` doesn't remove held records on a standalone server. Restart only once the query finds nothing.

`SagaSubscription.release(sagaId)` throws an `IllegalStateException` on the standalone server before it reads or writes
anything, so it dispatches none of the held inputs' commands there. The timer poller doesn't replay an instance marked
releasing there either, and the first poll that lists one logs an `ERROR` that names it. A `delete` of such an instance
on the standalone server writes in a transaction. The server refuses it, and the store throws an
`IllegalStateException` that says it needs a replica set.

Inside a MongoDB transaction of yours on the template's `MongoDatabaseFactory`, those writes join your transaction
instead of starting their own. In such a transaction the store sends each read and write once, whatever `RetryStrategy`
it has, and a failure reaches you as MongoDB reported it. MongoDB aborts a transaction when an operation in it fails, so
the same operation sent again in it fails too. 0.34.0 retried every read and write with the store's `RetryStrategy`,
inside your transaction too. Retry by running your transaction again. That is a Spring transaction run by a
`MongoTransactionManager`, a Spring transaction of another resource in which a template with
`SessionSynchronization.ALWAYS` has started a MongoDB transaction, or a transaction on the session of a template from
`MongoTemplate.withSession`. Your commit's write concern then decides whether they survive a failover. The store can't
read that concern, so it doesn't check it. When a store call fails inside your transaction, abort the transaction, since
a commit after the failure may keep what the store wrote before it. With a `MongoTransactionManager` set to
`SYNCHRONIZATION_NEVER`, each store call takes part in your transaction with synchronization on for the call, so it
reads and writes in your transaction as well.

In such a transaction, `find` and `findWithoutState` read at your transaction's snapshot, which misses an instance
stored after it began. When the read finds no instance, the store inserts a document that holds only the saga's id and
deletes it again in your transaction. An
instance another writer stored after your snapshot began makes the insert fail with a `WriteConflict` labelled
`TransientTransactionError`. Run your transaction again on that label, as you would for any write conflict, and the next
attempt reads the instance. An instance your transaction deleted reads as absent. The two writes leave no document
behind when your transaction commits, and a change stream on the saga collection may see them. The saga collection
must accept a document that holds only `_id`, so a validator that requires other fields makes such a read of an absent
instance fail.

Call `SagaSubscription.release(sagaId)` outside such a transaction, and outside a Spring transaction of another
resource that synchronizes its resources, as one does by default. Inside either it throws a `SagaReadRefusedException`,
an `IllegalStateException`, before it reads or writes anything, whatever read concern the transaction has. In the
second, a template with `SessionSynchronization.ALWAYS` starts a MongoDB transaction at the release's first write, and
the store can't tell how the template synchronizes. A release reads the instance and its first
recorded input in a transaction of the store's at read concern `snapshot`, since a transaction at `local` or `majority`
on a sharded cluster can read the two from different moments, and the store can't read the concern of your
transaction.

Every constructor throws an `IllegalArgumentException` for a `MongoOperations` that isn't a `MongoTemplate`, since the
store runs its transactions on the template's `MongoDatabaseFactory`. The message says to pass the `MongoTemplate`
bean.

### What to do

- On a replica set of a primary, a secondary and an arbiter, replace the arbiter with a data-bearing member, or expect
  saga writes to fail while the secondary is down.
- On a standalone server, run MongoDB as a replica set, which can have a single member, or turn quarantine off with
  `SagaRunnerConfig.disableQuarantine()` or `occurrent.saga.quarantine-enabled=false`. Before you move data from a
  replica set onto a standalone server, release or delete every quarantined instance in it. On a MongoDB subscription,
  an input that one left quarantined has to record as skipped holds up every later event of its saga subscription
  there, for every instance of the saga. Check too that no record with `quarantineId: "held"` is left in
  `<sagaCollection>_skipped_inputs`, since a held event isn't applied on the standalone server.
- Pass the `MongoTemplate` bean to `SpringMongoSagaStateStore`. The Spring Boot starter already does.
- With the starter and a `MongoOperations` decorator, declare the `MongoTemplate` it wraps as a bean.
- Run the transitions outside a transaction of yours, or commit yours at `majority` with `j: true`.

## The shorter `SagaEnvelope` and `SagaFailure` constructors are removed

`SagaEnvelope` and `SagaFailure` keep only their canonical constructors.

### Who is affected

Code that builds a `SagaEnvelope` or a `SagaFailure`, which is usually a test. Three calls written against 0.34.0 stop
compiling:

- the 13-argument `SagaEnvelope` constructor, which was the canonical one in 0.34.0
- the deprecated 11-argument `SagaEnvelope` constructor
- the 5-argument `SagaFailure` constructor, which was the canonical one in 0.34.0

### What to do

Pass the components the removed constructor filled in:

| Call | Add | For an instance with nothing in them |
| --- | --- | --- |
| `SagaEnvelope` with 13 arguments | `streamMarks` and `quarantineSkipCount`, after `failure` | `Map.of()` and `null`, or a count for a `QUARANTINED` envelope whose failure has a quarantine id |
| `SagaEnvelope` with 11 arguments | `started`, `failure`, `streamMarks` and `quarantineSkipCount`, after `currentStep` | `true`, `null`, `Map.of()` and `null` |
| `SagaFailure` with 5 arguments | `releasedAt` and `quarantineId`, after `failureMessage` | `null` and `null` |

```java
// Before, stops compiling
new SagaEnvelope<>(sagaId, state, SagaStatus.ACTIVE, 1, List.of(), Map.of(), null, createdAt, updatedAt, null, null, true, null);

// After
new SagaEnvelope<>(sagaId, state, SagaStatus.ACTIVE, 1, List.of(), Map.of(), null, createdAt, updatedAt, null, null, true, null, Map.of(), null);
```

No recipe adds them.

## The deprecated `accept(..)` on the projection feeds is removed

`accept(E)` and `accept(EventMetadata, E)` are gone from the blocking and the reactor `DomainEventFeed` and
`CatchupProjectionFeed`. 0.34.0 deprecated them for removal and made each forward to `acceptAndWait(..)`, as
[section 12 of the 0.34.0 guide](upgrading-to-0.34.0.md#12-a-projection-feeds-accept-waits-until-the-event-is-applied-and-fails-when-it-is-not)
describes. The removal is [#1276](https://github.com/johanhaleby/occurrent/issues/1276).

### Who is affected

Code that calls `accept(..)` on one of those four types. `accept(..)` on a `PushSubscriptionModel` or a
`CatchupThenPushSubscriptionModel` is a different method and stays.

### What to do

Run `UpgradeToOccurrent_0_34` while the project still depends on 0.33.0 or 0.34.0, and then move the dependency to
0.35.0. The 0.34.0 guide shows how to run the recipe. It renames both `accept(..)` overloads on the four types to
`acceptAndWait(..)`, and does not touch an `accept(..)` on any other type. The renamed call does what the deprecated one
did in 0.34.0. Section 12 of the 0.34.0 guide covers how that differs from 0.33.0.

`acceptAndWait(..)` first appears in 0.34.0. A project on 0.33.0 stops compiling after the rename until the dependency
moves up, so change the dependency right after the recipe has run.

If the dependency is already 0.35.0, the build fails on each `accept(..)` call and the recipe no longer finds it, so
rename each call to `acceptAndWait(..)` by hand. A broker listener that can have a message delivered again can call
`acceptOrDefer(..)` instead, which the same section covers.

### Why there is no recipe in `UpgradeToOccurrent_0_35`

`UpgradeToOccurrent_0_34` renames a call only when the compiler has resolved it to `accept(..)` on one of the four
feeds. Once the type has no `accept(..)`, the call resolves to nothing and the recipe does not change it.
`ProjectionFeedAcceptRenameTest` tests this against a feed that declares only `acceptAndWait(..)` and
`acceptOrDefer(..)`. A recipe that runs after the upgrade has no type to match on, so `UpgradeToOccurrent_0_35` has
nothing to add, and the four entries stay in `UpgradeToOccurrent_0_34`.

## Wrapped RabbitMQ connections with automatic recovery

`RabbitMqCloudEventSource.Builder.build()` and `RabbitMqDomainEventSource.Builder.build()` throw
`IllegalArgumentException` if the connection or its channel implements `Recoverable` and the connection is a
wrapper. The builder rejects the connection before declaring topology or starting a consumer and closes the
channel it opened for the check.

For automatic recovery, pass the Java client's own `AutorecoveringConnection` from
`ConnectionFactory.newConnection()` directly to the builder. Make this change where you create the source or supply
its connection bean. The OpenRewrite recipe cannot select the connection for you.

A plain connection with automatic recovery disabled is also accepted.

A connection wrapper and its channel wrapper can both hide `Recoverable`. The startup check accepts them and the
source starts without consumer recovery listeners.

With topology recovery off, the client reopens the channel without its consumer and the source stops consuming
after a recovery. With topology recovery on, the client can send a consumer tag the recovered channel already
accepted. RabbitMQ can close the shared connection with 530 and disconnect every consumer on it.

See [the startup runbook](../runbooks/rabbitmq-source-startup.md) and
[#1354](https://github.com/johanhaleby/occurrent/issues/1354).

## A RabbitMQ source consumes again after a recovery without topology recovery

A `RabbitMqCloudEventSource` or `RabbitMqDomainEventSource` on a connection with automatic recovery and topology
recovery turned off stopped consuming after a recovery in 0.34.0. From 0.35.0, a source built with the Java client's
own `AutorecoveringConnection` can register a new consumer after the connection recovers. The reason is in
[ADR 153](../architecture/decisions/0153-a-rabbitmq-source-registers-a-new-consumer-when-a-recovery-leaves-it-without-one.md),
and the report is [#1066](https://github.com/johanhaleby/occurrent/issues/1066).

On the Java client's own `AutorecoveringConnection` with topology recovery on, the source can keep the consumer the
client registers again. When a registration overlaps recovery, the poll cancels any tag it retires before starting
a new consumer.

A source now stops, with a line at `error`, in three cases where 0.34.0 kept it running. Closing its channel puts the
delivery back on the queue.

- **A `TrafficListener` or `MetricsCollector` throws while the source sends a negative acknowledgement for a held
  delivery.** The source can't tell whether it went out, and sending it twice makes the broker close the channel. In
  0.34.0 the next poll sent it again.
- **A negative acknowledgement or an acknowledgement fails with an `IOException` on a connection with automatic
  recovery, and a poll interval later the connection still hasn't dropped.** A `TrafficListener` or `MetricsCollector`
  written in Kotlin can throw one while the connection is fine. So can NIO, which throws `Frame enqueuing failed` on a
  connection a memory alarm has blocked, for example one a source shares with a sink that publishes during the alarm.
  In 0.34.0 the source kept running. It sent the negative
  acknowledgement again on the next poll, and left a delivery whose acknowledgement never went out unanswered, so at
  the default `prefetchCount` of one the broker sent the source nothing further.
- **Its channel is closed for good.** The broker closed the channel on its own, for example with
  `406 PRECONDITION_FAILED` after a delivery outlived `consumer_timeout`, or a connection without automatic recovery
  closed the client's own channel. In 0.34.0 a source holding a delivery tried to release it again and logged a warning
  on every poll, and one holding none consumed nothing and logged nothing. A source holding none stops too, and when the
  application closed the channel or its connection, the line is at `warn`.

If the poll detects a connection drop that explains the `IOException`, the source waits for the client's recovery
decision. On the Java client's own `AutorecoveringConnection`, a source whose channel reopens can consume again.

Two log lines of the delivery failure policy have new text, and a search or an alert on the old one stops matching.

| Before | From 0.35.0 |
|---|---|
| `Parked delivery tag {} to exchange "{}" routing key "{}" and acknowledged the original; nothing consumed it.` | `Parked a copy of delivery tag {} to exchange "{}" routing key "{}" and handed the acknowledgement for the original to the client, which drops it if a connection recovery replaced the delivery's channel.` |
| `Redelivered delivery tag {} with requeue; nothing consumed it.` | `Handed a negative acknowledgement with requeue for delivery tag {} to the client after it failed. The client drops it if a connection recovery replaced the delivery's channel.` |

Both are still logged at `warn`. After a recovery the client ignores an acknowledgement for a tag from before it, so the
old text said more than the source knew.

### The RabbitMQ connection recovery condition

Set a custom condition on the `ConnectionFactory` with `setConnectionRecoveryTriggeringCondition`. In 0.34.0, a source
could keep waiting after that condition declined a broker close. The poll now stops the source once the client finishes
without reopening its channel. Closing or aborting the outer connection leaves the channel closed even if your
condition accepts the shutdown. For automatic recovery, pass the Java client's own `AutorecoveringConnection`
as described in [the wrapped connection section](#wrapped-rabbitmq-connections-with-automatic-recovery).
Any connection decorator must forward shutdown listener registration and the client's shutdown signals for the source
to detect a close.

When an automatically recovering NIO connection closes its channel, `status()` reports `AWAITING_SHUTDOWN` while
the source waits for the client's connection shutdown notification. Once the client sends it, the source can report
`OPEN` during recovery for as long as recovery takes.

Every executor you supply when configuring or opening the connection must accept tasks while the connection is in use.
This includes the shared consumer executor, shutdown executor, the NIO I/O and connection shutdown executors,
topology recovery executor, heartbeat executor, and any Netty event loop. Use the client's defaults unless you need
your own executors.

### Stalled RabbitMQ delivery

If delivery stalls, check the queue for messages waiting to be delivered or acknowledged. The Spring Boot
`rabbitMqBroker` health indicator for the source reports `status` and `connected`.

| Source status | Spring Boot health | What to check |
|---|---|---|
| `OPEN` | `UP` if the connection reports itself open, `DOWN` otherwise | Check for rejected tasks in the executors you supplied to the RabbitMQ client, starting with the shared consumer executor. A rejected task can leave delivery callbacks waiting on an open channel. |
| `AWAITING_SHUTDOWN` | `DOWN` | If you use a connection decorator, check that it forwards [shutdown listener registration and the client's shutdown signals](#the-rabbitmq-connection-recovery-condition) so the source receives the notification it's waiting for. Check whether the NIO connection shutdown executor rejected the shutdown task. If you haven't set a separate one, check the NIO I/O executor. |

If an executor rejected a task, correct its configuration so it accepts tasks while the connection is in use.
If delivery stays stalled, close the affected sources and connection, then open a new connection and build the
sources again. Restarting the application also works if it opens the connection and builds the sources at startup.
When the connection closes, RabbitMQ requeues any deliveries for which it has yet to receive an acknowledgement.

## The reactive `executeAndReturnState` emits a non-null state

`executeAndReturnState` on `ReactiveSnapshotDeciderApplicationService` and `ReactiveSnapshotDcbDeciderApplicationService`
returns `Mono<@NonNull S>` instead of `Mono<S>`. The state type `S` may still be nullable. The new signature
changes nothing at runtime. A `null` state still writes none of the command's events and fails with a
`NullPointerException`. See
[#1119](https://github.com/johanhaleby/occurrent/issues/1119).

### Who is affected

Kotlin code that writes the result type of the call by hand as `Mono<State?>`. Kotlin reads the annotation, and a
`Mono<State>` can't be assigned to a `Mono<State?>`. Java code, and Kotlin code that lets the compiler infer the type,
compile unchanged.

### What to do

Drop the `?` from the hand-written `Mono<State?>`. There is no OpenRewrite recipe, since the compiler reports every
place that needs it.

## DCB reads can resume from marker versions

On MongoDB a DCB append reserves its position before its transaction commits, so an append holding 41 can commit after
the append at 42. A read after position 42 never returns 41, and a decider or view that resumes from a position it saw
loses that append ([#1230](https://github.com/johanhaleby/occurrent/issues/1230)). 0.35.0 lets a read resume from
marker versions instead, as [ADR 148](../architecture/decisions/0148-dcb-snapshots-resume-from-marker-versions-not-positions.md)
describes.

What is new:

- `read(criteria, DcbReadOptions.fromBeginning().withVersions())` reports `DcbEventStream.markerVersions()`, the epoch and version of
  each marker of the criteria, read at the same point in time as the events. It reports them only for a full forward
  read, with no limit, skip or position bound, and criteria other than `MatchAll`.
- A conditional append with a consistency token reports the same in `DcbAppendResult.markerVersions()`.
- `read(criteria, DcbReadOptions.afterVersions(saved))` returns the matching events appended after `saved`, including
  one that committed late below a position an earlier read saw. A failover can make it miss an event.
  When the store can't compare `saved` with its own
  markers, for example after they were pruned, it throws `DcbSnapshotInvalidException`, and you read the boundary in
  full. The versions hold the criteria they were read with, and a read on other criteria throws the same exception.
  Criteria are the same when they hold the same alternatives in any order, the rule a consistency token uses, so
  versions from `tags(a)` are refused on `tags(a).excludingTypes("Y")`, and versions from `types("A", "B")` on
  `anyOf(type("A"), type("B"))`.
- `DcbAppendConfirmation.isConfirmed(result)` answers whether an append is committed at majority, read outside any
  transaction of yours. The MongoDB stores and `InMemoryEventStore` implement it.

What changes on MongoDB without you doing anything:

- Every DCB append counts its marker increments in a new field `s`, gives each marker document an `epoch`, and writes an
  `mv` field into each event with the epoch and version of each of its markers. A read never returns `mv` as part of a
  CloudEvent. The store creates an index on `mv` at start, together with the other DCB indexes.
- A read that asks for versions outside your transaction opens a read-only transaction on the primary, and
  [its commit waits for a majority](#mongodb-transaction-and-read-settings). If that read fails, `afterVersions(..)` throws
  `DcbSnapshotInvalidException`. A `withVersions()` read can return events without versions if the store can still
  read them with a token from the same point in time. `ReactorMongoEventStore` doesn't try that, so there the read fails.
- `resumeFromMarkerVersions(false)` turns resuming off. No read or append reports versions, `afterVersions(..)` throws,
  and the store logs a warning at start. `s`, `epoch` and `mv` are still written, so turning it back on is safe.
- Inside your transaction a read reports no versions and `afterVersions(..)` throws `DcbSnapshotInvalidException`,
  unless you set `asFirstOperationOfTransaction()`. Only set it before writing to the boundary in that transaction.
  If the transaction rolls back, a later append can reuse its marker versions.

The upgrade needs no manual step, provided nothing replaces the document of an event a 0.35 node wrote. That rules out
a 0.34 node's `updateEvent`, a 0.34 tool, or your own code replacing event documents, during a rolling upgrade, after a
rollback to 0.34 followed by a new upgrade, and from a tool that shares the event collection. Such an event loses its
`mv` and is no longer returned by `afterVersions(..)`. A full read still returns it. On a replica set, if that event
matches an append condition and was committed after the condition's read, the append no longer fails, though it should.
Replacing an event document isn't supported, and no setting turns this off. A store built on
`MongoTemplate.withSession(..)` or `ReactiveMongoTemplate.withSession(..)` doesn't support reading versions.

Three things break, and two of them are compile errors.

- A record pattern over `DcbAppendResult`, `DcbEventStream` or `DcbReadOptions` with the old number of components stops
  compiling. `UpgradeToOccurrent_0_35` adds `var markerVersions` to the first two, and `var versionsRequested`,
  `var afterVersions`, `var confirmsAppendBeforeSaving` and `var firstOperationOfTransaction` to the third.
- `DcbEventStream(List, long)` is removed, so a store or a test double that builds a stream with it stops compiling.
  [A consistency token holds the criteria it was read with](#a-consistency-token-holds-the-criteria-it-was-read-with)
  says what to call instead.
- An `isEqualTo(...)` on a whole `DcbAppendResult` or `DcbEventStream` that a store returned still compiles, and fails
  when the store reported versions. Compare the components you mean instead. Every other existing constructor stays,
  and sets the new components to empty.

## A consistency token holds the criteria it was read with

A `DcbConsistencyToken` holds the criteria of the read that returned it, and a `DcbAppendCondition` throws
`IllegalArgumentException` when it's created with a token read with other criteria. In 0.34.0 the token was a bare
number that a condition could pair with any criteria. On MongoDB that number was a sum of marker versions, so a
condition with other criteria than the read compared sums over other markers, and could let an append through after an
event matching its criteria had committed. The in-memory store refused the same code. The change is
[#1228](https://github.com/johanhaleby/occurrent/issues/1228), and
[ADR 147](../architecture/decisions/0147-a-dcb-consistency-token-belongs-to-the-criteria-it-was-read-with.md)
describes it.

### What changes

- `DcbConsistencyToken` is a final class instead of a record. A store creates one with
  `DcbConsistencyToken.of(criteria, version)`, and `criteria()` and `version()` read it back. The public constructor,
  `DcbConsistencyToken.of(long)` and `value()` are removed.
- `DcbEventStream(List, long)` and `DcbDomainEventStream(List, long)` are removed, since they create a token without
  criteria.
- `DcbAppendCondition.failIfEventsMatch(DcbConsistencyToken)` takes its criteria from the token.
- `failIfEventsMatch(DcbCriteria, DcbConsistencyToken)` is deprecated. It still works, and throws
  `IllegalArgumentException` when the criteria aren't the same as the token's.
- `wholeStoreLock(DcbConsistencyToken)` throws `IllegalArgumentException` for a token not read with `DcbCriteria.all()`.

Two criteria are the same when they hold the same set of alternatives. `anyOf(a, b)` is the same as `anyOf(b, a)`, and
a `DcbCriterion` is the same as an `anyOf(..)` with only that criterion in it. Criteria with different alternatives
aren't the same, even when they select the same events, so `types("A", "B")` isn't the same as
`anyOf(type("A"), type("B"))`.

The check runs in the condition's constructor, before any store is called, so it works the same on every store, a
`DcbEventStore` of your own included. `GenericDcbApplicationService` reads and appends with the same criteria on both
stacks, so it isn't affected on a store that returns the criteria it was given.

### Who is affected

- **A `DcbEventStore` of your own.** It stops compiling where it calls `new DcbConsistencyToken(..)`,
  `DcbConsistencyToken.of(long)`, `value()` or `new DcbEventStream(events, head)`.
- **Code that creates a token, or a stream with a two-argument constructor**, such as a test double that returns a
  `DcbEventStream` or a `DcbDomainEventStream`. It stops compiling the same way. A stream created with a token you
  already hold, `new DcbEventStream(events, head, token)`, still compiles. A call to `value()` stops compiling too, and
  so does a record pattern over `DcbConsistencyToken`, since the token is no longer a record.
- **A `DcbEventStore` decorator that rewrites criteria**, adding a tenant tag for example, and passes the inner store's
  token through. It compiles, but the token holds the rewritten criteria, so a condition on the caller's criteria throws
  `IllegalArgumentException`. In `read`, return
  `new DcbEventStream(inner.events(), inner.lastSequencePosition(), DcbConsistencyToken.of(criteria, innerToken.version(), innerToken.markers()), inner.markerVersions())`,
  since the three-argument constructor sets `markerVersions` to empty. Those versions hold the rewritten criteria's
  markers, the added tag's included, so pass them back to the inner store unchanged with the rewritten criteria. A store
  reports no versions for `all()`, on a read or on a conditional append, and throws `DcbSnapshotInvalidException` on a
  read of `all()` with `afterVersions`. So when `all()` becomes a tag, use the three-argument constructor on that read,
  drop the versions from that append's result, and throw on that read yourself. In `append`, rewrite the criteria the
  same way, and give the inner store a condition with
  `DcbConsistencyToken.of(rewrittenCriteria, token.version(), token.markers())`.
- **Code that reads with one criteria and appends with another**, passing the token the read returned. Creating the
  condition throws `IllegalArgumentException` on every store. `failIfEventsMatch(criteria, token)` compiles with a
  deprecation warning, and `wholeStoreLock(token)` and `new DcbAppendCondition(criteria, Optional.of(token))` compile
  with no warning, so the compiler doesn't find all of this code.
- **Code that saved a token value**, in an ETag or a queued command for example. A token value saved under 0.34.0 isn't
  valid on 0.35.0.

### What to do

In a store, pass the read's criteria when you create the token, and read `version()` where you read `value()`:

```java
return new DcbEventStream(events, head, DcbConsistencyToken.of(criteria, version));
```

Compute the version the same way you computed the value for `DcbConsistencyToken.of(long)`. `DcbEventStream(List, long)`
used the head as the token, so `new DcbEventStream(events, head, DcbConsistencyToken.of(criteria, head))` does what it
did. For a `DcbDomainEventStream`, pass the token of the `DcbEventStream` it was built from. A test double with no
`DcbEventStream` behind it creates the token with `DcbConsistencyToken.of(criteria, version)`.

Build a conditional append from the token alone:

```java
DcbEventStream stream = eventStore.read(criteria);
// decide on stream.events()
eventStore.append(newEvents, DcbAppendCondition.failIfEventsMatch(stream.consistencyToken()));
```

Where you passed the criteria the read was given and the token separately, drop the criteria. If the append really needs
other criteria than the read, read with those criteria before you decide, and decide from that read. A token read after
the decision can hide an event committed in between, so don't swap in a fresh token for the one the decision was made with.

Don't save a token value to use later. Read again when the command runs, and decide from that read. That includes a
client's ETag. Replacing a stale ETag with a fresh token makes the append check against a read the client's decision
wasn't made from. To refuse a client's stale write, keep a version of your own in your events, and compare the client's
ETag against it in the decision.

### Why there is no recipe

A recipe could rewrite `value()` to `version()`. That rename would compile, and it would keep a token value saved under
0.34.0 in use, although such a value isn't valid on 0.35.0. `DcbConsistencyToken.of(criteria, version)`
needs the criteria the read was given, and a recipe can't tell from the call site which criteria those were. Rewriting
`failIfEventsMatch(criteria, token)` to `failIfEventsMatch(token)` would compile too, but a condition that used other
criteria than its read would then append on the read's criteria instead of throwing.

### What else a token holds on MongoDB

On MongoDB, a token also holds what the read saw of each marker. On a replica set, an event a 0.35.0 node appended that
doesn't match a condition's criteria no longer fails it, so you'll see fewer `DcbAppendConditionNotFulfilledException`s
on a busy tag. A condition can still fail with no matching event, for example after a marker was deleted, when a
0.34.0 node incremented a marker, or when the read saw a marker only 0.34.0 had written.

Through a mongos, an event that doesn't match the criteria doesn't fail it either. A transaction through a mongos can
read each shard at another point in time, so the store doesn't query the events in the append's transaction there. It
starts a read-only transaction of its own on a second session, at read concern `snapshot` and write concern `majority`,
reads the markers of the criteria again in it, and queries the events in it. When that snapshot shows a marker under
another epoch or at an earlier version than the append's transaction read, or when the store can't run that
transaction, the condition fails with no matching event. It also fails there for the reasons it does on a replica set,
after a marker was deleted, when a 0.34.0 node incremented a marker, or when the read saw a marker only 0.34.0 had
written.

The check works the same in the store's own transaction, in one that `SpringTransactionExecutor` or
`SpringReactiveTransactionExecutor` opened and in a transaction of your own. The store doesn't change the read concern
or the write concern of any of them. The commit of its own read-only transaction waits for majority for at most
`markerVersionsCommitTimeout`, 5 seconds by default. That doesn't limit the query, but
`transactionLifetimeLimitSeconds` on the server does, as
[the next section](#mongodb-transaction-and-read-settings) says.

The read-only transaction takes a second connection from the client's pool while the append's transaction is open. With
`loadBalanced=true` the driver keeps every transaction on one connection until it ends, so when as many conditional appends
as `maxPoolSize` reach the query at once, each one waits for a connection that none of the others gives back. Each check
then fails when the pool's `maxWaitTimeMS` runs out, 2 minutes by default, and its append is refused. On a client with a
`timeoutMS` above 0, that timeout ends the wait instead. On a load-balanced deployment, set
`maxPoolSize` above the number of conditional appends you run at the same time.

### MongoDB transaction and read settings

A decision read uses one MongoDB snapshot to see the markers, counter and events at the same point in time. Outside your transaction the store opens
a read-only transaction on the primary. Inside your MongoDB transaction the read sees its own appends and uses the
counter as of its snapshot. The store rejects a token from that transaction before reserving a position if you try
to use it after the transaction ends or in another transaction. Run the read, decision and append again together.

The server aborts a transaction that has been open for longer than `transactionLifetimeLimitSeconds`, 60 seconds by
default, so a read that takes longer than that fails. In 0.34.0 a read ran without a transaction and had no such limit.
If one of your boundaries needs longer, raise that parameter on every member of the replica set, or of every shard's.
It applies to every transaction there. A read with `upToPosition(..)` that doesn't ask for marker versions runs
outside a transaction when you call it outside one, so it isn't affected, but you can't append on its token.

The store sets no limit on the reading itself. The commit of its read-only transaction waits for a majority, for at
most `markerVersionsCommitTimeout`, 5 seconds by default. The server enforces that limit, so if the server stops
answering, only a socket timeout or a `timeoutMS` on your client ends the wait. On a set of a primary, a secondary and
an arbiter with the secondary down, a majority can't acknowledge it while the primary has a write the secondary lacks,
and the read then throws. On a client with a `timeoutMS` above 0, your `timeoutMS` limits the reading and then the
commit, and `markerVersionsCommitTimeout` limits neither. With a `timeoutMS` of 0 the commit waits until a majority
acknowledges it, so the read can wait without limit.

- Start caller-owned transactions with primary read preference and snapshot read concern. Through mongos, use
  majority write concern as well. The native transaction executor and both Spring Boot starters supply these
  defaults. Set them on any transaction manager you supply for this path.
- Keep the Spring DCB event query on the primary. Remove any read concern other than snapshot and turn off partial
  results in its query options. The store fails the read when settings prevent it from supplying a decision snapshot.
- Call a direct reactive DCB append outside a synchronization-only Spring scope, or open a MongoDB transaction on
  the event store's database factory before calling it. A scope opened with `SUPPORTS` can have synchronization
  active without a transaction. The store refuses the append before reserving a position in that scope.
- Build the Spring store on a template whose database factory can join the transaction managed by Spring. A template
  made with `withSession(..)` can hide the session from the store. A decision read with an unverifiable session fails.
- Use a decision read for an append. A catch-up replay can still use its own read settings and position bounds.
  The store refuses its token if those settings cannot provide a decision snapshot.

The token does not record a read's limit, skip or position range. A condition can pass for an event those options
excluded.

If you delete marker documents from the `_dcb_checkpoints` collection, delete one only in a transaction that also
finds no event with its tag or type, and not during a rolling upgrade. On a sharded cluster, run that transaction at
read concern snapshot. Earlier versions said pruning during quiescence was harmless. It isn't, because a token can be
held across the prune. A type has eight marker documents, `marker:type:<type>` and `marker:typestripe:<n>:<type>` for
`<n>` from 1 to 7, and the rule holds for each of them.

A `DcbEventStore` of your own needs no change, and `DcbConsistencyToken.of(criteria, version)` keeps working for it.
A MongoDB store throws `IllegalArgumentException` for a token built that way.

## An append on MongoDB waits for majority on its position reservation

An append on a MongoDB event store reserves its positions with an update of a counter. That update now runs outside
every transaction, one of yours included, and waits for write concern majority, whatever write concern you configured.
A failover could lose an update made below majority while the append's event committed above the counter, and reads
then missed the event.

### What changes

A w:1 on the client, on the database or as the server's default no longer applies to this update, and neither does a
`wtimeout` you configured. The update waits for majority for at most `markerVersionsCommitTimeout`, 5 seconds by
default, the setting that also bounds the commit of a read that asks for versions. When a majority doesn't acknowledge
the update in that time, the append throws and writes no event, and the positions it reserved stay unused. On a client
with a `timeoutMS` above 0, where the driver sends no `wtimeout`, your `timeoutMS` bounds the update instead. A
`timeoutMS` of 0 waits forever, so there `markerVersionsCommitTimeout` bounds the whole update, the wait to select a
primary included. The rest of the append keeps the write concern it had.

Every append waits for as long as a majority takes to replicate the update. On MongoDB 5.0 or later, on a set without an
arbiter and with no write concern configured, the update already waited for majority. What changes there, unless your
client sets a `timeoutMS` above 0, is that a wait that used to have no limit now fails the append after
`markerVersionsCommitTimeout`. On a local three-member set at w:1, a single writer's latency stayed within the noise
between runs. With 8 writers, throughput went from about 990 to 1030 appends a second on the native store, 1050 to 875
on the Spring store and 990 to 670 on the reactor store. These appends ran outside a transaction, and all members ran on
one host, so the numbers show no network. Across a network, expect each append to wait about one more round trip to a
secondary.

### Inside a transaction of yours

On the Spring and reactor stores, the update used to join a transaction already open when the append started, and
committed with it. It now commits on its own, before the append writes its event.

- After a rollback of your transaction, the reserved positions stay unused. Positions already have gaps, so nothing that
  reads them has to change.
- Two appends in transactions of yours no longer conflict on the counter, only on a marker or a partition stream they
  share. An append that loses throws a `DataIntegrityViolationException` or a `TransientDataAccessException`, and your
  transaction has to be retried. `SpringTransactionExecutor` and `SpringReactiveTransactionExecutor` retry it when they
  opened it outside a Spring transaction scope of yours.
- In a Spring scope of yours with no transaction, a read through the store's template can bind a MongoDB session to
  that scope. A stream `write` or a DCB append in that session no longer retries a conflict, since the conflict aborted
  the session's transaction. It fails at once, as in your transaction.
- A DCB read in your transaction can return your own appends at positions above `lastSequencePosition()`, which
  reports the counter as of its snapshot. A later read after that position can return those events again.
- An append joins your transaction when that's a Spring-managed MongoDB transaction on the template's database
  factory, and the `TransactionTemplate` or `TransactionalOperator` you give the store, if any, keeps the default
  propagation, `REQUIRED`.
  [ADR 149](../architecture/decisions/0149-the-mongodb-dcb-append-check-compares-each-marker-and-then-the-events-above-it.md)
  lists what happens in other setups.

### What to do

On a replica set of a primary, a secondary and an arbiter with the secondary down, a majority can't acknowledge the
update. In a probe on all three stores, appends there used to complete in 6 to 18 ms. The store now bounds the update
by `markerVersionsCommitTimeout`, so such an append throws after 5 seconds by default. To wait longer or
shorter, set `markerVersionsCommitTimeout` in the store's `EventStoreConfig`. On a client with a `timeoutMS` above 0
that setting doesn't bound the update, and the client's `timeoutMS` does.

## Criteria with tags conflict on their tags

On the MongoDB stores, the check of a conditional append with a token reads only the tag markers of an item with tags,
and no longer the markers of its types. Sharing a type with such an item is then no longer a reason for the check to
refuse. Such an item also no longer adds its type markers to what a conditional append increments.
Say you read `DcbCriteria.type("SeatReserved").tags(Tag.of("show", "1"))`, and another command appends a
`SeatReserved` tagged `show:2`. A conditional append with the read's token used to throw
`DcbAppendConditionNotFulfilledException`, and now succeeds. The in-memory store already answered that way for this
example. With a token, an item without tags still reads its type markers. The change is the first part of [#1229](https://github.com/johanhaleby/occurrent/issues/1229), and
[ADR 147](../architecture/decisions/0147-a-dcb-consistency-token-belongs-to-the-criteria-it-was-read-with.md)
describes it.

### What stays the same

- A conditional append on criteria with tags is still refused when an event that matches them committed after the
  read. On a replica set and through a mongos the check reads the events as they are when the append runs, so an event deleted by then, or
  changed so that it no longer matches, may not fail it. After a failover a read can also miss such an
  event and let the append through.
- Every append still increments a marker for each type and each tag of its events, so by default two appends of one
  type still can't commit at the same time on MongoDB, whatever their tags.
  [Appends of one type can spread over eight marker documents](#appends-of-one-type-can-spread-over-eight-marker-documents)
  says how to change that.
- This change adds nothing on disk, so it doesn't stop 0.34.0 and 0.35.0 nodes appending to the same store, within the
  limits in [DCB reads can resume from marker versions](#dcb-reads-can-resume-from-marker-versions). A conditional
  append from a 0.34.0 node still increments the type markers of its criteria, also for an item with tags. A conditional
  append from a 0.35.0 node doesn't add them for such an item. A 0.35.0 check reads a type marker only for an item
  without tags, so a 0.34.0 increment can make that check refuse an append and the command retry, and it can't let an
  append through. This change doesn't stop you going back to 0.34.0 either, within the same limits.

### Who is affected

- **Code that counted on the refusal.** A command whose conditional append failed because an event of the same type
  with other tags was appended can now succeed. If the decision depends on every event of that type, read with criteria
  that hold only the type. A conditional append on `type("X").tags(a)` that appends an event of another type also no
  longer makes an append with a token read on `type("X")` alone refuse, since it no longer increments that type marker.
  When many commands append one type with different tags, an append that used to be refused can now wait for seconds in
  the store's retries of a write conflict. When those retries run out, it fails with the store's write conflict exception,
  `DataIntegrityViolationException` on the Spring stores, and not with `DcbAppendConditionNotFulfilledException`, so the
  default retry of `GenericDcbApplicationService` doesn't retry it.
- **A `DcbEventStore` of your own** that checks conditions on markers, as the MongoDB stores do. The TCK reads
  `type("X").tags(a)`, appends an `X` tagged only `b`, and then appends with the read's token. That append has to
  succeed, so a store that still reads the type marker for an item with tags fails the case.
- **Code that switches over the TCK's `DcbAppendConditionModel`.** The enum gains `MARKERS_THEN_EVENTS`, which the
  fixtures of the MongoDB stores declare, so a `switch` that lists every case and has no `default` stops compiling until
  it handles the new one. A fixture that returns `EXACT_CRITERIA` or `TAG_MARKER` still compiles.
- **Code that saved a token value.** For an item with both types and tags, a 0.34.0 token value is a sum over its tag
  and type markers, and 0.35.0 no longer counts the type markers of that item. An old value can then let an append through
  that should have been refused. Read again instead, as
  [A consistency token holds the criteria it was read with](#a-consistency-token-holds-the-criteria-it-was-read-with)
  says.
- **Code or an operator that deletes marker documents.** Follow the rule at the end of
  [A consistency token holds the criteria it was read with](#a-consistency-token-holds-the-criteria-it-was-read-with).

## Appends of one type can spread over eight marker documents

On MongoDB every DCB append increments a marker document for each type of its events, so two appends of one type
can't commit at the same time, even when their tags differ and no condition could ever match both. 0.35.0 splits the
marker of a type into eight documents. By default an append increments the first one for its events, the document
0.34.0 uses.

To spread the writes, set `spreadTypeMarkerWrites(true)` on the `EventStoreConfig` of the native, Spring blocking or
Spring reactor store, or this in either Spring Boot starter:

```properties
occurrent.event-store.mongodb.spread-type-marker-writes=true
```

An append then increments one of the eight documents for each type of its events, picked from its `AppendId`. Two
appends of one type with different tags share a document only when they pick the same one. The change is the second part of
[#1229](https://github.com/johanhaleby/occurrent/issues/1229), and
[ADR 162](../architecture/decisions/0162-a-dcb-type-marker-is-split-into-stripes.md) describes it.

### What changes whatever the setting

- A read of a criteria item without tags, such as `DcbCriteria.type("TicketSold")`, reads all eight documents of each
  of its types, in the same query.
- A conditional append on such an item compares all eight documents of each type and increments them, so it still
  conflicts with every append of the type.
- The `DcbMarkerVersions` of such an item hold eight entries per type. An entry for a document that doesn't exist yet
  has no epoch and version 0, and it equals `MarkerVersion.absent()`. Such a boundary reports versions before
  any event of its types was appended.
- A criteria item with tags reads no type marker, as
  [Criteria with tags conflict on their tags](#criteria-with-tags-conflict-on-their-tags) says, so none of this
  touches it.

### Turning the setting on or off

Every 0.35.0 node reads all eight documents, whatever its own setting. So nodes on different settings can share a
store, and a rolling restart that turns the setting on or off is safe.

Turn it on only when no 0.34.0 node appends to or reads from the store. A 0.34.0 node reads only the first document of
a type. Say a 0.34.0 node reads `type("TicketSold")`, and a 0.35.0 node with the setting on then appends a
`TicketSold` that picks the fourth document. The 0.34.0 node's conditional append sees no change in the first document
and commits, although a matching event was appended after its read. The same holds for any 0.34.0 condition with a
token and an item without tags. A 0.34.0 condition without a token checks the events in its own transaction, so it
misses only a matching append on another document that commits at the same time.

With the setting off, 0.34.0 and 0.35.0 nodes can share a store in both directions, as before.

To go back to 0.34.0 after turning the setting on, turn it off and restart every process that appends to the store,
including a separate service, a migration or a tool with its own `EventStoreConfig`. Then downgrade. The marker documents
beyond the first of each type stay in the store, and 0.34.0 doesn't use them.

### Who is affected

- **An application whose appends are mostly of one type.** It can turn the setting on, once no 0.34.0 node uses the
  store.
- **An application that reads or appends with conditions on criteria items without tags.** Each such read and
  conditional append uses eight marker documents per type instead of one, whatever the setting.
- **Code that inspects `DcbMarkerVersions`.** `MarkerVersion.epoch()` is `null` for an absent entry. A snapshot store
  of your own has to keep the entry without an epoch, as `SpringMongoSnapshotStore` and
  `ReactiveSpringMongoSnapshotStore` do.
- **A `DcbEventStore` of your own that reports marker versions.** The TCK expects the keys
  `DcbMarkerVersionsSupport.queryMarkerKeys` gives, which are eight per type for a criteria item without tags, with an
  absent entry for each document that doesn't exist.

## A MongoDB event store that writes positions checks its counter at startup

`MongoEventStore`, `SpringMongoEventStore` and `ReactorMongoEventStore` check the counter at startup for DCB
stores and stream stores with positions on. They read the highest stored position and then the counter on the
primary, once at majority read concern and once at local read concern. They count positions stored as strings
by their numeric value, so `"10"` is above `"9"`.

At each read concern the stores refuse an unreadable counter or one below the highest position, including a
missing counter when there are positioned events. This applies even when `requireRepairedEvents` is off.
The local counter must also cover the value read at majority, even if all positioned events have been deleted.

A store with a valid counter at `Long.MAX_VALUE` can start, read and replay its events. If a batch needs more
positions than remain, the store throws `IllegalStateException` before it changes the counter or writes an event.

If you copied or renamed an event collection without its `<events>_position` collection, repair the counter offline.
Stop every writer and consumer of the affected store before the first repair write, including the automated run.
Wait for in-flight work to finish and checkpoints to be saved. Keep writers and consumers stopped through position
verification and consumer recovery.

Use trusted records to establish a minimum before changing the counter. It must cover the highest stored position,
every position a consumer recorded and every value the counter ever held. Use an event position for that minimum
only if your records explain it.

Confirm the counter write with a majority read-back. Verify the position of every event an update or hand edit
may have touched against trusted records and complete
[the restart checks](../runbooks/update-event-repair.md#the-restart-rule).

For each correction, record the CloudEvent ID and source and both positions. Check whether the move changes the
order in which the consumer applied events, even if the restored position is above its checkpoint. If state
depends on that order, rebuild from before the earlier position or reconcile against the corrected order without
repeating effects that already happened.
[Consumer recovery steps](../runbooks/update-event-repair.md#7-you-consumer-recovery-after-a-position-repair).

## The default transaction executors retry on a MongoDB error label

The default `SpringTransactionExecutor` and `SpringReactiveTransactionExecutor` retry a transaction they opened outside
a Spring transaction scope of yours when it loses a conflict. In 0.34.0 that meant any `DataIntegrityViolationException`, because Spring translates MongoDB's write
conflict to it. That also matched a duplicate key and a validation failure, which no new transaction can get past, so
the unit of work ran 15 times on the blocking executor and 16 on the reactive one before the error reached the caller. The 0.35.0 budget is 240 attempts, so the same
predicate would have run it for two minutes.

0.35.0 retries a `TransientDataAccessException`, or any exception with the `TransientTransactionError` label anywhere
in its cause chain. MongoDB puts that label on a write conflict, and the driver's own `withTransaction` retries on it.
A duplicate key and a validation failure inside the transaction now run the unit of work once and reach the caller.
A commit that fails with the `UnknownTransactionCommitResult` label is not retried either, since the commit may have
gone through, even when the same error also has the `TransientTransactionError` label. The 0.34.0 predicate did not
retry it.

The two executor modules now depend on `mongodb-driver-core` as an optional dependency and look for the label only when
`com.mongodb.MongoException` is on the classpath. Without the driver you still get the executor, and it still retries a
`TransientDataAccessException`. You add nothing.

### Who is affected

Two cases changed. The first retried in 0.34.0 and doesn't now. A unit of work that writes outside the transaction, for example through a
`MongoTemplate` with `SessionSynchronization.NEVER`, can get a duplicate key that MongoDB does not label. Say it checks
whether a document exists, a rival inserts it, and the write then fails with the duplicate. The second run saw the
rival's document and skipped the write, so the command succeeded. In 0.35.0 it fails with the `DuplicateKeyException`
after the first run.

The second did not retry in 0.34.0 and does now. A commit that fails with the `TransientTransactionError` label reaches
the executor as a `TransactionSystemException` with a `MongoException` cause, which 0.34.0 did not match. The executor
now runs the unit of work again, up to three runs in all, which is safe when the transaction was rolled back, as that
label says it was. A failover and a transaction that outlives `transactionLifetimeLimitSeconds` fail the commit this way,
and a second run gets past both.
The case to watch is a unit of work that catches a duplicate key from a write inside the transaction and returns normally.
MongoDB has aborted the transaction by then, so the commit fails with the label and the executor runs the unit of work
three times, where 0.34.0 failed once. The third failure is a `TransactionSystemException` whose message says the commit
failed with `NoSuchTransaction` after 3 failed commits.

An executor you build with a retry of your own uses that retry as given, as before, so it has no cap on failed commits.
An executor built on a template or operator that opens no transaction has no commit to fail, so the cap never applies to it.

### What to do

Handle the duplicate in the unit of work only when its write is outside the transaction, and let a duplicate from a write inside the transaction reach the caller instead of catching it. Or make the write through a template that joins the transaction, so that a
rival's insert surfaces as a labelled conflict and is retried.

### In a Spring scope of yours with no transaction

In a Spring transaction scope of yours that has no transaction, such as a `TransactionTemplate` on
`PROPAGATION_SUPPORTS`, `SpringTransactionExecutor` no longer runs a unit of work again after it ran in your scope's
synchronization. The conflict reaches you, as it already did with `SpringReactiveTransactionExecutor`. A MongoDB session
that a read binds to your scope stays bound until your scope ends, so a second run would use the session the conflict
aborted. With a retry policy that isn't a `RetryStrategy.Retry`, the executor runs the unit of work once whenever your
scope is active. To get the retry back, retry around your scope, so the next attempt binds a new session.

## DCB snapshots resume from marker versions

`SnapshotDcbDeciderApplicationService`, `ReactiveSnapshotDcbDeciderApplicationService` and a `@Snapshot` view of a
`DcbSnapshotView` save a DCB snapshot at the marker versions of its boundary, and then read only the events appended
after them. In 0.34.0 they saved the position of the last event and lost an append that committed late below it
([#1230](https://github.com/johanhaleby/occurrent/issues/1230)). The reads they make are the ones
[DCB reads can resume from marker versions](#dcb-reads-can-resume-from-marker-versions) describes.

### What changes

- A decider executes with `DcbExecuteOptions.fromVersions(saved, position)`, or `withVersions()` when it has no snapshot,
  and saves at the versions and the last position its append reported. It saves only when `DcbApplicationService.isAppendConfirmed(..)` returns
  `true`. `GenericDcbApplicationService` asks the event store, and returns `false` when the store doesn't implement
  `DcbAppendConfirmation`.
- A `@Snapshot` DCB view reads the events after the saved versions on each matching event, and saves at the versions of
  that read. `everyNEvents` counts the events of that read.
- When the store refuses to read after the saved versions, for example because a marker was pruned, the decider and the
  view read the whole boundary from the initial state and save a new snapshot.
- They do the same when that read returns an event below the highest position folded into the snapshot. It committed
  late, and folding it last could give another state than a read in position order.
- When the store reported no versions, or didn't confirm the append, the snapshot isn't saved. The first skip for each
  reason logs a warning, and later ones log at debug.
- A boundary reports no versions until each tag of an item with tags has a marker and every marker of the boundary
  that exists has an epoch. A decider reads the whole boundary, an attempt whose read reported no versions saves nothing, and its append creates the missing markers
  and gives the others an epoch, so its next command can save. A `@Snapshot` view never appends, so it reads the whole
  boundary until other appends have created its tag markers and given every marker that exists an epoch. 0.34.0 saved at a position there.
- A `@Snapshot` view over `DcbCriteria.all()` keeps no snapshot and logs a warning at start, since a read of every event
  has no marker versions. A snapshot 0.34.0 saved for it stays in the store and stops changing, so delete it or give the
  view a boundary. `dcbSnapshotView { }` in Kotlin uses `DcbCriteria.all()` unless you set tags or criteria. A decider over
  `DcbCriteria.all()` saves no snapshot either, so every command reads every event of the store, and the first skip logs
  a warning.
- A custom key function on a decider should stay keyed on the criteria. If you widen the criteria and keep the key, and
  the marker keys stay the same, for example when you change only the types of an item with tags, the next execute
  resumes after the saved versions and doesn't read the older events the wider criteria now matches, and nothing reports
  it. A widening that changes the marker keys is refused, and the decider reads the whole boundary.
- Inside a transaction of yours a read reports no versions, so a decider that runs in one reads the whole
  boundary and saves no snapshot. This is a known limitation, tracked in
  [#1307](https://github.com/johanhaleby/occurrent/issues/1307).
- A DCB application service with synchronous subscriptions reads and decides inside its transaction executor, as in
  0.34.0. When the executor opens the transaction, the service tells the store through `DcbReadOptions` that its read
  is the first operation of that transaction, and a MongoDB store reports the marker versions, so a decider there saves
  snapshots. On a replica set the store reads them in that transaction. On a sharded cluster it reads them in a
  read-only transaction of its own, on a second session, and the decider's append still runs in the executor's
  transaction.
- On a Spring executor that opens no transaction, outside a Spring transaction scope of yours, a Spring MongoDB store
  on a replica set reads them in the session transaction its read binds. On a sharded cluster it reads them in a
  transaction of its own and then binds a session transaction. The decider's append joins the bound transaction, so a
  failing handler undoes the append.
- In a Spring scope of yours with no transaction, on an executor that opens none, the service doesn't mark the read,
  so with no session bound for the store's database factory yet, a decider there reads in a transaction of the
  store's own, and its append runs in one too, which the store retries on a conflict and which doesn't
  join your scope, so a failing handler doesn't undo it.
- In a Spring scope of yours with no transaction and a session already bound there, a read that asks for marker
  versions, such as a snapshot decider's, reads in a transaction of the store's own until the store writes in that
  session, with an append for example. After that it reads in that session and gets no versions, and a read after
  marker versions is refused there. The store doesn't see writes to event or marker documents that go through your
  template in that session, so it relies on there being none.
- A Spring MongoDB store no longer retries a DCB append or a stream write in a session bound to the synchronization. A
  conflict fails it at once, as in your transaction, instead of a retry in the transaction the conflict aborted.
- `DcbReadOptions.confirmingAppendBeforeSaving()` and `asFirstOperationOfTransaction()` say something about the caller
  that the store can't check. Set them on a read of your own only when you keep the contract their javadoc states.
- In a transaction you own, on a blocking service, an exception from your domain function no longer marks that
  transaction rollback-only when the executor joins it and its `isTransactional()` answers `true` there.

### Stored snapshots

- `Snapshot` gains two components, `Optional<DcbMarkerVersions> markerVersions` and `long highestFoldedPosition`. The
  three-argument constructor stays and sets them to empty and 0, and `Snapshot.atMarkerVersions(..)` creates a DCB
  snapshot, whose `version` is 0.
- `SpringMongoSnapshotStore` and `ReactiveSpringMongoSnapshotStore` store a DCB snapshot with a `markerVersions` document,
  which holds the criteria the versions were read with and their entries, a `highestFoldedPosition` field and no
  `version` field. A stream snapshot is stored as before.
- A DCB snapshot that 0.34.0 saved at a position is never used. After the upgrade an execute or delivery reads the whole
  boundary until one can save over it, so nothing needs migrating. On a boundary whose markers 0.34.0 wrote, a decider's
  append gives them an epoch, and its next command can save.
- A 0.34.0 node that reads a snapshot 0.35.0 saved, during a rolling upgrade or after a rollback, finds no `version`. It
  reads the whole boundary and saves a snapshot at a position, which 0.35.0 then doesn't use.
- A snapshot store of your own has to persist `Snapshot.markerVersions()` and `Snapshot.highestFoldedPosition()`. If it
  drops the versions, every execute and delivery reads the whole boundary. If it loads a lower position than it was
  given, a resumed state can differ from a read in position order.

### What to do

- If you have a `DcbApplicationService` of your own that wraps another one, override `isAppendConfirmed(..)` and
  delegate it. Without that the deciders save no snapshot. Pass the domain function on as it is, and to that one service
  only, since a decider knows a refusal of its own read by that function. If you wrap it, a refused read after a conflict
  reaches the caller instead of reading in full. If you give it to a second service as well, a refused read there can
  run the command again.
- Replace `DcbExecuteOptions.fromPosition(..)`, which is deprecated for removal, with `fromVersions(..)`. Save the
  `DcbAppendResult.markerVersions()` and `lastSequencePosition()` of an execute with `withVersions()` and pass both on
  the next one.
- `DomainEventQueries.afterPosition(..)` is deprecated, since a position isn't a safe place to resume from on MongoDB.
  To process every event, resume a catch-up subscription from the checkpoint it stores.
- A record pattern over `Snapshot` with three bindings stops compiling. `UpgradeToOccurrent_0_35` adds
  `var markerVersions, var highestFoldedPosition`.
- A `SnapshotPolicy` of your own that reads `SnapshotDecision.newVersion()` gets 0 from a DCB decider, where 0.34.0 gave
  it the position of the append. Use `eventsSinceSnapshot()`.

## A failure after the write doesn't run the command again

With `noTransaction()` and no transaction of yours, a synchronous subscription runs after the write has committed. In 0.34.0, a handler that threw what
the application service's retry strategy retries on made the service read, decide and write again. By default that's
`WriteConditionNotFulfilledException` or `DcbAppendConditionNotFulfilledException`, so a handler that failed once stored the
events twice and `execute` returned normally. A retry strategy that matches `RuntimeException` did the same for any handler
failure and for a failed re-read of the written events. It applies to the stream and the DCB `GenericApplicationService`,
blocking and reactive.

### Who is affected

You use synchronous subscriptions and the attempt doesn't open a transaction. That's `noTransaction()`, the default, an
executor of your own that overrides neither `isTransactional()` nor `inTransactionTellingIfOpened`, or that answers a fixed
`true`, a Spring executor on `PROPAGATION_NOT_SUPPORTED`, `PROPAGATION_SUPPORTS` or `PROPAGATION_NEVER`, and an executor that
joins a transaction already open, whether yours or an outer service's. A Spring executor that opens its own transaction
under yours, on `PROPAGATION_REQUIRES_NEW` or on another transaction manager, isn't affected. A service without synchronous
subscriptions behaves as before.

### What changes

- `execute` fails, and the service's retry strategy doesn't run the command again. On the reactive stack the caller
  gets the original failure. On the blocking stack a strategy made by the factory methods of `RetryStrategy` still
  gives the failure to its `onError` listener and throws it as its `mapError` maps it, as for a failure its predicate
  doesn't match. A strategy of your own that ignores the shutdown predicate gets an empty attempt from any later run,
  before it reads or writes. When that strategy returns, the failure is thrown, and when it throws, the caller gets
  what it throws.
- The `sideEffect` doesn't run.
- The retry strategy can still run the command again for a failure of the write itself, and for any failure when the
  attempt opened a transaction. The
  service asks through `inTransactionTellingIfOpened`, a new default method on `TransactionExecutor` and
  `ReactiveTransactionExecutor`. The Spring executors answer from the transaction status, and the default infers it from
  `isTransactional()` answering `false` before the executor and `true` inside it. The service can't see whether the store
  joined, so a store that doesn't join keeps the first write and the retry writes again. The native MongoDB store under
  `SpringTransactionExecutor` does that.
- The service asks `isTransactional()` outside the executor too. An executor whose answer fails when no transaction is open
  makes an `execute` with synchronous subscriptions fail before the write.
- An executor that opens a transaction and overrides neither `isTransactional()`, which answers `false` by default, nor
  `inTransactionTellingIfOpened` still sees an exception pass through and can roll back, but the command no longer runs again. A rollback rule keyed on the
  handler's exception type sees a different exception now.
- `NativeMongoTransactionExecutor.isTransactional()` answers whether the session bound to the thread has a transaction in
  force, where it used to answer `true` always.

### What to do

- If you catch nothing around `execute` because a retry used to hide a handler's failure, handle it now. What's stored
  by then depends on your executor, its propagation and the store, so read it back before you run the command again.
  With `noTransaction()` and no transaction of yours the events are stored. With a Spring executor over the Spring
  MongoDB stores a write to a stream often rolled back, even on `PROPAGATION_NOT_SUPPORTED`, `PROPAGATION_SUPPORTS` or
  `PROPAGATION_NEVER`, and there a retry that used to work is gone. When `execute` runs outside every Spring transaction
  scope of yours, a DCB append on `PROPAGATION_NOT_SUPPORTED` rolls back as a write to a stream does, and a snapshot
  decider's does too. In a Spring scope of yours on `PROPAGATION_SUPPORTS` or `PROPAGATION_NOT_SUPPORTED`, which opens
  no transaction, the append of a plain `execute` rolls back too when you don't catch the failure inside that scope.
  [ADR 165](../architecture/decisions/0165-a-failure-after-the-write-is-retried-only-in-a-transaction-the-attempt-opened.md) has a table of the cases I ran.
- If your executor opens a transaction, override `isTransactional()` so the retry stays. Answer for the moment of the call,
  so `false` until the transaction is open. An executor that answers a fixed `true` counts as joining one. If it can open
  one with another already open, override `inTransactionTellingIfOpened` too, since the default counts that as joining.
- If a retry predicate was how a handler's work got done again, retry inside the handler, or use a transaction so the
  write and the handler commit together.
- If a handler on a service with no transaction writes to a stream through a service with a Spring executor on one of
  those three propagations, over a Spring MongoDB store, that handler can lose its reaction. The first command's events
  are stored, the handler's write rolls back, nothing runs the handler's command again, and a synchronous subscription
  has no replay. Use an executor that opens a transaction on the handler's service, which keeps the retry, or retry
  inside the handler.

## A handler failure in a joined transaction doesn't stop the other handlers

In 0.34.0 a synchronous dispatch stopped at the first handler that threw whenever the transaction executor reported a
transaction, including one it had only joined. With `NativeMongoTransactionExecutor` or `SpringReactiveTransactionExecutor`
inside a transaction of yours, a caller that caught the failure and committed kept the events, and the handlers behind the
failing one never got them. It applies to the stream and the DCB `GenericApplicationService`, blocking and reactive.

### Who is affected

You use synchronous subscriptions, and `execute` runs in a transaction the executor joins instead of opening its own:

- `NativeMongoTransactionExecutor` with a session already bound to the thread, yours or an outer service's.
- `SpringReactiveTransactionExecutor` in a transaction of yours, on a propagation that joins it such as `PROPAGATION_REQUIRED`.
- An executor of your own that answers `true` from `isTransactional()` before it opens its transaction, for example one
  that answers a fixed `true`. The default `inTransactionTellingIfOpened(..)` then reports every transaction as joined,
  also one the executor opened itself.

`SpringTransactionExecutor` isn't affected unless its transaction manager has `setGlobalRollbackOnParticipationFailure(false)`
or isn't an `AbstractPlatformTransactionManager`.

### What changes

- In a transaction the attempt joined, every handler gets the event and the failures are reported together, unless the
  executor's `rollsBackAJoinedTransactionOnFailure()` answers `true`. It's a new default method on `TransactionExecutor`
  and `ReactiveTransactionExecutor`, and it answers `false`.
- `SpringTransactionExecutor` answers `true` when its transaction manager is an `AbstractPlatformTransactionManager`
  that isn't set with `setGlobalRollbackOnParticipationFailure(false)`, and `false` for any other manager.
- In a transaction the attempt opened, the dispatch still stops at the first failure.

### What to do

- If your executor opens its own transaction but answers `true` from `isTransactional()` before it does, override
  `inTransactionTellingIfOpened(..)` to tell the action whether this call opened the transaction. The dispatch then stops
  at the first failure in a transaction it opened, and a failure after the write reaches the retry strategy.
- If your executor joins a transaction that a failure marks rollback-only, so the caller can't commit it, override
  `rollsBackAJoinedTransactionOnFailure()` to return `true`. The dispatch then stops at the first failure as it did in
  0.34.0, and the handlers behind it don't do work that the rollback discards.
- Otherwise keep the default. If the transaction rolls back after all, the handlers behind the failing one did work that's
  discarded, and a side effect outside the transaction, an HTTP call say, still happened.

## A read by position makes no promise about resuming

`readInPositionOrder(..)` on `PositionOrderedReader` and `DomainEventQueries` is a range query. It returns the events in
the range it can see when it runs. On MongoDB an append takes its position before its transaction commits, so
an event can reserve a position below the one you kept and commit after you read it, and a read after your position
never returns it. See [#1297](https://github.com/johanhaleby/occurrent/issues/1297).

### Who is affected

A loop that keeps the last position it read, or the value of `currentPosition()`, and reads after it the next time
round. It compiles and runs on 0.35.0 as it did on 0.34, and it can skip an event the same way:

```java
try (Stream<DomainEvent> events = domainEventQueries.afterPosition(lastPosition)) {
    events.forEach(this::handle);
}
```

`DomainEventQueries.afterPosition(..)` gives you a deprecation warning and nothing more. The same loop written with
`readInPositionOrder(filter, PositionRange.afterPosition(lastPosition))` gives you no warning at all. The store can't
tell where a position came from, so it can't refuse the read the way a catch-up refuses a start after a position.

A read that doesn't continue from an earlier one, such as a report over a range, isn't affected.

### What to do

Replace the loop with a catch-up subscription and resume from the checkpoint it stores, as
[A replayed event holds the checkpoint to resume from](#a-replayed-event-holds-the-checkpoint-to-resume-from) describes.
A read model the loop built can already be missing events. Follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
Keep `readInPositionOrder(filter, PositionRange.afterPosition(p))` for range reads.

## A catch-up needs the event store itself

A catch-up subscription reads the point where its live subscription takes over, and every event it replays, through
the event store, which on MongoDB runs those reads in one session. An event that commits late, below a position the
replay already read, is then replayed or delivered live, and not skipped. [ADR 155](../architecture/decisions/0155-a-catch-up-reads-its-live-start-from-the-event-store-and-refuses-to-resume-where-it-could-skip-an-event.md#the-event-store-reads-the-live-start-and-every-replay-read-in-one-session)
has the reasons. Only the event store itself can do that, so the catch-up checks what it was given when you construct
it.

### Who is affected

The four catch-up subscription models and what they check:

| Model | Checks |
| --- | --- |
| `StreamCatchupSubscriptionModel` | the `EventStoreQueries` |
| `DcbCatchupSubscriptionModel` | the `DcbEventStore` |
| `ReactorStreamCatchupSubscriptionModel` | the `PositionOrderedReader` |
| `ReactorDcbCatchupSubscriptionModel` | the `DcbEventStore` |

`MongoEventStore`, `SpringMongoEventStore` and `InMemoryEventStore` pass the two blocking checks, and
`ReactorMongoEventStore` passes the two reactor ones. A class that wraps one of them, a mock, and your own implementation of the interface do not, and the constructor throws an
`IllegalArgumentException` naming `CatchupReads` or `DcbCatchupReads`.

Both Spring Boot starters run a subscription through a catch-up by default, and build the catch-up over the event store
bean in the context. A context whose bean is such a class fails at startup with the same exception.

### What to do

Hand the catch-up the event store itself. Put a decorator around the subscription model, or around the code the
subscription calls, and no longer around the event store the catch-up reads. In a test, run the catch-up over
`InMemoryEventStore` or a MongoDB event store instead of a mock.

`CatchupReads` and `DcbCatchupReads` are in packages named `internal`. They are public only because the stores and the
catch-ups live in different modules, and they can change in any release, so implementing them yourself is not supported.

## A catch-up keeps its live start in the checkpoints it stores

A catch-up subscription reads its live start, the point where its live subscription takes over, before it replays,
and goes live from it once the replay is done. An event that commits while the replay runs, below what the replay
already read, is then delivered live. A catch-up that runs without the live delegate now does that too, and when it
restarts in the middle of its replay, it goes live from the live start its earlier run stored.

### What changes

The checkpoint a replay stores holds the live start in a new form when the catch-up runs without the live delegate, or
when the replay started after position 0 or after the beginning of time:

| Replay | Stored as |
| --- | --- |
| By position | `position:<position>;v:2;origin:<position>;replayTo:<position>;liveFrom:<live start>` |
| By time | `position:time;v:2;at:<time>;origin:<time>;liveFrom:<live start>` |

A blocking stream catch-up with checkpoint storage stores the time form too when a `resumeSubscription(id, startAt)` at
a time after the beginning, without a live start, stores that time. The present position is then the live start. In
0.34.0 such a resume stored nothing.
[A resume at a position through a `DurableSubscriptionModel` stores the checkpoint](#a-resume-at-a-position-through-a-durablesubscriptionmodel-stores-the-checkpoint)
and [When a catch-up loses its live start on every replay](#when-a-catch-up-loses-its-live-start-on-every-replay) say
when a resume stores a position.

The other checkpoints a catch-up stores keep the form they had in 0.34.

A catch-up runs without the live delegate when the model it wraps answers `null` to its start. Under the Spring Boot
starter that is the case for `resumeBehavior = SAME_AS_START_AT`, where `DurableSubscriptionModel` and
`CompetingConsumerSubscriptionModel` answer `null`. Such a catch-up now hands the innermost subscription model, the
MongoDB one, the live start, and stores nothing when it goes live. It fails with an `IllegalStateException` when neither
the event store nor the subscription model reports a live start.

### Rolling upgrades and rolling back

0.34 refuses a checkpoint in the new form. It throws when it reads one and writes nothing, so nothing is lost, but the
subscription doesn't start on that node. During a rolling upgrade, a 0.34 node that resumes a subscription a 0.35 node
stored in the new form fails to start it until it runs 0.35 too.

If a subscription relies on a checkpoint that starts with `position:` and has `;v:2;` after its first value,
keep it on 0.35 and leave the checkpoint in place. Check the
[replay history prerequisite](../runbooks/mongodb-subscription-refused-rewind.md#recovery-prerequisites) before stopping a process for rollback.

### When a catch-up loses its live start on every replay

After its replay, a catch-up checks that its live start is still in the change stream history. When it isn't, and the
replay started at position 0 or at the beginning of time, the catch-up replays again with a new live start, up to three
times. A replay that started later is refused the first time, as
[A catch-up refuses a start that could skip an event committed below it](#a-catch-up-refuses-a-start-that-could-skip-an-event-committed-below-it)
describes. When it loses the live start after each of those
replays too, it fails with `CatchupCannotResumeException`, an `IllegalStateException`, and the message names the longest
replay, from reading its live start to checking it. Size the change stream history to reach back at least that far. On
MongoDB that is the oplog, which you can keep for a minimum time with the `oplogMinRetentionHours` setting.

A blocking catch-up and a named reactor catch-up then hold the subscription paused and log the failure once at error
level, and the `Flux` of an unnamed reactor catch-up fails with the exception. In 0.34.0 a blocking subscription ended
when its subscribe started the replay, and the replay ran again after a backoff when a resume started it. A named
reactor subscription ended and freed its id unless a takeover started the replay. `waitUntilStarted()` fails with the
exception, and a subscribe of the same id on that model throws `DuplicateSubscriptionIdException` while the id stays
registered. Resuming the subscription replays again from the beginning, and so does `start(true)`. Over a
`CompetingConsumerSubscriptionModel` around a blocking catch-up the node gives up the lease and stops competing for it
until you resume the subscription.

A replay that started later and loses its live start is held paused the same way. A replay again from its start would
skip events, so `resumeSubscription(id)` throws `CatchupCannotResumeException`, and so does `start(true)` on the
blocking stack. A reactor `start(true)` keeps it held paused and replays nothing.

For a read model that needs to be rebuilt after either refusal, see the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

On a blocking catch-up subscription model you call directly, `resumeSubscription(id, startAt)` at a position the change
stream history still reaches resumes it. With checkpoint storage that position replaces the one the catch-up stored
when a restart starts from it, so a resume after a later pause doesn't replay from where the lost replay got to. On
the instance whose `subscribe(..)` started the held replay, a position a restart starts from is stored over whatever
was stored, a resume token another instance stored too, and also when nothing was.

A pause during a replay that `subscribe(..)` started holds that replay at once. A `resumeSubscription(id, startAt)`
then subscribes the catch-up at `startAt` in place of the held replay, and stores that position as above.

A resume token or another checkpoint the MongoDB model restarts at is stored as given, and so is a checkpoint the
catch-up replays from with a live start or at the beginning. A time after the beginning that a stream catch-up replays
from without a live start is stored with the present position as its live start, in the new form, which 0.34 refuses.
A DCB catch-up replays only from a position and the MongoDB model doesn't restart at a time, so on a DCB catch-up a
resume at a time stores nothing. A `GlobalCheckpoint` above 0 without a live start, and a checkpoint the MongoDB model
doesn't restart at, store nothing, so what is stored stays. A resume that needs the present position to store, such as
one at `StartAt.now()`, throws `IllegalStateException` and stores nothing when neither the event store nor the MongoDB
model answers one.

A `CompetingConsumerSubscriptionModel`, which the blocking Spring Boot starter puts around its catch-up, can't resume a
subscription at a position, and its `cancelSubscription(id)` acts only on the instance you call it on. With checkpoint
storage every instance that gets the lease refuses the same stored checkpoint.

A DCB catch-up and the reactor catch-ups replay only by position, and throw the same exception when you start them from
a time replay's checkpoint in the new form.

## A replayed event holds the checkpoint to resume from

`StreamCatchupSubscriptionModel` and `DcbCatchupSubscriptionModel` now deliver each event they replay as a
`CheckpointAwareCloudEvent`, holding the checkpoint the catch-up stores after it. The live subscription and the reactor
catch-ups already delivered their events that way. An application that keeps its own state can store the checkpoint
with that state, in the same transaction, and resume from it. The state and the point the subscription resumes from
then never disagree. See [#1297](https://github.com/johanhaleby/occurrent/issues/1297).

### Who is affected

An action or a converter that compares a replayed event with the `CloudEvent` that was written, or checks its class. A
`CheckpointAwareCloudEvent` equals only another one with the same checkpoint, so such a comparison now fails. Compare
`getOriginalCloudEvent()` instead. `EventMetadata` equality doesn't include the checkpoint, so the metadata of an event from
the replay and of the same event from live compare equal.

### Resuming from a checkpoint you store

Read the checkpoint where your handler gets the event:

| Handler | Read the checkpoint with |
| --- | --- |
| The DCB DSL, blocking and reactor | `DcbEventMetadata.checkpoint()` |
| The Kotlin stream DSL, a `@Subscription` method with an `EventMetadata` parameter, a `@Projection` view | `EventMetadata.getCheckpoint()` |
| An action that takes the `CloudEvent` | `EventMetadata.from(cloudEvent).getCheckpoint()` |

Each returns an empty `Optional` for an event delivered with no checkpoint. Store the string with your state, in the
same transaction, and start the subscription from it again with
`StartAt.checkpoint(new StringBasedCheckpoint(checkpoint))`, or `DcbStartAt.checkpoint(checkpoint)` for a DCB
subscription.

From the checkpoint of a live event, or of an event that a catch-up replays by position, the subscription resumes
after that event. A catch-up that replays by time resumes at the event's time instead, so it delivers the events with
that time again, that event included. An event without a time holds the checkpoint of the event before it, and resumes
where that one does. When its `catchupPhaseSortBy` doesn't start with the time ascending, an event from its first read
resumes the whole replay from where it started.

To rebuild a read model, follow the [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

The checkpoint of a replayed event means something only to a catch-up subscription. A MongoDB subscription model with
no catch-up wrapping it refuses that checkpoint, in a `StartAt` that names it or as a position a `StartAt.dynamic(..)`
returns before its change stream has opened, as
[A MongoDB subscription model refuses a catch-up's checkpoint](#a-mongodb-subscription-model-refuses-a-catch-ups-checkpoint)
describes.

The checkpoint of a live event holds a change stream resume token, so a restart from it needs the change stream
history to still reach back to it. On MongoDB that is the oplog. Once it no longer does, a catch-up subscription
doesn't restart the subscription from the present, as
[A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now)
describes. For the blocking MongoDB models used on their own, see
[history-loss recovery](#a-mongodb-subscription-whose-history-is-lost-is-refused-when-restarts-are-off).

### Under a competing consumer

`CompetingConsumerSubscriptionModel` hands your start to the model it wraps when the node first gets the lease, not
when you subscribe. A `StartAt.checkpoint(..)` you build when you subscribe is as old as the node's start, so a node
that takes over an hour later delivers that hour's events again. Read the checkpoint when the node takes over instead:

```java
competingConsumerSubscriptionModel.subscribe("my-read-model", filter, StartAt.dynamic(context -> {
    String checkpoint = myStore.checkpoint();
    return checkpoint == null ? StartAt.subscriptionModelDefault() : StartAt.checkpoint(new StringBasedCheckpoint(checkpoint));
}), action);
```

Return a start of your own, such as `StartAt.subscriptionModelDefault()`, while your store holds no checkpoint yet,
since `StringBasedCheckpoint` refuses `null`.

When a node gets the lease back after losing it, the model it wraps tries to resume from where that node last ran.
Events can be delivered again. If the checkpoint has expired, see
[history-loss recovery](#a-mongodb-subscription-whose-history-is-lost-is-refused-when-restarts-are-off).

### Spring Boot

Declare a `SubscriptionResumePoints` bean, and Spring Boot asks it where each `@Subscription`, `@StreamSubscription`,
`@DcbSubscription`, `@Projection`, `@Saga` and `@Snapshot` subscription resumes, whatever start position the
annotation gives, `NOW` and `DEFAULT` included:

```java
@Bean
SubscriptionResumePoints subscriptionResumePoints(MyReadModelRepository repository) {
    return subscriptionId -> repository.findCheckpoint(subscriptionId).orElse(null);
}
```

A non-null answer is the checkpoint the subscription resumes from, ahead of the one Spring Boot's `CheckpointStorage`
holds. When that stored checkpoint is newer than the answer, the events between the two are delivered again. `null`
starts the subscription from the annotation's start, as it starts without the bean. Spring Boot reads the bean each time
a subscription model reads the start, also when a node of a competing consumer takes over, and can ask more than once
for one start, so return the same answer each time.

With `resumeBehavior = SAME_AS_START_AT` on a start that replays, `BEGINNING` or an explicit position, the answer only
moves where the subscription starts. The subscription keeps no checkpoint in `CheckpointStorage` once it is live, and on
the blocking starter the competing consumer model doesn't compete for it. A catch-up that stores checkpoints during its
replay still does, and deletes the last one when the replay goes live. On the blocking starter the same goes for `NOW`.
On the reactive starter a `NOW` subscription stores a checkpoint after each event, and doesn't read it on its next
start.

Spring Boot decides from the annotation, not from the answer, whether application startup waits for the subscription.
When `occurrent.subscription.mode` is `manual`, nothing waits. Otherwise, under the default `startupMode`, a subscription whose annotation starts at `NOW` or `DEFAULT` waits, also when the
answer makes it replay. One whose annotation replays, from the beginning, a position or a time, starts in the
background, also when the answer makes it go live. Set `startupMode` on the annotation to choose.

### An exhaustive `switch` over `DcbStartAt`

`DcbStartAt.checkpoint(..)` returns the new `DcbStartAt.AtCheckpoint`. `DcbStartAt` is sealed, so a `switch` over it
that lists every case and has no `default` no longer compiles. Add a case for `DcbStartAt.AtCheckpoint`.

### Why there is no recipe

What the new case should do depends on what the `switch` does with the others, so there is nothing for
`UpgradeToOccurrent_0_35` to write into it.

## A catch-up over both a stream and a DCB model refuses a position start without a filter

The blocking `CatchupSubscriptionModel` and `ReactorCatchupSubscriptionModel` hold a stream and a DCB catch-up when you
use both, as the Spring Boot starters do. They route a subscription with no filter by its start. A time or beginning
start goes to the stream catch-up, and a position checkpoint went to the DCB one, so a stream subscription restored from
its own checkpoint replayed only DCB events and skipped its stream events. Both models now throw an
`IllegalArgumentException` before they subscribe anything.

### Who is affected

Code that subscribes with no filter, or with a `null` one, at a position checkpoint over a model that holds both
catch-ups. That includes `subscribe(subscriptionId, startAt, action)`, which passes no filter, and the broker
`CloudEventForwarder.forward(subscriptionId, startAt)` and `DomainEventForwarder.forward(subscriptionId, startAt)`. The
DSLs and the Spring Boot annotations pass a filter, and a time start, a beginning start and a model with only one
catch-up are not affected.

Under a `CompetingConsumerSubscriptionModel`, `subscribe` throws when the node gets the lease straight away or the
competing consumer model is stopped. A node that gets the lease later logs a warning, gives the lease back, and fails the
same way every time it gets the lease.

### What to do

Pass a `StreamSubscriptionFilter` for stream events, a `DcbSubscriptionFilter` for DCB events, or an
`AgnosticSubscriptionFilter` for both. For a broker forwarder, use the `forward` overload that takes a filter.

## A catch-up refuses a start that could skip an event committed below it

On MongoDB an append takes its position before its transaction commits, so an event can commit below a position a
reader has already read past. A catch-up that went live from a live start read before that position still delivers
such an event, from the change stream. A catch-up started after a position with no such live start never delivers it.
A catch-up now refuses every start that could skip an event that way, before it delivers or stores anything, and fails
with `CatchupCannotResumeException`. A replay that loses its live start fails with the same exception, but only after
its handler has received the events the replay delivered, in this run or before a restart, and after any checkpoint
storage it uses has kept the progress. So the exception doesn't mean that nothing reached the handler. See
[#1230](https://github.com/johanhaleby/occurrent/issues/1230).

### Who is affected

| Start | 0.34 | 0.35 |
| --- | --- | --- |
| `startAtGlobalPosition` on `@Subscription`, `@Projection`, `@Saga` or `@Snapshot`, or `startAtDcbPosition` on `@DcbSubscription`, above 0 | Replays after the position | Refused |
| `DcbStartAt.afterPosition(n)` or `StartAt.checkpoint(GlobalCheckpoint.of(n))`, with `n` above 0 | Replays after `n` | Refused |
| A stored `position:<n>` checkpoint that holds no live start, with `n` above 0 | Resumes after `n` | Refused |
| A time checkpoint, `TimeBasedCheckpoint`, that a blocking catch-up resumes from and that holds no live start | Resumes from the time and logs a warning | Refused |
| A replay whose live start the change stream history no longer reaches, when it started above position 0 or after the beginning of time | Replays again from where it started, with a live start read then, up to three times | Refused the first time |

The table's last row also covers a catch-up from a specific time, `StartAt.checkpoint(TimeBasedCheckpoint)` or a time
start in Spring Boot. When its replay outlasts the change stream history, it now fails at once instead of replaying
again.

The same applies to a checkpoint 0.34 stored in the middle of a replay that started above position 0. When the
application is down for the upgrade for so long that the change stream history no longer reaches back to the live start
in that checkpoint, 0.35 refuses it. A blocking catch-up refuses it in `subscribe(..)`, before it replays anything, so
in Spring Boot with `startupMode` unset the application doesn't start, as when a stored resume token is gone. With
`startupMode = BACKGROUND`, or on a competing-consumer node that gets the lease later, the catch-up holds the
subscription paused at that live start instead.

A start at position 0, `StartPosition.BEGINNING`, `DcbStartAt.beginning()` or the beginning of time is not refused. A
replay from there whose live start is lost still replays again, as
[When a catch-up loses its live start on every replay](#when-a-catch-up-loses-its-live-start-on-every-replay)
describes.

On an event store that writes no positions, a blocking stream catch-up throws `UnsupportedStartAtException` instead for
`StartAt.checkpoint(GlobalCheckpoint.of(n))`, `startAtGlobalPosition` or a stored `position:<n>`, with `n` above 0, and
for a stored one also when it holds a live start. Over such a store none of them replayed from 0.30.0 to 0.34.0. They
went live at the present, as
[A stream catch-up over an event store without positions replays from position 0](#a-stream-catch-up-over-an-event-store-without-positions-replays-from-position-0)
describes.

The blocking catch-up throws `CatchupCannotResumeException` from `subscribe(..)` or from `waitUntilStarted()`. A replay
that loses its live start is held paused, whether a subscribe, a resume or a takeover started it, as
[When a catch-up loses its live start on every replay](#when-a-catch-up-loses-its-live-start-on-every-replay)
describes. The reactor catch-up fails its `Flux` with it, except that a named reactor catch-up whose replay loses its
live start holds the subscription paused the same way. The message names the subscription and what to do.

### What to do

To rebuild a read model after the refusal, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
For a refused replay whose live start was lost, size the change stream history to reach back across the replay.
On MongoDB that is the oplog.

`startAtGlobalPosition`, `startAtDcbPosition` and `DcbStartAt.afterPosition(long)` are deprecated for removal, since
every value above 0 is refused. Use `StartPosition.BEGINNING` or `DcbStartAt.beginning()` instead of 0.

## A stream catch-up over an event store without positions replays from position 0

A blocking `StreamCatchupSubscriptionModel` over an event store that writes no positions handed
`StartAt.checkpoint(GlobalCheckpoint.of(n))` to the subscription model it wraps, without a replay. The MongoDB
subscription model opened the change stream at the present for it, and skipped every event before it with no error.
Every release from 0.30.0 to 0.34.0 did that. Position 0 now replays from the beginning of time and then goes live. A
position above 0, whether passed, from `startAtGlobalPosition`, or read from the stored checkpoint, throws
`UnsupportedStartAtException` from `subscribe(..)`, since the store has no position to replay after.

### Who is affected

A Spring Boot application on the blocking MongoDB starter with `startAt = StartPosition.BEGINNING` or
`startAtGlobalPosition = 0` on `@Subscription`, `@Projection`, `@Saga` or `@Snapshot`, which Spring Boot starts at
position 0, over an event store that writes no stream positions. A store writes none when
`occurrent.event-store.stream.position` is `false`. It also writes none when stream position is on only by default and
the store started against a collection that already held events without a `position`, since it then turns stream
position off for itself and logs how to turn it on. On any release from 0.30.0 to 0.34.0 such a subscription got none
of the history, only the events written after it started. On 0.30.0 that is `@Subscription` alone, since `@Projection`,
`@Saga` and `@Snapshot` arrived in 0.31.0. An application that upgrades straight from 0.30, 0.31, 0.32 or 0.33 is
affected in the same way.

The same goes for code that starts a blocking stream catch-up at `StartAt.checkpoint(GlobalCheckpoint.of(n))` over such
a store. A DCB event store always writes positions.

### What to do

With `resumeBehavior = SAME_AS_START_AT` and no `SubscriptionResumePoints` answer, the subscription replays from
its configured start on restart. With the default `resumeBehavior`, it can resume from its saved checkpoint and still
miss its earlier history. To rebuild the read model from the full history, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

For a new subscription in your own code, use `StartAtTime.beginningOfTime()` for a full replay.

## A MongoDB subscription model refuses a catch-up's checkpoint

`NativeMongoSubscriptionModel`, `SpringMongoSubscriptionModel` and `ReactorMongoSubscriptionModel` opened the change
stream at the present when you subscribed at a `GlobalCheckpoint` or a `CatchupTimeCheckpoint`, the checkpoints a
catch-up stores, and skipped every event before it with no error. Their `subscribe(..)` now throws an
`UnsupportedStartAtException`, and the reactor model's unnamed `subscribe(..)` fails its `Flux` with it. See
[#1336](https://github.com/johanhaleby/occurrent/issues/1336).

A `StartAt.dynamic(..)` whose function returns one of these checkpoints opened the change stream at the present too,
in 0.34.0 and before. `DcbStartAt.dynamic(..)` returning `DcbStartAt.beginning()` is one. The models now refuse that
as well. They call the function only as the change stream opens, so `subscribe(..)` returns, and the subscription then
stops with the `UnsupportedStartAtException` instead of delivering events. `waitUntilStarted(..)` throws it on the
blocking models, which also log it at `ERROR`, and `waitUntilStarted()` fails with it on the reactor model, except on
the handle `subscribe(..)` returns while the model is stopped, which never completes. A reactor handle that has answered
that it started keeps that answer. It answers once the change stream is subscribed to, so a refusal on a retry after a
failed opening stops the subscription and is only logged at `ERROR`. On a subscription that reads through the
driver's cursor, a resume straight after the handle answered can be refused too, when the function returns one of these
checkpoints, since the cursor may not have opened. The handle that resume returns fails with it. See
[#1371](https://github.com/johanhaleby/occurrent/issues/1371).

The function is checked until a change stream of the subscription has opened. On the blocking models that means a run
has reported its cursor open, so an answer from an opening that a pause or a failure stopped doesn't end the check. The
reactor model counts a driver cursor that opened for a subscription with an id. A reactor `subscribe(..)` without an id,
and a subscription with an id when the model can't read through the driver's cursor, count the first document the
change stream reads instead.

Once a change stream has opened, the model opens it again at the same position and doesn't call the function again.
That covers a pause and a resume, an action that throws, and a failure reading the change stream before the first
event. A reactor subscription that counts the first document takes the position the function answered when its `Flux`
was subscribed to. It gives that position back to the function only when the change stream fails before it reads a
document with error code 9, 280 or 286, the codes the server rejects a start position with. That holds also when a
pause or another failure opened the change stream again at that position first. After a 9 or a 280 the model opens the
change stream again, and that opening calls the function again. When the function returns a resume token and the model still remembers
the refusal, the stream opens at the time inside the token. See [a resume token MongoDB can't find](#a-resume-token-that-mongodb-cant-find-reopens-at-its-time). After a 286 a subscription with an id first asks the
listeners added with `addHistoryLossListener`, with the checkpoint the change stream opened at. One of them can take the
subscription over. When one throws, the model logs it and opens the change stream again after its backoff, which calls
the function again and asks the listeners again if the history is still lost. Otherwise, with
`restartSubscriptionsOnChangeStreamHistoryLost(true)` the model restarts the subscription at the present without
calling the function, and with the default the subscription fails. A `Flux` from `subscribeFailingOnHistoryLoss`
fails with a `HistoryLostException` that names that checkpoint, whatever the configuration. In 0.34.0 the models could call the function again at an opening
before the first event, and a catch-up's checkpoint from
that later call opened at the present and skipped the events written in between.

Two cases still lose events, as they did in 0.34.0:

- An operation time ahead of the server's clock as the function's answer. The server opens the change stream at it, and
  the events written before that time aren't delivered.
- A position the server rejects only after an event is written, such as a resume token of another collection, on a
  reactor subscription that counts the first document. The model calls the function again, and an answer that comes
  after that event skips it.

### Who is affected

Code that subscribes a MongoDB subscription model directly at a checkpoint a catch-up stored, or delivered with a
replayed event, in a `StartAt` that names it or from a dynamic start that returns it. A
resume at such a checkpoint, `resumeSubscription(subscriptionId, startAt)`, isn't refused. The models go on from the
position the subscription has read to, for such a checkpoint and each time a dynamic position returns one. In 0.34.0
the reactor model opened at the moment of the resume instead, and skipped what was written while the subscription was
paused.

The function `subscribe(..)` was given is another matter. When no change stream has opened yet, a resume can still ask
that function, and it's refused when the function returns one of these checkpoints. That includes
`resumeSubscription(subscriptionId, startAt)` at such a checkpoint, or at a dynamic position that returns one.

A blocking `DurableSubscriptionModel` hands the MongoDB model a dynamic start that returns the checkpoint in its
`CheckpointStorage`. A subscription whose storage holds a catch-up's checkpoint now stops in the same
way, where it skipped the history before. A blocking Spring Boot subscription with `startAt` unset doesn't get there,
since it resumes from such a checkpoint, see
[A subscription with no start position resumes from a catch-up's checkpoint](#a-subscription-with-no-start-position-resumes-from-a-catch-ups-checkpoint).
`ReactorDurableSubscriptionModel` hands the
reactor model the stored checkpoint itself, so a subscription at the model default whose storage holds one of these
stops too, its handle fails with the `UnsupportedStartAtException`, and the checkpoint stays in storage.

A `TimeBasedCheckpoint` isn't refused. A catch-up writes one when it can't get a global position, and reads it back. A
`DurableSubscriptionModel` with no catch-up around it and one of these in its storage still opens at the present.

A `CompetingConsumerSubscriptionModel` wrapping `NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` hears
of a refusal of a dynamic start through `StartRefusalReportingSubscriptions`, also through a `DurableSubscriptionModel`
in between, although the refusal comes after `subscribe(..)` has returned. The node that got the lease gives it back,
frees the subscription id and logs the refusal at `ERROR`. The handle that node's `subscribe(..)` returned answers
`true` from `waitUntilStarted(..)` while it waits for the lease, as a waiting competing consumer always does, and throws
the `UnsupportedStartAtException` once the refusal has come. A refused node doesn't compete for the subscription again,
so once every node that subscribed it has been refused, the subscription runs on no node and its lease stays free.

### What to do

For a `DcbStartAt.dynamic(..)` that returns `DcbStartAt.beginning()`, subscribe through a model composed with `DcbCatchupSubscriptionModel` or
`ReactorDcbCatchupSubscriptionModel`, which replays the history before going live, or return `DcbStartAt.now()` when
the subscription doesn't need the history.

To rebuild a read model after the refusal, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
A Spring Boot starter subscription at `DEFAULT` waits for its start by default, so the exception can stop the
application from starting.

### A record pattern over `NativeMongoSubscription` stops compiling

The `Subscription` that `NativeMongoSubscriptionModel.subscribe(..)` returns is a `NativeMongoSubscription`, and it
now holds a supplier of the failure that `waitUntilStarted(..)` throws, as a third record component called
`startFailure`. A record pattern has to name every component of the canonical constructor:

```java
// Before, stops compiling
case NativeMongoSubscription(var id, var latch) -> ...

// After
case NativeMongoSubscription(var id, var latch, var startFailure) -> ...
```

`org.occurrent.MigrateNativeMongoSubscriptionRecordPattern_0_35`, which `UpgradeToOccurrent_0_35` runs, adds the
binding to a `switch` case and an `instanceof` pattern alike. Constructor calls aren't affected. The two-argument
constructor stays, and `waitUntilStarted(..)` on an instance built with it only waits.

## A resume token that MongoDB can't find reopens at its time

MongoDB answers error 280 when it can't find the event of the resume token a change stream is asked to resume from.
That happens when the subscription's filter changed so that the token's event no longer matches it, and when the token
belongs to another collection. In 0.34.0 the three MongoDB subscription models reopened the change stream at the same
token on every attempt and delivered nothing.

When the change stream opened at a resume token and MongoDB answers 280 before the change stream has returned an event
or a later position, the model records the token as refused and logs a warning with the subscription, the token and
the time inside it.

While the model remembers the refused token, it opens at that time whenever the subscription would use that token
again. Events written at exactly that time can reach the action twice. The model keeps the last 64 distinct tokens
it added per subscription, including across pauses and restarts of the model.

If a blocking model already tracks the refused token as its checkpoint, it can reopen at the token's time even
with `RetryStrategy.none()`. If the start is still dynamic when the stream fails to open, the model calls the
`RetryStrategy` first and reads the start position on the next attempt. This lets a retry callback change the
checkpoint the next attempt uses.

A failure at the token's time and a 280 after the stream returned an event or a later position follow the usual
retry strategy. The reactor model uses its configured backoff for retries, including the one at the token's time.

When MongoDB has dropped the history at that time too, and answers 286 before the subscription has read an event, the
model reports the history as lost from the refused token and not from its time. A `HistoryLossListener` is asked with
that token, and a catch-up subscription that handed over the token as its live start replays again and goes live. A
resume at a position of its own, such as the token's time as a string, reports the history as lost from that
position.

If the model can't read the cluster time in the refused token, the subscription stops with an
`UnsupportedStartAtException` that identifies the token and error 280. On the reactor, a `Flux` fails with the
exception and a subscription with an id logs it and stops.

To replay the missing events, pass `StartAt.checkpoint(new MongoOperationTimeCheckpoint(timestamp))` to
`subscribe`, where `timestamp` is a `BsonTimestamp` from before the first missing event. If MongoDB's oplog
no longer covers that time, use a catch-up subscription to replay the missing events from the event store.

Changing the id alone starts a direct MongoDB subscription at the present by default. If you keep the same explicit
checkpoint, the model sends MongoDB the same token again.

`canResumeFrom` probes the time inside a token that MongoDB answers 280 for, where it used to throw the 280.

A 280 that comes after empty batches skips only events that come before the resume token. Say one transaction writes a
matching event and then the event of the resume token, and the subscription's filter excludes the token's event.
MongoDB passes over the matching event while it looks for the token, returns empty batches with a later resume token,
and answers 280 when another matching event arrives.

A resume from a token never promised the events before it, and MongoDB drops them the same way when it does find the
token, so the skipped event is not one the subscription was owed. Reopening at the token's time can deliver those earlier events,
but they are not owed.

## A subscription whose resume token is gone stops instead of restarting from now

A MongoDB subscription continues from a resume token, a position in the oplog, which is MongoDB's log of recent writes.
When a subscription has been stopped or paused for longer than the oplog keeps its writes, the token is older than the
oldest entry and MongoDB can't resume from it. Before 0.35.0 the Spring Boot starters then restarted the subscription
from now, since `restart-on-change-stream-history-lost` defaulted to `true`, and every event committed between the
token and the restart was never delivered. A subscription that a catch-up subscription runs now stops instead.

### Who is affected

Every subscription made through `CatchupSubscriptionModel`, `StreamCatchupSubscriptionModel`,
`DcbCatchupSubscriptionModel` or their reactor counterparts on MongoDB, including subscriptions that start at `NOW` or
`DEFAULT` and never replay. Both starters run every subscription through one by default:

- the blocking starter when `occurrent.event-store.capabilities` contains `STREAM`, or contains `DCB` and the context
  has a `DcbEventStore`
- the reactive starter when `occurrent.event-store.capabilities` contains `DCB` and the context has a DCB store, or
  when it contains `STREAM` and the stream store writes positions, which is the default

`restart-on-change-stream-history-lost` keeps its meaning only where the starter composes no catch-up subscription.

A catch-up subscription you build yourself is affected too, also when the MongoDB subscription model under it doesn't
restart, which is how that model is built by default. There the subscription used to end with an error in the log,
and the `Flux` of an unnamed reactor subscription failed with MongoDB's own error, code 286. It now stops as below.

On the reactor stack, an action that a catch-up subscription model runs, a `doOnCancel` on the `Mono` an action
returns and a handler on `waitUntilStarted()` can subscribe, cancel, stop or shut down through that model, from the
thread that runs the code or from another thread. A subscribe of an id throws `DuplicateSubscriptionIdException` until
the model the catch-up wraps has completed its cancel of that id. `ReactorMongoSubscriptionModel` completes it before
`cancelSubscription` returns.

A `StartAt.dynamic(..)` function that answers `null` to the catch-up can call the catch-up model too. The catch-up then
goes straight to live and hands the function to the model it wraps, and `ReactorMongoSubscriptionModel` can call it
again inside its own `subscribe(..)`, on the thread that called the catch-up. While that `subscribe(..)` runs, a
subscribe of the id throws `DuplicateSubscriptionIdException` until the id is cancelled. A cancel of the id then, from
that thread or another, goes to the wrapped model at once, and the action gets no event after it.

When that cancel reaches `ReactorMongoSubscriptionModel` or `ReactorDurableSubscriptionModel` before the cancelled
`subscribe(..)` took the id there, the model registers nothing for it, and `waitUntilStarted()` on the
`Subscription` that `subscribe(..)` returned fails with `IllegalStateException`. In 0.34.0 that subscription
ran and `waitUntilStarted()` completed. When the model was shut down by the time it asks whether the `subscribe(..)` was
cancelled, `subscribe(..)` throws `SubscriptionModelShutdownException` instead and returns no `Subscription`. Both models take the id before they call the function, so only a cancel from
another thread can get there first. Only an instance of either exact class takes this path. A subclass or a proxy of
either model, a Spring AOP proxy for example, registers the cancelled `subscribe(..)` as 0.34.0 did, and the catch-up
then cancels the id there again, as described below. The catch-up can't tell whether a subclass overrides
`subscribe(String, SubscriptionFilter, StartAt, Function)` or whether a proxy advises it, so it calls that method on a
subclass or a proxy. A Mockito spy of either model is an instance of the exact class with Mockito's default inline mock
maker, so it takes this path, and a stub or a `verify` on its `subscribe(String, SubscriptionFilter, StartAt, Function)`
doesn't see a catch-up subscribe that goes straight to live.

If another thread can cancel a subscribe whose start you wait for, `waitUntilStarted()` can fail with an
`IllegalStateException` because of that cancel. That happens when:

- the cancel reached a `ReactorMongoSubscriptionModel` or `ReactorDurableSubscriptionModel` of that exact class before
  it took the id
- the cancel, or the catch-up's second cancel of a subclass or a proxy, reached `ReactorMongoSubscriptionModel` while
  the subscription was starting there
- the subscribe replays history first and the cancel came before the replay handed over to the wrapped model

When the cancel reached `ReactorDurableSubscriptionModel` after it took the id and before it started the subscription
or handed it to the model it wraps, the exception is `CancellationException`, which extends `IllegalStateException`.

`IllegalStateException` also comes from failures that have nothing to do with a cancel, so treat it as the cancel only
when your application cancelled the id.

Another wrapped model can still register the cancelled `subscribe(..)` after the cancel. So can a subclass or a proxy
of `ReactorMongoSubscriptionModel` or `ReactorDurableSubscriptionModel`, whether or not it overrides or advises
`subscribe(String, SubscriptionFilter, StartAt, Function)`. When the
wrapped `subscribe(..)` returns holding the id, the catch-up cancels the id there again, unless a subscribe of the id
made after the cancel took it there. That cancel waits until no other subscribe of the id is under way. Until that
second cancel has completed, a subscribe of the id throws `DuplicateSubscriptionIdException` whenever the wrapped model
holds the id for the cancelled `subscribe(..)`, also after the first cancel has completed. When the cancel came before
the wrapped model had taken the id for the cancelled `subscribe(..)`, the wrapped model can refuse a subscribe of the id
made after the cancel with `DuplicateSubscriptionIdException`, since the cancelled one can take the id there first. A
subscribe that replays history first gets that exception from `waitUntilStarted()` once the replay hands over. The
catch-up then cancels the id there again. A wrapped model that takes the id only after it called the function makes that
likely.

A `CatchupListener` given to `listenForCatchup` can still run while the catch-up holds a lock, so don't call the
catch-up model from it. The listener is told that a catch-up started from inside an operation on a map the catch-up
keeps.

### What happens

- A subscription that has gone live stops. That is every subscription that started at `NOW`, `DEFAULT`, a time or a
  position, whether it replayed first or not, and every subscription that resumed from a stored resume token after the
  application restarted.
- A replay whose live start is already gone when the subscription opens the change stream from it runs again from
  where it started, as it has since 0.34.0. A handler that sends mail or calls another service can then get events of
  the unfinished first replay again.

The catch-up doesn't replay from the lost token instead. On MongoDB an append takes its position before its
transaction commits, so an event can still commit below a position the subscription has already read. A replay from
any position other than the beginning could skip that event.

### What you see when a subscription stops

- An error in the log each time MongoDB reports the loss, naming the subscription and the resume token that is gone.
  For a subscription with an id, the MongoDB subscription model logs a warning next to it, that it paused the
  subscription and a listener took it over, as it has since 0.34.0. On a blocking catch-up subscription model you call
  directly, the warning can be all you get when a `resumeSubscription(id, startAt)` at another position runs before the
  error is logged. When such a resume clears a recorded loss, an information line says that an error logged earlier
  for the subscription no longer applies to the position it lost. When you paused or resumed the subscription just
  before MongoDB reported the loss, neither is logged and `resumeSubscription(id)` isn't refused. A subscription you
  resume with `resumeSubscription(id)` opens at the lost token again, MongoDB reports the loss again, and the
  subscription stops as described here, without skipping an event. One you resume with
  `resumeSubscription(id, startAt)` opens at `startAt` when it is a resume token.
- On the reactor stack `waitUntilStarted()` of a subscription with an id completes before the MongoDB subscription
  model finds the token gone, so it doesn't tell you the subscription stopped. Check `isPaused(id)` instead.
- The subscription is paused, `isPaused(id)` answers `true`, and it delivers nothing.
- After the error, `resumeSubscription(id)` throws `CatchupCannotResumeException` until the refusal clears.
  See [How to recover](#how-to-recover). On a blocking catch-up subscription model you call directly, a
  `resumeSubscription(id, startAt)` can end that refusal too, even at a position whose history is gone, and even when
  the error is logged while it runs. A `resumeSubscription(id)` after the pause but before the error isn't refused
  yet. A resume that isn't refused never delivers from a position whose history is gone. When it opens the
  subscription there, MongoDB reports the loss again and the subscription is paused again with another error, so no
  event is skipped. On the blocking stack `start(true)` throws `CatchupCannotResumeException` too. On the reactor
  stack `start(true)` resumes the subscription in the MongoDB subscription model, which finds the token gone again and
  pauses it again with one more error.
- On the blocking stack, a subscription you start from a resume token that is already gone throws
  `CatchupCannotResumeException` from `subscribe`, and nothing is stored. Under competing consumers the start runs
  when a node acquires the lease. When it fails there, that node pauses the subscription, logs an error that names
  it, and gives up the lease. The node doesn't compete for the lease again until you resume the subscription, with `resumeSubscription(id)` or
  `start(true)`.
  Another node that waits for the lease can then get it, and pauses the subscription the same way. On the reactor stack such a subscription with an id is paused as
  above once the MongoDB subscription model opens it, and nothing is stored.
- In Spring Boot the blocking starter throws `CatchupCannotResumeException` when it registers a subscription whose
  start reads the stored resume token and that token is gone, which can keep the application from starting. Once a
  subscription has gone live and stored a resume token, these starts read it:
  - `startAt = BEGINNING` and `startAtGlobalPosition` on `@Subscription`, `@Projection`, `@Saga` and `@Snapshot`,
    under the default `resumeBehavior`. `@Snapshot` starts at `BEGINNING` when you don't set `startAt`, so a
    `@Snapshot` with no start attribute is one of them.
  - `startAt = BEGINNING_OF_TIME`, `startAtISO8601` and `startAtTimeEpochMillis` on `@StreamSubscription`, under the
    default `resumeBehavior`.
  - `startAt = DEFAULT` on every annotation, whatever the `resumeBehavior`. So every subscription with no start
    attribute is one of them, apart from a `@Snapshot`, which starts at `BEGINNING` and is in the first item. On a
    `@DcbSubscription`, a `@Projection` that returns a `DcbProjection` and a `@Snapshot` that returns a
    `DcbSnapshotView`, under the default `resumeBehavior`, `startAt = BEGINNING` reads it too, and so do
    `startAtDcbPosition` on `@DcbSubscription` and `startAtGlobalPosition` on the other two.
  - `startAt = NOW` on every annotation, under the default `resumeBehavior`.
  - Every start, when a `SubscriptionResumePoints` bean answers a resume token for the subscription.

  The exception comes from the catch-up subscription model. If your application supplies its own durable subscription
  model over MongoDB with no catch-up subscription model around it, such a start throws MongoDB's
  `MongoCommandException` instead.

  A `NOW` start with `resumeBehavior = SAME_AS_START_AT` that no `SubscriptionResumePoints` bean answers for doesn't
  read the stored token and opens at the present. Every reactive subscription is paused as above.

  A subscription with `startupMode = BACKGROUND` on the annotation whose stored resume token is gone is paused
  instead, with an error in the log that names it, and the rest of the application starts. With
  `occurrent.subscription.mode=manual` that happens in `start(true)`, which goes on to start the other subscriptions,
  or in the `resumeSubscription(id)` that first starts the subscription, which doesn't throw.
  The node doesn't compete for the lease again until you resume the subscription, as the competing consumers item
  above describes. A later `resumeSubscription(id)` competes again, and throws `CatchupCannotResumeException` when this node
  gets the lease during the call and the token is still gone. With `startupMode`
  unset the application doesn't start on a node that holds the lease when the subscription registers. While the
  subscription model runs, a node that waits for the lease starts in either mode, and pauses the subscription once it
  gets the lease, as above.
- The `Flux` of an unnamed reactor subscription fails with `CatchupCannotResumeException`.

### How to recover

For a read model affected by lost change stream history, see the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

#### Changing a checkpoint or marker that several instances share

During recovery, leave the checkpoint or marker in place, even with one instance. A cancel can delete the record,
and a resume at an explicit position can replace it. The
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md) supersedes the reset instructions in ADR 155.

#### Checkpoint writes on resume

A `resumeSubscription(id, startAt)` at a position, on a blocking catch-up subscription model you call directly,
resumes the subscription only on the instance you call it on. At a resume token, through a `DurableSubscriptionModel`
it stores the token as the checkpoint every instance reads, also when another instance has stored a newer one. An
instance that restarts before a newer checkpoint is stored starts from that token, so the events another instance
already handled after it are delivered again. When the durable model writes with a version, such as the fencing token
of a lease, and another instance stored the checkpoint with a newer version, the checkpoint storage refuses the token
and the resume throws `CheckpointWriteConditionNotFulfilledException`, as
[A resume at a position through a `DurableSubscriptionModel` stores the checkpoint](#a-resume-at-a-position-through-a-durablesubscriptionmodel-stores-the-checkpoint)
describes.

Over a stored resume token, a resume at a catch-up position, a `GlobalCheckpoint` or a time stores nothing, so the
token stays. The exception is an instance whose subscription never went live, because the replay its `subscribe(..)`
started lost its live start and the instance holds the subscription paused. That instance stores what
[When a catch-up loses its live start on every replay](#when-a-catch-up-loses-its-live-start-on-every-replay) says,
also over the token.

Another instance that paused the subscription when the history of the stored resume token was lost stays paused, and
its `resumeSubscription(id)` keeps throwing `CatchupCannotResumeException`.

When the stored checkpoint is a resume token whose history is gone,
[A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now)
describes what the restart does. When it is a catch-up position whose live start is gone,
[When a catch-up loses its live start on every replay](#when-a-catch-up-loses-its-live-start-on-every-replay) and
[A catch-up refuses a start that could skip an event committed below it](#a-catch-up-refuses-a-start-that-could-skip-an-event-committed-below-it)
describe it.

When each instance keeps what it builds for itself, for example in memory, one checkpoint or marker can't serve every
instance. The one that starts first stores it, and every instance that starts after resumes after it or skips its
replay, so what that instance builds misses those events. That happens on every start, also when nothing was deleted.
Such instances can share a subscription id only when nothing is stored under it.

For an annotation without `source = PUSH`, set `resumeBehavior = SAME_AS_START_AT` on a start that replays, `BEGINNING`
or an explicit position, or on the blocking starter on `NOW`. The subscription then keeps no checkpoint in
`CheckpointStorage` once it is live, and on the blocking starter it doesn't compete for the lease, so every instance
runs it from that start on every boot. With `BEGINNING`, what an instance keeps in memory gets the whole history again
on every boot. On the reactive starter `NOW` with `SAME_AS_START_AT` stores a checkpoint after each event, and every
instance writes it under the one id. A start at `NOW` doesn't read it, and a later switch to `DEFAULT` resumes from it.

Otherwise give each instance a subscription id of its own:

- The checkpoint and the catch-up marker are stored under the subscription id, so each instance then reads only what
  it stored itself.
- Under the blocking starter the lease is taken per subscription id too, so each instance holds the lease of its own
  id and runs its subscription.
- For a subscription with `source = PUSH` the broker decides which live events reach an instance, not the id. Each
  instance needs a RabbitMQ queue or a Kafka consumer group of its own, or it gets only some of the live events.
- An annotation's `id` is a constant, so every instance of the application has the same one. An annotation with
  `source = PUSH` can't set `resumeBehavior`, so subscribe such a subscription in code instead.

When what an instance builds is gone after a restart, an id of its own still resumes from what that instance stored
before it. Store nothing for it then, so every start replays from its start. For example, build a
`CatchupThenPushSubscriptionModel` with `null` as its catch-up marker storage. On an annotation without
`source = PUSH`, `resumeBehavior = SAME_AS_START_AT` on a start that replays, or on the blocking starter on `NOW`,
stores nothing once the subscription is live, as above, so its instances don't need an id of their own.

`cancelSubscription(id)` can delete the shared record while other instances are still running. They can write it
again before the instance you recover subscribes.

- On the blocking starter, the instance that holds the lease runs the subscription. A cancel gives up the lease only
  on the instance you call it on, so another instance waiting for the lease can take it, start from its own start, at
  the present for `NOW` or `DEFAULT`, and store a newer checkpoint. A delete while an instance still runs has the same
  effect, also after a refused start, since the instance that refused gives the lease back and another instance that
  still competes can take it. The events between the old checkpoint and the newer one are never delivered.
- On the reactive starter every instance runs the subscription and stores the checkpoint, so a newer one can be stored
  the same way.
- A subscription with `source = PUSH` runs on every instance, and each instance stores the marker once its own replay
  is done. When it does that after your cancel deleted the marker, the subscribe on the instance you recover finds the
  stored position and skips its replay on the blocking stack, or replays only the events after it on the reactive stack.

An old subscription that consumes from the new one's queue or group can acknowledge events the new subscription
still needs. This can happen even when the old subscription's filter declines the event.

### How to keep it from happening

Keep the oplog window longer than the longest time a subscription can be stopped, paused or replaying. On the
blocking stack a subscription with an id that has handled an event since it subscribed saves its position about once a
minute by default while it matches no events, so for it the time that counts is the time it is down. One that resumed
from the position stored for it after the application restarted, or whose replay ended, saves no position while it
matches no events until it handles an event, so the position stored for it stays where it was. For it the time that
counts is the time since that position was written. On the reactor stack a subscription with an id saves its position
while it matches no events only while the MongoDB subscription model reads quiet positions. When it can't, it logs a
warning saying that a subscription that matches no event keeps the position of the last event it handled. An unnamed
reactor `Flux` saves no position, and its position moves only when it reads an event.

## A Spring Mongo event store sends a commit again when MongoDB can't say whether it succeeded

MongoDB labels a commit it could not answer `UnknownTransactionCommitResult`: the commit reached the server, or may
have, and the reply was lost. The native `MongoEventStore` sends such a commit again for up to two minutes, because it
runs through the driver's `withTransaction`. `SpringMongoEventStore` and `ReactorMongoEventStore` ran through Spring's
`MongoTransactionManager` and `ReactiveMongoTransactionManager`, which retry nothing, so an append that may have been
saved was reported as a failure. A caller that sent it again could write its events twice.

0.35.0 adds `CommitRetryingMongoTransactionManager` in `org.occurrent.eventstore.mongodb.spring.blocking` and
`CommitRetryingReactiveMongoTransactionManager` in `org.occurrent.eventstore.mongodb.spring.reactor`. Each extends
Spring's manager and sends the commit again for up to two minutes from the first attempt. It does not retry a
top-level `MaxTimeMSExpired` error, as the driver doesn't, and neither does it retry a write concern error with that
code, which the driver raises as the same exception.

### Who is affected

- With the Spring Boot starters and no `MongoTransactionManager` or `ReactiveMongoTransactionManager` bean of your own,
  nothing to do. The starters create the new managers.
- With a bean of your own, or an event store you wire by hand, the retry is off until you switch the manager. The blocking
  store logs a warning when it is created, and the reactive one when `EventStoreConfig.Builder.transactionConfig(..)` is
  called with a `ReactiveTransactionManager` that is not the new one. `transactionConfig(TransactionalOperator)` logs
  nothing, because the operator does not expose its manager.

### What to do

Replace the manager and keep its other arguments. Each new class has the constructors of the one it replaces that take a
database factory, with transaction options or with an options resolver and default options:

```java
// Before
MongoTransactionManager transactionManager = new MongoTransactionManager(databaseFactory, transactionOptions);
// After
MongoTransactionManager transactionManager = new CommitRetryingMongoTransactionManager(databaseFactory, transactionOptions);
```

```java
// Before
ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(databaseFactory);
// After
ReactiveMongoTransactionManager transactionManager = new CommitRetryingReactiveMongoTransactionManager(databaseFactory);
```

When your code starts a transaction and the event store joins it, the commit belongs to your transaction manager, so
that one has to be the new manager for the retry to apply.

An append whose commit is still unknown after two minutes fails as before, and it may or may not be saved.

## A restart follows `resumeBehavior` for `startAt = BEGINNING_OF_TIME` and `startAt = NOW`

Some subscriptions did not start where `resumeBehavior` says on a restart. On the reactive Spring Boot starter, a
`@StreamSubscription` ignored `resumeBehavior`. With `startAt = BEGINNING_OF_TIME` it started at position 0 on every
restart, and with `startAt = NOW` it started at the present on every restart. A reactive `@Subscription`,
`@DcbSubscription`, `@Projection` or `@Snapshot` with `startAt = NOW` did the same, while their replay starts already
followed `resumeBehavior`. On the blocking starter, `startAt = NOW` with `resumeBehavior = SAME_AS_START_AT` continued
from the checkpoint the subscription had stored, where the documentation says it starts at the present again. Both
starters now do what the javadoc and the documentation say.

### Who is affected

- Every application on the reactive starter with a `@StreamSubscription` that sets `startAt` to `BEGINNING_OF_TIME` or
  `NOW`. That includes one that sets `resumeBehavior = DEFAULT` explicitly. A `@StreamSubscription` that does not set
  `startAt` is not affected, and neither is one that sets `resumeBehavior = SAME_AS_START_AT`, except that
  `BEGINNING_OF_TIME` no longer stores a checkpoint.
- Every application on the reactive starter with a `@Subscription`, `@DcbSubscription`, `@Projection` or `@Snapshot`
  that sets `startAt = NOW`, including one that sets `resumeBehavior = DEFAULT` explicitly. One that does not set
  `startAt`, or sets `resumeBehavior = SAME_AS_START_AT`, is not affected.
- Every application on the blocking starter with `startAt = NOW` and `resumeBehavior = SAME_AS_START_AT` on a
  `@Subscription`, `@StreamSubscription`, `@DcbSubscription`, `@Projection`, `@Saga` or `@Snapshot`.
- Every application on the blocking starter that supplies its own durable `SubscriptionModel` without competing
  consumers and sets `startAt = NOW` with the default `resumeBehavior` on one of those annotations. Such a subscription
  started at the present on every restart. It now continues from its stored checkpoint.

### What changes

On the reactive starter:

- `BEGINNING_OF_TIME` with `DEFAULT` replays the history the first time. After a restart it continues from the
  checkpoint it stored, so the handler no longer receives every event again.
- `NOW` with `DEFAULT` starts at the present the first time. After a restart it continues from the checkpoint it
  stored, so the handler receives the events written while the application was down. Before, it never received them.
- `SAME_AS_START_AT` starts at `startAt` on every restart, as the documentation says. `BEGINNING_OF_TIME` with
  `SAME_AS_START_AT` now stores no checkpoint, the way a reactive `@Subscription` already behaves.

`NOW` with `SAME_AS_START_AT` still stores a checkpoint after each event, as before, and ignores it on restart. Changing
that subscription to `DEFAULT` later continues from the checkpoint it stored.

The checkpoint is the one the starter's durable subscription model stores. An application that supplies its own
`FluxSubscriptionModel` or `Subscribable` gets no durable model from the starter. A `RegisteringSubscribable`, such as
`SynchronousSubscriptionModel`, does not count. With its own model, the restart behaviour above is that model's: `NOW`
with `DEFAULT` starts where its default start does, and whether `BEGINNING_OF_TIME` with `DEFAULT` continues or replays
again depends on whether it stores a checkpoint.

With the starter's durable model, `NOW` with `DEFAULT` also records where the feed is when a subscription with no stored
checkpoint registers, the way any start from the model default does. The reactive MongoDB model reads it by asking the
server. It asks on every restart, and ignores the answer when a checkpoint is stored. A server that cannot be asked, or
that replies without a clock, therefore makes the model refuse the registration only when no checkpoint is stored. Such
a subscription waits for its start by default when `occurrent.subscription.mode` is `auto`, so the application does not
start. With `startupMode = BACKGROUND`, with mode `manual`, or on a bean built after startup,
the refusal does not hold up startup, and the subscription is not running.
`occurrent.subscription.start-when-no-start-position-can-be-recorded=true` does not change this for the reactive MongoDB
model, which fails when it cannot be asked or replies without a clock. The property is described in
[section 7 of the 0.34.0 guide](upgrading-to-0.34.0.md#7-durablesubscriptionmodel-refuses-a-first-subscription-when-no-start-position-can-be-recorded).

A subscription that handled an event before the upgrade normally has a checkpoint stored already, because the old start
stored one after each event too. The first restart continues from that checkpoint. If its position is gone from the
oplog, the subscription stops. See
[a subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now).

On the blocking starter, `NOW` with `SAME_AS_START_AT` starts at the present on every restart and stores no
checkpoint, so the events written while the application was down are not delivered. Before, it delivered them once it
had stored a checkpoint. When it's paused and resumed with no `SubscriptionResumePoints` bean answering for it, it
doesn't replay from a catch-up checkpoint in storage. As for any `NOW` start, an event written shortly before the
subscription starts can still be delivered, and a `SubscriptionResumePoints` bean that answers for the subscription id
still decides where it starts.
It also no longer competes with the other instances of the application, so every instance is delivered every event, as the
documentation says for `SAME_AS_START_AT`. A checkpoint it stored before the upgrade stays in storage and is not used.

On the blocking starter, a normal restart of `NOW` with `DEFAULT` is unchanged when you use the starter's own
subscription model. It continues from the stored checkpoint, as before. It changes when your application supplies its
own durable `SubscriptionModel` without competing consumers. In 0.34.0 that subscription started at the present on every
restart. Now it continues from the stored checkpoint, so the handler receives every event written while the application
was down. If the position in that checkpoint has left the oplog, the subscription fails to start with a
`MongoCommandException`, where it started at the present in 0.34.0. Set `resumeBehavior = SAME_AS_START_AT` to keep
starting at the present.

### What to do

Nothing, if the subscription is meant to behave as the documentation describes.

On the reactive starter, set `resumeBehavior = SAME_AS_START_AT` on a subscription that feeds an in-memory read model
that has to be rebuilt on every boot. Without it the read model now starts empty and receives only the events after the
last checkpoint. A `NOW` subscription that has to skip the events written during downtime also needs
`SAME_AS_START_AT`.

A reactive `NOW` subscription with the default `resumeBehavior` now needs the MongoDB server to answer when it
registers with no stored checkpoint, and refuses the registration when it cannot be asked.

On the blocking starter, set `resumeBehavior = DEFAULT` on a `NOW` subscription that relied on resuming from its
checkpoint after a restart, or on competing with the other instances. Without it the subscription now misses the events
written while the application was down, and runs on every instance. If your application supplies its own durable
`SubscriptionModel` without competing consumers, set `resumeBehavior = SAME_AS_START_AT` on a `NOW` subscription that
has to skip the events written during downtime. If you later switch to `DEFAULT`, check whether
the subscription will read an old checkpoint. If it would skip work, see the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

## A subscription with no start position resumes from a catch-up's checkpoint

On the blocking starter, a subscription with `startAt` unset didn't resume from a checkpoint that a catch-up stored. A
catch-up stores a `GlobalCheckpoint` or a `CatchupTimeCheckpoint` while it replays, and that checkpoint stays in storage
when the replay stops before it goes live. In 0.34.0 the subscription then opened the change stream at the present, and
skipped every event written before it, the ones written while the application was down included, with no error. It now
resumes the replay from that checkpoint and goes live after it.

### Who is affected

Every application on the blocking starter with one of these, when a catch-up stored its checkpoint:

- a `@Subscription` or `@StreamSubscription` with no `startAt`
- a `@Saga` with no `startAt` that reads the event store rather than a push feed
- a `@Projection` with no `startAt` that reads the event store and doesn't return a `DcbProjection`
- a `@Snapshot` with `startAt = DEFAULT` that doesn't return a `DcbSnapshotView`

Storage holds such a checkpoint when the subscription ran from `startAt = BEGINNING`, a global position or a time, the
application stopped before the replay went live, and the start was changed to `DEFAULT` before the next boot. A
competing-consumer node that takes such a subscription over reads the same checkpoint.

The reactive starter, a `@DcbSubscription`, and a projection or snapshot over DCB already resumed from it.

### What changes

- With a catch-up's checkpoint stored, the subscription replays from it and then goes live, so it's delivered the
  events written since. The catch-up refuses this start in the same cases as a `BEGINNING` start that restarts from
  that checkpoint. In `auto` subscription mode, the default, a `BEGINNING` start replays in the background, but a
  subscription with `startAt` unset can replay before the application finishes starting, unless the annotation sets
  `startupMode = BACKGROUND`. A `resumeSubscription(id)` of such a subscription after a pause replays from that
  checkpoint too, where it ran no replay before.
- With a `TimeBasedCheckpoint` stored that holds no live start, the start is refused, as
  [A catch-up refuses a start that could skip an event committed below it](#a-catch-up-refuses-a-start-that-could-skip-an-event-committed-below-it)
  describes.
- With nothing stored, it starts at the present without a replay, as before.
- With a live checkpoint stored, it resumes from it, as before. When MongoDB no longer has the history back to that
  checkpoint, the start throws `CatchupCannotResumeException` and the application doesn't start, the same as a
  `BEGINNING` start that restarts from its checkpoint. With `startupMode = BACKGROUND` the subscription is paused
  instead, see
  [A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now).
- A `@Projection` with `recordAppliedAppends = true` and no `startAt` no longer gets the startup warning that its
  recordings never reset, since it replays when a catch-up stored its checkpoint.

### What to do

Nothing, unless the handler can't take the events the replay delivers. The replay can run long when the checkpoint is
far behind, and the application doesn't finish starting until it's done. Set `startupMode = BACKGROUND` on the
annotation to start the application first.

A subscription whose live checkpoint MongoDB no longer has stops the application from starting. Set
`startupMode = BACKGROUND` to have it paused instead, and see
[A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now)
for how to recover it.

## A handler method the bean inherits is registered

Both Spring Boot starters used to read a bean's handlers only from the methods its class declares. An annotated method
that the class inherits from a superclass, or gets as an interface default method, never registered when the class
didn't override it, and nothing was logged. Both starters now register it. Two kinds did register in 0.34.0. When a
public class inherits a public annotated method from a superclass that isn't public, the compiler adds a bridge
method to the class that calls the inherited method and has its annotation, and 0.34.0 found that bridge. Such a
handler keeps running under the same id. When it is declared with a type variable, its types now come from the bean's
class, see What changes below. The other is an annotated interface method, default or abstract, on a bean behind a
JDK proxy whose target can't be unwrapped. 0.34.0 read the proxy's class, which declares every method of its
interfaces, so it found that method, and both starters still register it. When it is declared with a type variable,
its types now come from what the proxy's interfaces bind, see What changes below.

When a superclass or interface of the bean has a method that names a class missing at runtime, such as a type from an
optional dependency, both starters read only the methods the bean's class declares, as 0.34.0 did. They read that
superclass's or interface's class file without loading it, and the methods of every other superclass and interface.
When one of them declares a handler, the application now fails at startup with an `IllegalStateException` that names
the handler and the missing class, where 0.34.0 started. It doesn't fail when the bean's class declares a method that
runs that handler, which is an override with a handler annotation, or the bridge method the compiler adds to a public
class for a public handler it inherits from a superclass that isn't public. Both keep running as in 0.34.0. It fails
the same way when that class file can't be read either. Put the missing class on the classpath. When none declares a
handler, both starters log at debug level that they skip the inherited methods.

This covers `@Subscription`, `@StreamSubscription`, `@DcbSubscription`, `@SynchronousSubscription`, `@Projection` and
`@Snapshot`, and `@Saga` on the blocking starter. An inherited `@Projection`, `@Snapshot` or `@Saga` factory method,
which was never found either, runs too.

An override registered before and still does. Without an annotation of its own, it runs under the overridden method's
annotation, and when it repeats the annotation, it uses its own. A method with the same name and parameters as a
private superclass method, or as a package-private one in a superclass in another package, doesn't override it. When
both have a handler annotation, both now register, see What changes below.

### Who is affected

Applications on either starter with one of these:

- a bean whose class inherits an annotated method from a superclass and doesn't override it, other than the bridge
  kind above
- a bean whose class implements an interface with an annotated default method and doesn't override it
- two or more beans that run one annotated method without overriding it, either two subclasses of the class that
  declares it, or that class and a subclass, each a bean
- a bean whose class declares a method with the same name and parameters as a package-private annotated method that a
  superclass in another package declares
- a bean whose class repeats a handler annotation on a method with the same name and parameters as a private annotated
  superclass method
- a bean whose class declares a static method with the same name and parameters as an annotated static method of a
  superclass
- a bean whose class inherits a handler or factory method of the bridge kind above that is declared with a type
  variable
- a bean that is a JDK proxy of the kind above with a handler or factory method declared with a type variable on a
  generic interface, when one of the proxy's interfaces binds that variable
- a bean that is a JDK proxy of the kind above, when two of its interfaces declare a method with the same name and
  parameters, each with the same handler annotation but with different attributes, such as the id

### What changes

- An inherited handler, other than the two kinds above, starts running on the first start after the upgrade, from
  its own start settings. When nothing is stored for its id, `startAt = BEGINNING`, or `startAt = BEGINNING_OF_TIME`
  on `@StreamSubscription`, replays the whole history. So does a `@Snapshot`, whose `startAt` is `BEGINNING` by
  default, and a `@Projection` or `@Saga` with `source = PUSH`, which replays the event store's history before it goes
  live unless it sets `catchup = NONE`. When a handler with that id ran before, for example before the method moved
  into a superclass, its position is stored, and under the default `resumeBehavior` it resumes from there. It then
  gets every event written since that handler last ran.
- A handler declared with a type variable, such as `on(E event)` on `Base<E>`, takes its event type from the bean's
  class. A class that extends `Base<Placed>` subscribes to `Placed`. An inherited factory method declared with a type
  variable reads its state type the same way. This changes the bridge kind above too. 0.34.0 read its types from the
  bridge, which has only the erased types. So with `Base<E extends OrderEvent>`, such a handler subscribed to
  `OrderEvent` and now subscribes to `Placed` only, under the same id. When its annotation's `eventTypes` lists a
  type that isn't `Placed` or a subtype of it, the application now fails at startup with an `IllegalStateException`,
  where 0.34.0 subscribed it to those types. Such a factory method found no state type, so it failed at startup
  unless it named its store or the application had one bean of the store type. It keeps that store, and where it
  failed, it now gets the zero-config store.
- The JDK proxy kind above takes its types from what the proxy's interfaces bind. 0.34.0 read them from the proxy
  class's own method, which has only the erased types. So when `Handler<E extends OrderEvent>` declares the handler
  and the proxy implements `PlacedHandler extends Handler<Placed>`, the handler subscribed to `OrderEvent` and now
  subscribes to `Placed` only, under the same id. A proxy that implements `Handler` itself still subscribes to
  `OrderEvent`. When the annotation's `eventTypes` lists a type that isn't `Placed` or a subtype of it, such as
  another subtype of `OrderEvent`, the application now fails at startup with an `IllegalStateException`. A factory
  method of that kind found no state type either, so it failed at startup unless it named its store or the
  application had one bean of the store type. It keeps that store, and where it failed, it now gets the zero-config
  store for the type the interfaces bind.
- When two interfaces of the JDK proxy kind above declare a method with the same name and parameters, the proxy has
  one method for both. 0.34.0 found the annotation of the first interface the proxy lists on it, so only that handler
  registered, and the order of the interfaces decided which. When the two annotations differ in any attribute, such
  as the id, the application now fails at startup with an `IllegalArgumentException` that names both methods. When
  they're equal in every attribute, the handler registers once, as before.
- Two beans that run one annotated method register two handlers with the same id, so the application fails at
  startup with `DuplicateSubscriptionIdException`. That holds when both inherit it, and when one of them is a bean of
  the class that declares it. The id is the key the subscription's checkpoint is stored under,
  so two handlers can't share it.
- A bean's class can repeat a handler annotation on a method with the same name and parameters as an annotated
  superclass method that it doesn't override, because the superclass method is private, or package-private in a
  superclass in another package. In 0.34.0 only the class's method ran. Now both methods register. When the two ids
  differ, the superclass method starts running too, as an inherited handler does above. When the ids are the same,
  the application fails at startup with `DuplicateSubscriptionIdException`.
- An inherited subscription handler that is static fails at startup with `SubscriptionHandlerNotInvocableException`.
  So does one on a bean behind a CGLIB proxy when it is private, final, or package-private in another package than
  the bean's class, since the proxy can't override it. It also fails there when it is package-private and a class in
  another package, between it and the bean's class, declares a public or protected method with the same name and
  parameters, since the proxy runs that method instead. A handler method the bean's class declares already got the
  same refusal, except the two package-private cases, which can't happen there. Behind a JDK interface proxy, an
  inherited subscription handler that is private or package-private fails at startup the same way, since the proxy
  runs only methods of its interfaces. That holds when one of them declares a method with the same name and
  parameters too, since the bean's class implements that method with another body.
- An inherited `@Projection`, `@Snapshot` or `@Saga` factory method that is private, final, or package-private in
  one of the two cases above fails at startup with an `IllegalStateException` when the bean is behind a CGLIB proxy
  whose target can't be unwrapped, for example a proxy
  built with a custom `TargetSource` whose `isStatic()` returns `false`. A factory method the bean's class declares
  runs there as before, and a static factory method always runs, since it reads no bean.
- In Kotlin a superclass method is final unless it is marked `open`, and the `kotlin-spring` plugin opens a class only
  when the class itself has a Spring annotation such as `@Component`. So a subscription handler on a plain Kotlin
  superclass fails at startup when the bean that inherits it is behind a CGLIB proxy, for example because it has a
  `@Transactional` method. A `@Projection`, `@Snapshot` or `@Saga` factory method there fails only when the proxy's
  target can't be unwrapped, as above.
- A class that overrides a generic handler with a concrete parameter type, such as `on(String event)` in a class that
  extends `Base<String>` and overrides `on(E event)`, failed at startup with `DuplicateSubscriptionIdException`. The
  scan also found the bridge method `on(Object)` that the compiler adds, under the same id. The handler now registers
  once.
- A package-private method doesn't override a method of a superclass in another package, even with the same name and
  parameters, but both starters treated it as if it did. Say `Base` in package `a` declares a package-private
  `@Subscription(id = "h") void on(Placed event)`, and `Sub` in package `b` extends it and declares
  `void on(Placed event)` with no annotation. A `Sub` bean ran `Sub.on` under id `h`. The application now fails at
  startup, and the error names both methods. A `@Projection`, `@Snapshot` or `@Saga` factory method changes the same
  way.
- A static method doesn't override a static method of a superclass with the same name and parameters, it hides it,
  but both starters ran it under that method's annotation. Say `Base` declares `@Projection(id = "p")` on a static
  `projection()`, and `Sub` extends it and declares a static `projection()` with no annotation. A `Sub` bean ran
  `Sub.projection` as projection `p`. The application now fails at startup with an `IllegalStateException` that names
  both methods. When `Sub.projection` repeats `@Projection(id = "p")`, both methods register, so the application
  fails at startup with `DuplicateSubscriptionIdException`, and with different ids `Base.projection` starts running
  too. This covers `@Projection` and `@Snapshot`, and `@Saga` on the blocking starter. A static subscription handler
  failed at startup in 0.34.0 too, and when a subclass hides it, the error is now that `IllegalStateException`
  instead of `SubscriptionHandlerNotInvocableException`.

### What to do

Before you upgrade, search for Occurrent annotations on methods of classes your beans extend, and on interface default
methods. For each one a bean inherits without overriding it:

- If the handler should run, check where its `startAt` starts it. `BEGINNING` replays the history it missed, and
  `NOW` starts at the present.
- If it shouldn't run on any bean, remove the annotation from the method. A handler of the two kinds above keeps
  its annotation, since it ran in 0.34.0 and removing the annotation stops a subscription that has a stored
  checkpoint.
- If only some of the classes that inherit it should run it, move the annotation off the superclass method. Then
  override the method in each class that should run it and repeat the annotation there. An override without the
  annotation runs under the annotation of the method it overrides, so leaving the annotation on the superclass keeps
  it running everywhere.
- If it's a static subscription handler, make it an instance method. If the bean is behind a CGLIB proxy and the
  method is private, final, or package-private in another package, make it public or protected and not final. In
  Kotlin, mark it `open`. If it's package-private and the proxy runs a public or protected method of the same name and
  parameters from a class in another package, rename one of the two methods. For a `@Projection`, `@Snapshot` or
  `@Saga` factory method, this is needed only when the proxy's target can't be unwrapped. If the bean is behind a
  JDK interface proxy and the handler is private or package-private, make it public and declare it on an interface
  the proxy implements.
- If it's package-private and a subclass in another package declares a method with the same name and parameters and
  no handler annotation of its own, the application fails at startup. To keep the subclass's method as the handler,
  which is what ran before, make both methods protected or public, so the subclass's method overrides the superclass
  method. To run the superclass method instead, rename the subclass's method.
- If it's private, or package-private and declared in another package than a subclass, and the subclass declares a
  method with the same name and parameters that repeats the handler annotation, both methods run. To keep only the
  subclass's method, which is what ran before, make both methods protected or public, so the subclass's method
  overrides the superclass method, or remove the annotation from the superclass method.
- If it's a static `@Projection`, `@Snapshot` or `@Saga` factory method and a subclass declares a static method with
  the same name and parameters, the application fails at startup, or registers both when that method repeats the
  annotation. To run the subclass's method, which is what ran before, put the annotation on it and remove it from the
  superclass method. To run the superclass method instead, rename the subclass's method.
- If it's a handler of either kind above declared with a type variable, and the bean's class, or the proxy's
  interfaces, give the variable a narrower type than its bound, events of the bound's other types stop reaching it.
  To keep the types it subscribed to in 0.34.0, make one of these changes before you upgrade. For the bridge kind,
  bind the variable to its bound, for example `extends Base<OrderEvent>`, or extend `Base` raw. For the JDK proxy
  kind, have the proxy implement an interface that binds the variable to its bound, such as
  `OrderHandler extends Handler<OrderEvent>`, or have it implement `Handler` itself in place of `PlacedHandler`. To
  keep the narrower type instead, remove from its `eventTypes` the types that aren't that type or a subtype of it, or
  the application fails at startup. A factory method of either kind keeps the store it named, or the one bean of the
  store type it got.
- If two or more beans run it, override the method in each subclass and repeat the annotation with an id of its own.
  A bean of the class that declares it keeps the original id. If the method is private, or package-private and
  declared in another package than a subclass, the subclasses can't override it, so first make it protected or public,
  or move its annotation to the subclass methods.
- If two interfaces of a JDK proxy declare a method with the same name and parameters and their annotations differ,
  keep the annotation on the method of the first interface the proxy lists, whose handler ran in 0.34.0, and remove
  it from the other. Or give both the same attributes.

The code compiles unchanged. An inherited handler that starts running writes what a new handler writes, such as its
checkpoint and, for a `@Projection`, `@Snapshot` or `@Saga`, its state. There is no OpenRewrite recipe, because nothing in the code
says whether an inherited handler was meant to run. See
[ADR 172](../architecture/decisions/0172-how-the-spring-boot-starters-find-and-start-annotated-handlers.md).

## A write through the application service is refused while the application starts

The Spring Boot starters now refuse a write through the application service until their startup scan has registered
every handler. The scan runs once all singleton beans are created, and ends before any `ApplicationRunner` runs.
[ADR 172](../architecture/decisions/0172-how-the-spring-boot-starters-find-and-start-annotated-handlers.md#3-a-write-through-the-application-service-waits-for-the-synchronous-handlers)
has the reasons.

### Who is affected

The changes reach an application that uses a Spring Boot starter with `occurrent.subscription.mode` set to anything
but `DISABLED`, the default `AUTO` included, when one of these holds:

- A bean calls `execute` on the `ApplicationService` or `DcbApplicationService` that the starter creates while the
  application starts, from a `@PostConstruct` method, from `afterPropertiesSet`, from a `@Bean` method, or from a
  thread it starts then.
- A test starts a context whose event store bean is a Mockito mock of `SpringMongoEventStore` or
  `ReactorMongoEventStore`.
- The application sets `occurrent.subscription.mode=MANUAL` and has a `@SynchronousSubscription`, or a `@Projection`
  or `@Snapshot` with `mode = SYNCHRONOUS`. All three run on the synchronous subscription model.
- The application has a `@Subscription`, `@StreamSubscription`, `@DcbSubscription`, `@Projection` or `@Snapshot`, or a
  `@Saga` on the blocking starter, that starts live, at `NOW` or at `DEFAULT` with nothing stored, and something
  writes directly to the event store while the application starts. `@Projection` and `@Saga` start at `DEFAULT`
  unless they set `startAt`.
- The application declares its own `CheckpointStorage` that refuses `CheckpointWriteCondition.ifAbsent()`, on the
  reactor starter, or on the blocking starter with `occurrent.subscription.competing-consumer.fence-checkpoints=false`.
- The application stops the synchronous subscription model, or pauses a synchronous subscription, and keeps writing
  through the application service.

The last one reaches an application without a starter too, when it passes a `SynchronousSubscriptionModel` to
`synchronousSubscriptions(..)` on the builder of `GenericApplicationService` or `GenericDcbApplicationService`, on
either stack.

### What changes

A `@SynchronousSubscription` runs on the thread that writes through the application service, and nothing replays a
write to it, so a write made before it registered reaches it only if your code passes that write's events to the
`SynchronousSubscriptionModel` while the handler is running, as the javadoc of `SynchronousSubscriptionModel`
describes. For such a write the blocking application service
now throws `WriteRefusedException` from `execute`, and the reactor one returns a `Mono` that fails with it when it is
subscribed. Nothing is stored. A `@PostConstruct` method that writes fails the creation of its bean, so the
application doesn't start, and the message says where to write instead:

```
The application is still starting and has not registered all of its handlers, so a synchronous handler it registers later would never see this write. Write from an ApplicationRunner or an ApplicationReadyEvent listener, not from a @PostConstruct method, an InitializingBean or a @Bean method.
```

On the reactor stack the refusal is an error signal on that `Mono`. A `@PostConstruct` method that blocks on it fails
the same way, but one that calls `subscribe()` without an error consumer stores nothing, and the application starts
with only Reactor's log line about a dropped error. The `Mono` asks whether to refuse each time it is subscribed, so a
`Mono` built while the application starts and subscribed once it runs is not refused.

An asynchronous handler, a `@Saga` and a push projection included, now starts once the startup scan has registered
every handler, in the order the scan registered them, and each `WAIT_UNTIL_STARTED` replay ends before the next handler
starts. In 0.34.0 each one started as the scan registered it. So a synchronous handler gets every write that a saga or a
startup replay makes, and a `WAIT_UNTIL_STARTED` replay still ends before any `ApplicationRunner` runs.

A write from a `SmartInitializingSingleton` may or may not be refused, depending on whether Spring calls it before or
after the starter's own `SmartInitializingSingleton`, which follows the order the beans were registered in. Write
from an `ApplicationRunner` there too.

The starter refuses the write also when the application declares no synchronous handler. A write made directly to
the event store, with `EventStore.write` or `DcbEventStore.append`, is not refused. A synchronous handler sees such a
write, whenever it is made, only if the application passes its events to the `SynchronousSubscriptionModel` while that
handler is running, with `dispatch` on either stack or `accept` on the blocking one. The javadoc of
`SynchronousSubscriptionModel` says when a handler is running.

A `@Subscription`, `@StreamSubscription`, `@DcbSubscription`, `@Projection` or `@Snapshot`, or a `@Saga` on the
blocking starter, that starts live can now get that direct write. On its first start at `NOW`, or at `DEFAULT` with
nothing stored, it starts from where the event store was when the event store bean was created, except in the cases
listed further down. In 0.34.0 it started
from where the event store was once all singleton beans existed, and missed what was written before, as
[section 11 of the 0.34.0 upgrade guide](upgrading-to-0.34.0.md#11-a-subscription-handler-spring-cannot-invoke-is-now-refused-and-a-live-subscription-can-miss-a-startup-write)
describes. A `@Projection` and a `@Saga` start at `DEFAULT` unless they set `startAt`, so a default `@Saga` now acts
on, and sends commands for, an event written directly to the event store while the application starts, where 0.34.0
skipped it. A handler on a bean built after startup, such as a `@Lazy` bean, starts from where the event store is
when that bean is built, so it gets what the bean's own `@PostConstruct` method writes. For a `FactoryBean` built
after startup that is where the event store was when the factory was built, so its product's handler also gets what
the factory writes while it builds the product. The product's handler gets events written before the product was built
in three more cases:

- The factory is a singleton or scoped one created in an earlier call than the product, for example with
  `getBean("&name")` or by injecting it, or its `isSingleton()` returns false so each lookup builds a new product. The
  handler also gets what was written between the factory's creation and the product's.
- The factory is a prototype, and an older factory of the same name that the same thread created is still there,
  unclaimed by a product and not garbage collected, for example the factory whose `getObject` asked for this product.
  The handler starts from where the event store was when that older factory was built.
- The factory was built while the application started and its product only later, also a prototype factory whose
  `getObject` ran after startup. The handler starts from where the event store was when the event store bean was
  created, so it also gets what was written while the application started and while the factory built the product.

Except where a `SubscriptionResumePoints` bean answers for the subscription, a handler starts where the event store
is when it subscribes, which is once the startup scan is done, in these cases:

- Its bean is built on a Reactor non-blocking thread.
- The event store bean is a Spring AOP proxy without a single target. The starter logs a warning naming the bean.
  An event store behind a proxy with a single target is read through that target.
- The application uses neither MongoDB starter. Only those two turn where the event store is into a checkpoint, with
  the internal `LiveStartCheckpoints` bean they declare.
- It would store that position as its first checkpoint, which every live start but `NOW` with
  `resumeBehavior = SAME_AS_START_AT` does, and Spring can't pick one `CheckpointStorage` bean, as it does with a
  single one or a `@Primary` one among several.

Such a handler misses an event written directly to the event store while the scan runs, for example from the
`@PostConstruct` method of a bean the scan creates. In 0.34.0 it subscribed as the scan registered it, so it got that
event when the bean was created after it had subscribed.

The starter writes that first checkpoint with `CheckpointWriteCondition.ifAbsent()`. A `CheckpointStorage` of your own
that answers `false` from `evaluatesWriteConditionsFor` fails startup instead, unless
`occurrent.subscription.start-when-first-position-can-be-overwritten` is set, see
[A first position a checkpoint storage can only write unconditionally is refused](#a-first-position-a-checkpoint-storage-can-only-write-unconditionally-is-refused).

That position is a time in MongoDB's oplog, so it lasts only as long as the oplog window. An application that takes
longer than the oplog window to start, from the event store bean to the handler's subscribe, finds it gone. A handler
the starter runs through a catch-up subscription, which both starters do by default, then refuses to start instead of
skipping the events since that position. The blocking starter throws `CatchupCannotResumeException` and the
application doesn't start. With `startupMode = BACKGROUND`, and on the reactor starter, the handler is paused with an
error in the log that names it. See the [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
A handler at `NOW` with `resumeBehavior = SAME_AS_START_AT` stores no checkpoint on the blocking starter, and doesn't
read the one it stores on the reactive starter, so it is paused with an error in the log, and the next start of the
application reads a new position. Without a catch-up subscription,
`occurrent.subscription.mongodb.restart-on-change-stream-history-lost` decides what happens. With `false`, its default,
[the subscription fails](#the-spring-boot-starters-stop-restarting-a-subscription-whose-history-is-lost). With `true`
the MongoDB subscription model restarts the handler from now, and the events written between that position and the
restart are never delivered.

The starter reads where the event store is from the event store bean as soon as that bean is created. A Mockito mock
returns `null` from `openCatchupReadScope`, so a context with one fails to start with an `IllegalStateException` that
names `openCatchupReadScope`.

Under `occurrent.subscription.mode=MANUAL` the synchronous subscription model, which runs `@SynchronousSubscription`
and a `@Projection` or `@Snapshot` with `mode = SYNCHRONOUS`, runs from the start. In 0.34.0 the starter kept it
stopped until you started the subscriptions, and a write made before that reached no synchronous handler. Now every
write through the application service runs the synchronous handlers.

The application service also throws `WriteRefusedException` for a write while the synchronous subscription model is
stopped and has a handler registered, and for a write whose events match a paused synchronous subscription. That
holds with or without a starter, as long as a dispatcher you implement yourself passes `beforeWrite()` on, see
[A synchronous event dispatcher you implement breaks on `beforeWrite()`](#a-synchronous-event-dispatcher-you-implement-breaks-on-beforewrite).
In 0.34.0 that write was stored and the stopped or paused handler never got its
events. The match uses the stream id and the stream version that the write gives the events, so a filter on either
one works. A filter on the position or on the append id can't match before the event store writes the events, so a
paused subscription with such a filter doesn't stop the write.

A `pauseSubscription(id)` or `stop()` on the synchronous subscription model waits for the writes the model has
already let through, so their handlers still get their events, and `pauseSubscription(id)` returns once the
subscription is paused. A write that starts while the pause waits is refused when the pausing subscription matches
it, and a write that starts while the stop waits is refused. A handler that pauses or stops its own model doesn't
wait, since its own write is one of those, and the pause or stop applies once the last of those writes ends. Until then
`isPaused(id)` answers `false`. On the reactor stack a pause or stop on a non-blocking thread doesn't wait either and
applies the same way. So does one from any thread while the model routes the events of a write, since a reactor
handler runs on whatever thread the event store calls back on. A long write holds a pause or stop back for as long as
it runs.

### What to do

Move a write out of a `@PostConstruct` method, an `InitializingBean` or a `@Bean` method into an `ApplicationRunner`
or an `ApplicationReadyEvent` listener. Before:

```java
@Component
class OpenDefaultAccount {
    private final ApplicationService<DomainEvent> applicationService;

    OpenDefaultAccount(ApplicationService<DomainEvent> applicationService) {
        this.applicationService = applicationService;
    }

    @PostConstruct
    void open() {
        applicationService.execute("account-1", events -> Account.open(events, "account-1"));
    }
}
```

After:

```java
@Component
class OpenDefaultAccount implements ApplicationRunner {
    private final ApplicationService<DomainEvent> applicationService;

    OpenDefaultAccount(ApplicationService<DomainEvent> applicationService) {
        this.applicationService = applicationService;
    }

    @Override
    public void run(ApplicationArguments args) {
        applicationService.execute("account-1", events -> Account.open(events, "account-1"));
    }
}
```

With an `ApplicationReadyEvent` listener, annotate the method with `@EventListener(ApplicationReadyEvent.class)` in
place of `@PostConstruct`. A thread that writes goes the same way, so start it from the `ApplicationRunner`.

In a test with a mocked event store, run the test over `InMemoryEventStore` or a MongoDB event store instead, as
[A catch-up needs the event store itself](#a-catch-up-needs-the-event-store-itself) recommends. To keep the mock, make
`openCatchupReadScope` return a scope. A mocked scope reports no live start, and the subscriptions then start as they
did in 0.34.0:

```java
// Blocking, org.occurrent.eventstore.api.blocking.internal.CatchupReadScope
when(eventStore.openCatchupReadScope(any())).thenReturn(mock(CatchupReadScope.class));
// Reactor, org.occurrent.eventstore.api.reactor.internal.CatchupReadScope
CatchupReadScope scope = mock(CatchupReadScope.class);
when(scope.close()).thenReturn(Mono.empty());
when(eventStore.openCatchupReadScope(any())).thenReturn(Mono.just(scope));
```

A test that stops the synchronous subscription model and keeps writing through the application service now gets
`WriteRefusedException`. Put `@EnableOccurrentTesting` on the test class and register the
`OccurrentSubscriptionsExtension` bean it declares in an `@Autowired @RegisterExtension` field. Building that extension
lets those writes through, and a stopped or paused synchronous handler doesn't get their events. The annotation alone
doesn't, because nothing builds the extension until a test autowires it. Once built, the model lets those writes
through for as long as Spring keeps the test context cached, so every test class that shares the context gets the same
behaviour.

In the application, resume a paused synchronous subscription before writing events it matches, or cancel it.

## A synchronous event dispatcher you implement breaks on `beforeWrite()`

`SynchronousEventDispatcher` in `org.occurrent.application.service.blocking` and `ReactiveSynchronousEventDispatcher`
in `org.occurrent.application.service.reactor` gain an abstract method:

```java
WriteCheck beforeWrite();
```

A class that implements either interface doesn't compile until it implements the method. A class compiled against
0.34.0 and not compiled again throws `AbstractMethodError` when the application service calls the method. The
application service calls it once per write, before it reads anything. `SynchronousSubscriptionModel` answers with the
refusal and the wait that
[A write through the application service is refused while the application starts](#a-write-through-the-application-service-is-refused-while-the-application-starts)
describes.

### What to do

A dispatcher that passes the written events on to a `SynchronousSubscriptionModel`, or to another dispatcher, passes
`beforeWrite()` on as well:

```java
@Override
public WriteCheck beforeWrite() {
    return synchronousSubscriptionModel.beforeWrite();
}
```

`WriteCheck.NONE` is right only for a dispatcher that never wraps a model that can be stopped or paused. There's no
default implementation, because a dispatcher that wraps the model and doesn't pass the call on lets a write through
while the model is stopped or a matching subscription is paused, and that handler never gets its events. For the same
reason the rewrite recipe doesn't add the method, since a generated `return WriteCheck.NONE` would bring that loss
back.

## A synchronous handler the startup scan can't see fails the creation of its bean

The Spring Boot starters register every handler in a scan while the application starts. A bean whose synchronous
handler the scan couldn't see, and that is created after it, now fails its creation.
[ADR 172](../architecture/decisions/0172-how-the-spring-boot-starters-find-and-start-annotated-handlers.md#3-a-write-through-the-application-service-waits-for-the-synchronous-handlers)
has the reasons.

### Who is affected

An application that uses a Spring Boot starter and has a bean with a `@SynchronousSubscription`, or a `@Projection` or
`@Snapshot` with `mode = SYNCHRONOUS`, when both of these hold:

- The bean's declared type hides the annotation. That is a `@Bean` method that returns an interface or `Object`, or a
  `FactoryBean` whose declared product type isn't the annotated class.
- The bean is created after the scan, since it is `@Lazy`, the application sets
  `spring.main.lazy-initialization=true`, or it is a `FactoryBean` product nothing asked for during the scan. That
  includes a bean that an asynchronous handler's startup replay creates, since the asynchronous handlers start once the
  scan is done.

### What changes

In 0.34.0 the handler registered when the bean was created, and never got the writes made before that. Now creating
the bean throws an `IllegalStateException` before its init methods run, so the `getBean` call or the injection that
asked for it fails. When another post-processor replaces the bean with an object that declares such a handler, the
creation fails once the bean is initialized instead. The message names the bean and the handler, for example:

```
Bean 'accountReadModel' declares the synchronous handler com.example.AccountReadModel#on and is created after the startup scan of the Spring Boot starter registered the synchronous handlers. A synchronous handler has no replay and gets only the writes made after it registers, so it would miss the earlier ones. Let the startup scan register it: remove @Lazy from the bean, or declare its @Bean method with the annotated class as the return type rather than an interface or Object. Or make the handler asynchronous, with @Subscription instead of @SynchronousSubscription, or mode = ASYNC on @Projection and @Snapshot.
```

A prototype bean, or the target of a scoped proxy, whose handler registered at startup is created as before.

An object that implements `FactoryBean` and declares a synchronous handler that isn't registered yet now fails its
creation with a `BeanCreationException` wherever the starter handles it as a factory. That is every `FactoryBean`
bean. It is also the product of a `FactoryBean` when that product implements `FactoryBean` too and its factory is
registered with `registerSingleton`, is an inner bean, or asks for the product while it initializes itself. An object
the starter handles as a factory also fails its creation when the starter can't read its handler methods. In 0.34.0
the starter didn't register a synchronous handler of such an object when the object was created. Move the handler to
a class that doesn't implement `FactoryBean`.

An object Spring initializes under a name with no bean definition fails its creation the same way when it declares a
synchronous handler that isn't registered. That is the product of a `FactoryBean` registered with `registerSingleton`,
and an object passed to `initializeBean` of `AutowireCapableBeanFactory`. The startup scan reads only names with a bean
definition, and in 0.34.0 the starter didn't register such a handler when the object was created either. Declare the
bean, or the `FactoryBean` that creates it, with a bean definition, for example with a `@Bean` method. An object
initialized under its class name with `.ORIGINAL` appended isn't checked. That is the name Spring's test support gives
a test instance, so a test class that declares a synchronous handler starts as it did in 0.34.0.

### What to do

Do one of these:

- Declare the annotated class as the `@Bean` method's return type. The startup scan then sees the handler and creates
  the bean to register it, `@Lazy` or not.
- Remove `@Lazy`, so the bean is created with the other singletons, before the startup scan.
- Make the handler asynchronous, with `@Subscription` in place of `@SynchronousSubscription`, or `mode = ASYNC` on
  `@Projection` and `@Snapshot`. With `startAt = BEGINNING` an asynchronous handler reads the events stored before its
  bean was created from the event store.

## Five types the Spring Boot starters share move to an internal package

Both Spring Boot starters read a bean's handlers through `SubscriptionAnnotations`, in the module they share. It moves
from `org.occurrent.springboot.common` to `org.occurrent.springboot.common.internal`, and so do four other types the
starters share, `PushCatchupStatusImpl`, `AsynchronousSubscribables`, `AppliedAppendRecordingRegistry` and
`PolledCatchupSignals`. That package isn't part of the public API, so these types can change in any release.
`PushCatchupStatus`, the interface an application injects to read where each push projection and saga is in its
catch-up, stays in `org.occurrent.springboot.common`. Three methods of `SubscriptionAnnotations` also change so that the
starters find inherited handlers, see [A handler method the bean inherits is registered](#a-handler-method-the-bean-inherits-is-registered).

### Who is affected

Code outside the starters that refers to one of the five types, or to a nested type of `SubscriptionAnnotations`, stops
compiling. Code that calls `invokeDescriptorFactory`, `runsImplementationOf` or `resolveTypeFilter` also gets the
changes below.

### What changes

The four other types move unchanged. Three methods of `SubscriptionAnnotations` change.

- `invokeDescriptorFactory` runs a factory method that the class of the unwrapped bean inherits unchanged, where
  0.34.0 refused every factory method that class didn't declare itself. Behind a CGLIB proxy whose target can't be
  unwrapped, it refuses an inherited factory method the proxy can't override, such as a private or final one. Behind
  a JDK interface proxy whose target can't be unwrapped, it runs the factory through the proxy by the method of the
  proxy's interface that runs it, where 0.34.0 ran only a method the proxy class itself declares.
- `runsImplementationOf` decides whether the bean's class overrides the method by the JVM's rules. Say `Base` in
  package `a` declares a package-private `on(Placed)`, `Mid` in package `b` extends it and declares `on(Placed)` too,
  and `Leaf` in package `a` extends `Mid`. `Mid.on` doesn't override `Base.on`, so a `Leaf` runs `Base.on`, and the
  method now answers `true` for `Base.on` on a `Leaf`, where 0.34.0 answered `false`.
- `resolveTypeFilter` reads the handler's parameter types as the bean's class sees them, so `on(E event)` on `Base<E>`
  subscribes a bean of a class that extends `Base<Placed>` to `Placed`, where 0.34.0 read the bound of `E`. Handed a
  bridge method, it reads the types of the method the bridge calls. `analyzeParameters` still reads the types as the
  method declares them.

### What to do

`UpgradeToOccurrent_0_35` rewrites the imports and fully qualified names to the new package. A later release can change
these types with no recipe and no section in an upgrade guide, so code that keeps calling them can stop compiling or
behave differently on any upgrade. Code that injects `PushCatchupStatusImpl` to read catch-up progress can inject
`PushCatchupStatus` instead. Where you call one of the three methods, check what your code does with the new
answer for an inherited factory method, a package-private method declared again in another package, or a handler
declared with a type variable.

## `ComposedDefaultStartPosition` and its bean are removed

The blocking Spring Boot starter no longer has `ComposedDefaultStartPosition` or the `occurrentComposedDefaultStartPosition`
bean. The bean recorded that a subscription with no start position never replays on the subscription model the starter
builds. The `@Projection(recordAppliedAppends = true)` registrar read it to warn at startup that such a projection's
recordings never reset. Such a subscription now replays when a catch-up stored its checkpoint, see
[A subscription with no start position resumes from a catch-up's checkpoint](#a-subscription-with-no-start-position-resumes-from-a-catch-ups-checkpoint),
so the fact the bean reported is no longer true, and nothing in Occurrent reads it.

### Who is affected

Code that injects the bean or names `ComposedDefaultStartPosition`, and code that calls or overrides
`OccurrentMongoAutoConfiguration.occurrentCompetingDurableSubscriptionModel(..)`, which loses its last parameter. That
code stops compiling.

### What to do

Remove the reference. Nothing replaces it, so there is no OpenRewrite recipe for this. Code that asked `isDefaultKnownLiveOnlyFor(..)` whether a projection never
replays should treat a projection with no `startAt` as one that can replay.

## `HistoryRetainingSubscriptions` is removed

`HistoryRetainingSubscriptions`, released in 0.34.0, is gone, and nothing replaces it. A subscription model implemented
it to say whether an event it delivered can still be read after it's acknowledged. The blocking `SagaRunner` was the
only thing in Occurrent that asked, and it turned quarantine off with a `WARN` on a model that couldn't answer yes for
every event. In 0.35.0 a quarantined saga instance holds its own copy of each event it skips, as
[A quarantined saga instance can be released, and quarantine is on by default](#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default)
describes, so the runner no longer asks. `SpringMongoSubscriptionModel`, `NativeMongoSubscriptionModel` and
`CatchupThenPushSubscriptionModel` no longer implement it.

### Who is affected

Code that implements `HistoryRetainingSubscriptions`, overrides `retains(CloudEvent)` or `retainsEveryEvent()`, names
the type, or calls `HistoryRetainingSubscriptions.findIn(..)`. That code stops compiling. A jar compiled against
0.34.0 that implements the type fails with a `NoClassDefFoundError` when the JVM loads its class, and one that only
calls `findIn(..)` fails with it no later than when the call runs.

### What to do

Delete the `implements HistoryRetainingSubscriptions` clause and the `retains` and `retainsEveryEvent` overrides from a
subscription model of your own. Remove every other reference. Nothing replaces them, and a saga on your model
quarantines without them.

### Why there is no recipe

The fix is to delete code, and what the code around a `findIn(..)` call or a `retains` answer did with the result is
yours to decide. A recipe that removed the call would have to guess what to put in place of its answer.

## A blocking cancel no longer promises a rebuild

This applies to the blocking `CatchupThenPushSubscriptionModel` when you give it a `CheckpointStorage` for the catch-up
marker, and to every `@Projection` or `@Saga` with `source = PUSH` in the blocking Spring Boot starter, unless it sets
`catchup = NONE`. On the blocking stack a `position:<n>` marker still means the catch-up finished, as in 0.34.0, and a
start that finds it skips its replay. The model saves an `unconfirmed:position:<n>` value first, which a 0.35.0 start of
it reads as no marker, see
[Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes).

### What changes

In 0.34.0 the javadoc said that `cancelSubscription(id)` deletes the marker, so subscribing the same id again replays
the history. The cancel still deletes the marker before anything else, and the code is the same as in 0.34.0, but that
promise is gone. A delete that a Redis failover loses, or that a MongoDB member with the in-memory storage engine rolls
back, leaves the marker stored. So does a marker write the store applies after the delete. The next subscribe of the id
then skips its replay, unless what is left stored is the `unconfirmed:position:<n>` form that
`CatchupThenPushSubscriptionModel` writes before the marker itself. 0.34.0 had the same gap.

### What to do

* When a projection needs its history again, including after a filter change, follow the
  [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
* A push `@Saga` with `catchup = NONE` replays nothing.
* Don't give a durable subscription and a blocking catch-up-then-push model, `CatchupProjectionFeed` or
  `DomainEventFeed` the same subscription id in the same `CheckpointStorage`. A blocking catch-up takes a checkpoint the
  durable subscription stored as its marker, and skips its replay.

The code compiles unchanged, and there is no OpenRewrite recipe, because no signature changes. A marker 0.34.0 stored
still means the catch-up finished, so the upgrade changes nothing that is stored. A rollback can need a change, see
[Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes).
[ADR 179](../architecture/decisions/0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md)
has the reasoning.

## A blocking cancel doesn't wait for a subscribe whose `StartAt.dynamic` function runs

In 0.34.0 the blocking `StreamCatchupSubscriptionModel`, `DcbCatchupSubscriptionModel`, `CatchupSubscriptionModel` and
`DurableSubscriptionModel` asked a `StartAt.dynamic(..)` function while they held the lock for the subscription id, and
`cancelSubscription` for that id waited for the lock. When the function waited for a cancel of its own id on another
thread, that cancel threw `IllegalStateException` after 10 seconds on the catch-up models, and on
`DurableSubscriptionModel` it waited for as long as the function did. These models now ask the function for their own
model with no lock for the id held.

### Who is affected

Code that subscribes through one of these models with a `StartAt.dynamic(..)` function and cancels the same id from
another thread while the function can still be running. Code that subscribes the same id from two threads at once with
such a function is affected too, and so is code that resumes the id on `DurableSubscriptionModel` from another thread
while the function runs.

### What changes

* A `cancelSubscription(id)` made on another thread while the function of a subscribe of `id` runs returns without
  waiting for that subscribe. The subscribe returns once the function has, subscribes nothing, and the `Subscription` it
  returns answers `false` from `waitUntilStarted(..)`. A cancel the function makes on the subscribing thread doesn't
  stop the subscribe, as in 0.34.0, and neither does a cancel that throws.
* Two subscribes of the same id made at once on `StreamCatchupSubscriptionModel`, `DcbCatchupSubscriptionModel` or
  `CatchupSubscriptionModel` can both ask their function before either has registered. The one that is refused throws
  `DuplicateSubscriptionIdException` once its function has returned. Until then a `pauseSubscription(id)` or
  `resumeSubscription(id)` on another thread waits for it for up to 10 seconds, and then throws
  `IllegalStateException`. A subscribe of an id these models already run throws before it asks the function, as in 0.34.0.
  A `CatchupSubscriptionModel` with both catch-ups still asks the function first to pick the catch-up model, as in
  0.34.0.
* A subscribe on one of these catch-up models waits for the lock for the id before it asks the function, as in 0.34.0,
  and throws `IllegalStateException` when another call for the id holds that lock for longer than 10 seconds. It waits
  for that lock again once the function has returned, and can throw the same way then.
* `DurableSubscriptionModel` asks the function before the model it wraps throws `DuplicateSubscriptionIdException`, as
  in 0.34.0. A `cancelSubscription(id)` made on another thread while that function runs now cancels the subscription
  that runs, and the duplicate then returns a `Subscription` that never starts instead of throwing. A
  `resumeSubscription(id)` of the subscription that runs waits for that function, as the next bullet says.
* A `resumeSubscription(id)` or the new `resumeSubscription(id, startAt)` on `DurableSubscriptionModel` made on another
  thread while the function of a subscribe of `id` runs still waits for that subscribe, but throws
  `IllegalStateException` when the function doesn't return within 10 seconds. In 0.34.0 `resumeSubscription(id)` waited
  for as long as the function did. Its `pauseSubscription(id)` and `stop()` don't wait for the subscribe, as in 0.34.0.

### What to do

* Don't read a returned `cancelSubscription(id)` as a sign that a subscribe of `id` on another thread has returned. Call
  `waitUntilStarted(..)` on the `Subscription` that subscribe returns when you need to know whether it started.
* Keep effects that must happen only for a subscribe that goes ahead out of the function, since a subscribe that then
  throws `DuplicateSubscriptionIdException` or `IllegalStateException` asks it too.
* Don't wait in the function for a `pauseSubscription` or `resumeSubscription` of the same id on a catch-up model, or
  for a `resumeSubscription` on `DurableSubscriptionModel`, on another thread. That call throws `IllegalStateException`
  when the function doesn't return within 10 seconds.
* Wait for the cancel only the first time a subscribe asks the function. A catch-up model asks it again while it holds
  the lock for the id on a resume, on its replay thread during the handover to live delivery, and for the model it
  wraps when that model is another wrapper such as `DurableSubscriptionModel` and the subscribe goes straight to live
  delivery. A cancel made during one of those asks throws `IllegalStateException` after 10 seconds, or during the
  handover waits for as long as the function does.
* A `CatchupSubscriptionModel` with both a stream and a DCB catch-up asks the function first to choose between them for
  a subscribe with no filter, or with a filter that is not a stream, DCB or agnostic one. A cancel made during that ask
  returns, and the subscribe still goes ahead.

The code compiles unchanged, and there is no OpenRewrite recipe, because no signature changes. Nothing stored changes.

## A blocking catch-up's cancel and stop wait for a replayed event in the action

In 0.34.0 `cancelSubscription(id)` and `stop()` on the blocking `StreamCatchupSubscriptionModel`,
`DcbCatchupSubscriptionModel` and `CatchupSubscriptionModel` returned without waiting for a replay that was in the
subscriber's action, and the replay could hand the action one more event after the call returned. Now the replay lets
no event through to the action once the call has taken effect, and the call waits up to a second for the action to
return. See
[ADR 177](../architecture/decisions/0177-a-lifecycle-call-takes-effect-at-one-instant-as-in-some-serial-order.md).

### Who is affected

Code that cancels or stops a blocking catch-up while it replays history, and whose action waits for something that
only happens once that cancel or stop has returned. An example is an action that waits on a latch, a lock or a future
that the thread calling `cancelSubscription(id)` or `stop()` releases afterwards. An action that returns on its own
only makes the call wait until it has returned.

Also a live subscription model of your own that a catch-up wraps, when its `cancelSubscription` waits for a call to
the subscriber's action that is under way.

### What changes

* `cancelSubscription(id)` waits up to a second for a call to the action that the replay of `id` already started,
  before it cancels the subscription in the live delegate and deletes the stored position. It waits also when a
  `stop()` or a pause has parked the replay since, or a `start(true)` or a `resumeSubscription(id)` has run it
  again.
* With `PersistCheckpointDuringCatchupPhase` configured, `cancelSubscription(id)` also waits for a position store the
  replay began before the cancel took effect, so that store has returned before the cancel deletes the stored
  position. That wait has no time limit, and interrupting the thread that cancels doesn't end it. The store goes to
  the same checkpoint storage as the delete that follows, which had no time limit in 0.34.0 either, so a storage that
  doesn't answer holds the cancel back until it answers, as it would hold the delete back. With their default
  `RetryStrategy` the MongoDB and Redis checkpoint storages retry both the store and the delete until the storage
  answers or is shut down. The wait comes before the cancel in the live delegate, and the delete after it, so when
  the live delegate's cancel throws, nothing is deleted but the wait has already run. The cancel holds the subscription's claim all that time, so a `subscribe`,
  `pauseSubscription(id)`, `resumeSubscription(..)` or `cancelSubscription(id)` of the same id on another thread waits
  up to 10 seconds for it and then throws `IllegalStateException`. A `stop()` waits the same way and throws once it
  has stopped the model. A pause or a stop doesn't wait for the store. A `resumeSubscription(id, startAt)` that comes after the stop waits up to 10 seconds for that
  store before it stores the position it was given, and throws `IllegalStateException` when the store takes longer.
* `stop()` waits up to a second in all, before the live delegate stops, for the replays it parks and for the ones a
  pause or an earlier `stop()` parked.
* The public `cancelRunningCatchup(id)` and `stopReplay()` of `StreamCatchupSubscriptionModel` wait the same way.
* Past the second, the call returns all the same and logs a `WARN` naming the subscription. After a cancel the replay
  hands the action no further event. After a stop it hands it none until `start(true)` or `resumeSubscription(id)`
  runs the replay again. On a started `StreamCatchupSubscriptionModel`, `relaunchParkedReplays()` runs the parked
  replays again. On a stopped one it parks them again. Its javadoc says what it throws. A `start(..)` that returns normally lets replays run again
  after a `stop()`, and `resumeReplay()` does after a `stopReplay()`, until the next `stop()` or `stopReplay()`. The
  next one can come from inside the call, such as a `stopReplay()` the wrapped subscription model makes from inside its
  `start(..)`. From inside the action, `start(false)` and `resumeReplay()` take effect only once the action has
  returned, so a `relaunchParkedReplays()` made there finds the model still stopped.
* `stop()` and `stopReplay()` also wait for a replay that had already begun to hand its subscription over to the live
  delegate's `subscribe(..)`, so the live delegate has the subscription by the time they return, and after a `stop()`
  it reads as paused. That wait gives up after 10 seconds and throws `IllegalStateException`, with the model stopped
  all the same, or after `stopReplay()` its replays.
* A cancel holds the subscription's claim while it waits. A `pauseSubscription(id)` or `cancelSubscription(id)` that
  the action of `id` makes on the replay thread while another thread holds that claim throws `IllegalStateException`
  at once, as in 0.34.0, unless the action has handed a call over before it. That can now happen for up to a second
  longer per cancel. A `resumeSubscription(id)` made there returns at once and takes effect once the action has
  returned, see
  [below](#a-blocking-catch-ups-start-stop-and-resume-from-inside-an-action-take-effect-once-the-action-has-returned).
* A cancel made from inside a replay's action doesn't wait for that action. A stop made there takes effect once the
  action has returned, see
  [below](#a-blocking-catch-ups-start-stop-and-resume-from-inside-an-action-take-effect-once-the-action-has-returned).
  `shutdown()` doesn't wait.
* A subscribe of an id right after a cancel of it returns at once, as in 0.34.0. Its replay waits on its own thread
  until the cancelled replay's call to the action has returned, also when a `stop()` came between the cancel and the
  subscribe.
* A subscribe that goes straight to the live delegate, such as one with `StartAt.now()`, also returns at once. Each
  event the live delegate then delivers for it waits on the live delegate's thread, with no time limit, until the
  cancelled replay's call to the action has returned. An interrupt doesn't end that wait. When the thread's interrupt
  status was set, the event reaches the action with it clear, and it is set again once the action has returned.
* A call the live delegate makes for a subscription once its cancel has forgotten it doesn't reach the action, and
  the action the catch-up gave the live delegate throws `AttemptNotMade` instead. That holds whether the call waited
  or not, also for a subscription that went live from its replay, and also once the catch-up has begun to shut down.
  A call for a subscription the catch-up still had when its shutdown began reaches the action. When it waits as above,
  it does so once the cancelled replay's call has returned, and
  throws `AttemptNotMade` when that call still runs a second after the shutdown began. A live delegate whose own
  shutdown hasn't begun by then may still have the run open, and may restart it. An interrupt doesn't end that wait
  either.
* The live subscription model a catch-up wraps must not wait, in its `cancelSubscription`, for a call to the action
  that is under way. That call can be the wait above, so such a cancel returns only once the cancelled replay's
  action has, and never when that action cancels the same subscription. Its `pauseSubscription` must not wait for such
  a call without a time limit either. The catch-up holds a lock the cancelled replay needs to return while the live
  model pauses, so the pause takes as long as the live model's own wait for the action, and the event reaches the
  action after the pause has returned. It also must not store its position past an event whose action threw
  `AttemptNotMade`. `InMemorySubscriptionModel` drops such an event and logs it at `DEBUG`.

### What to do

Nothing, unless the action waits for the cancel or the stop to return. Then the call takes a second longer and logs
the `WARN`. Release what the action waits for before you cancel or stop, or don't make the action wait for the call.
With `PersistCheckpointDuringCatchupPhase` configured, a cancel also waits for as long as a position store under way
runs, so give a checkpoint storage that can block a timeout of its own. A live subscription model of your own that a
catch-up wraps must return from `cancelSubscription` without waiting for a call to the action under way, and must
not store its position past an event whose action threw `AttemptNotMade`.

## A blocking catch-up's pause holds a replay at once

In 0.34.0 `pauseSubscription(id)` on the blocking `StreamCatchupSubscriptionModel` and `CatchupSubscriptionModel`
returned while the replay of `id` went on handing history to the subscriber's action until
it reached the live subscription. Now the pause holds the replay at once, so the action gets no event of the replay
once the pause has returned. See [#1256](https://github.com/johanhaleby/occurrent/issues/1256).

### Who is affected

Code that pauses a blocking catch-up subscription while its replay reads history, whether `subscribe(..)` or
`resumeSubscription(id)` started the replay. That includes a `CompetingConsumerSubscriptionModel` over a catch-up,
which pauses the subscription when this node loses the lease.

### What changes

* The pause waits up to a second for a call to the action that the replay already started, as a `stop()` does, and
  logs a `WARN` past that. A pause made from inside that action doesn't wait for it.
* While that call still runs, `isRunning(id)` answers `true` and `resumeSubscription(id)` throws
  `SubscriptionAlreadyRunningException`. So a `CompetingConsumerSubscriptionModel` stopped from inside that call hands
  the lease on only once the call has returned.
* `resumeSubscription(id)` or `start(true)` runs the held replay again from the last position it stored, or from where
  it started when it stored none. The action then gets the events after that position a second time. With the Spring
  Boot starter that is up to 999 events, since it stores a position every 1,000 events.
* A `resumeSubscription(id, startAt)` of a replay that `subscribe(..)` started and the pause held subscribes the
  catch-up at `startAt` in its place.
* `start(false)` leaves the replay held, and `isPaused(id)` answers `true` until a resume or a `start(true)`.
* A second `pauseSubscription(id)` throws `SubscriptionNotRunningException`, as for any paused subscription.

### What to do

Nothing, unless the action can't take the events after the last stored position twice. Then store positions more
often during the replay with `PersistCheckpointDuringCatchupPhase`, or make the action skip an event it has already
handled.

## A catch-up listener registered while its id runs joins the listeners already told

In 0.34.0 `listenForCatchup(id, listener)` on a replay-aware subscription model replaced any listener already
registered for `id`, at once. Now a listener registered while `id` runs waits until the next catch-up of `id` starts,
and from then on it's told as well as the listeners already told.

In 0.34.0 the listener of a second subscribe that was refused with `DuplicateSubscriptionIdException` had already
replaced the one of the subscription that runs. When the running subscription belonged to a projection that records its
applied appends and was still replaying, the projection never heard that its history had been read. It then recorded no
append, so `waitUntilApplied` timed out for each of them. See [#2124](https://github.com/johanhaleby/occurrent/issues/2124).

### Who is affected

Code that calls `listenForCatchup` for an id that runs and already has a listener, and code that wraps a replay-aware
subscription model and forwards `listenForCatchup` to it.

### What changes

* A listener registered while `id` runs hears nothing of a catch-up of `id` that has already started. The next
  catch-up of `id` that starts, such as the replay of a `start(true)` or a `resumeSubscription(id)`, tells it after
  the listeners already told, and those are still told.
* A listener registered while `id` doesn't run, because it was never subscribed or is stopped, paused or cancelled,
  is told from the next catch-up of `id` instead of the listeners already told, as in 0.34.0. `id` counts as stopped
  or paused from the moment the stop or the pause takes effect, also while a catch-up of `id` that started before it
  is still finishing. So code that stops `id`, registers a new listener and starts `id` again doesn't have to remove
  the old listener. A listener already told that's registered again replaces nothing and is still told.
* The next subscribe of `id` that the model accepts tells the listeners waiting for it instead of the ones told
  before, since the subscription those were told about is gone. When no listener waits, that subscribe keeps telling
  the ones told before, so a listener registered once is still told after a cancel and a new subscribe.
* Listeners are told in the order they were registered, and a listener registered twice is told once.
* A listener whose subscribe is refused stays registered until it's removed, and the next catch-up of the id tells
  it, also when that catch-up is a resume of the subscription that holds the id.
* `ReplayAwareSubscriptions`, blocking and reactor, has a new `stopListeningForCatchup(id, listener)` that removes a
  listener, compared by identity. Its default does nothing.

### What to do

* Register a listener before the subscribe it's for. To replace the listener of a subscription, cancel the
  subscription, register the new listener, and subscribe again.
* Call `stopListeningForCatchup` as soon as the subscribe you registered a listener for is refused. `SagaRunner` does
  this for a saga run that's refused or fails before its subscribe returns.
* A wrapper that forwards `listenForCatchup` forwards `stopListeningForCatchup` too. Otherwise the listener of a
  subscribe refused through the wrapper stays registered, and the next catch-up of the id tells it.

## A blocking catch-up's `start(true)` starts the wrapped model with `start(false)`

In 0.34.0 `start(true)` on the blocking `StreamCatchupSubscriptionModel`, `DcbCatchupSubscriptionModel` and
`CatchupSubscriptionModel` usually called `start(true)` on the subscription model it wraps, which then resumed every
subscription it held paused. Now the catch-up model always calls `start(false)` on the wrapped model, and once that
call has returned the catch-up model itself resumes each subscription the wrapped model holds paused, as
`resumeSubscription(id)` does. See [#1820](https://github.com/johanhaleby/occurrent/issues/1820).

### Who is affected

* Code that pauses a subscription, or calls `stop()` or `stopReplay()`, while the wrapped model's `start(..)` runs,
  for example from a listener or a `StartAt.dynamic(..)` function that the start calls.
* A wrapped subscription model of your own whose `start(true)` does more than resume the subscriptions it holds
  paused.
* Code that registers a subscription directly on a wrapped model where `IntrospectableSubscriptions.findIn(..)` finds
  nothing, and relies on the catch-up model's `start(true)` to resume it after a `pauseSubscription(id)` or a `stop()`
  paused it there.

### What changes

* A subscription paused while the wrapped model's `start(..)` ran stays paused once the start has returned, and its
  action gets no event after the pause has returned. In 0.34.0 the wrapped model's `start(true)` resumed it again.
* After a `stop()` or a `stopReplay()` made while the wrapped model's `start(..)` ran, the start resumes no
  subscription and runs no parked replay. A later `start(true)` or `resumeSubscription(id)` does.
* When the wrapped model's `start(false)` throws and the wrapped model runs afterwards, the catch-up model resumes the
  subscriptions the wrapped model holds paused, also when the wrapped model threw before it took effect, or after
  resuming only some of them. In 0.34.0 such a start left the rest paused.
* The wrapped model's `start(..)` always gets `false`, so anything your wrapped model does only in `start(true)` no
  longer runs when the catch-up model starts. Once that `start(false)` has returned, the catch-up model calls
  `resumeSubscription(id)` on it instead, for each subscription it holds paused that the cases above don't leave paused.
* The catch-up model then waits for the handle each of those resumes returned, as the MongoDB models' own
  `start(true)` does, so `start(true)` still returns once each change stream has opened or its subscription no longer
  runs, and still throws a refusal to open. A `start(true)` handed over from an action doesn't wait.
  For a wrapped model of your own that doesn't wrap one of the MongoDB models, the wait for those handles ends after
  10 seconds in all. `start(true)` then logs a `WARN` for each subscription that still hasn't opened and returns, and
  that subscription keeps running.
* The subscriptions the catch-up model resumes are those `IntrospectableSubscriptions.findIn(..)` lists for the wrapped
  model. `findIn(..)` looks through each `SubscriptionModelWrapper` to the model it wraps. When it finds nothing, the
  catch-up model resumes the subscriptions made through itself. A subscription registered directly on such a wrapped
  model, and paused there, now stays paused after `start(true)`. In 0.34.0 the wrapped model's own `start(true)`
  resumed it, except when a subscription of the catch-up model was to replay on its resume, was being taken over or was
  being cancelled, since the catch-up model then resumed only its own. To run it, call `resumeSubscription(id)` on the
  wrapped model after the start, or implement `IntrospectableSubscriptions` on the wrapped model itself.

### What to do

Nothing, unless you wrote the wrapped subscription model yourself, or register subscriptions directly on a wrapped
model where `IntrospectableSubscriptions.findIn(..)` finds nothing. If the wrapped model's `start(true)` does work
beyond resuming its paused subscriptions, move that work into `start(false)`, or into `resumeSubscription(id)` when it
belongs to one subscription. If you register subscriptions directly on such a wrapped model, whether you wrote it or
another library did, then once the catch-up model's `start(true)` has returned, call `resumeSubscription(id)` on the
wrapped model for each of those subscriptions that `isPaused(id)` still reports paused. That holds after a `stop()`
too, since it pauses them. If the wrapped model is your own class, you can instead implement
`IntrospectableSubscriptions` on it, and the catch-up model's `start(true)` then resumes the paused subscriptions it
lists.

## A blocking catch-up's start, stop and resume from inside an action take effect once the action has returned

`start(..)` and `stop()` on the blocking `StreamCatchupSubscriptionModel`, `DcbCatchupSubscriptionModel` and
`CatchupSubscriptionModel` now run one at a time, together with `shutdown()`, and a `resumeSubscription(id)` runs alone
against all three. A `start(..)`, `stop()` or `resumeSubscription(id)` called from inside the action of a replay or a
live call of the same model returns at once and takes effect on another thread once the action has returned. See
[ADR 177](../architecture/decisions/0177-a-lifecycle-call-takes-effect-at-one-instant-as-in-some-serial-order.md).

If `cancelSubscription(id)` is in progress, `start(true)` can resume the other subscriptions while it waits for that
cancel. The resume stays pending even if the cancel takes longer than 10 seconds. If the cancel throws and the wrapped
model keeps that subscription paused, the start resumes it. A successful cancel removes the subscription, and a
shutdown drops any resume that still waits for the cancel.

`start(true)` skips the checkpoint read for a parked replay. If a replay parks while the start waits for a checkpoint
outside the model lock, the start stops waiting even after the 10-second preparation deadline. It runs the parked
replay from the position it already holds if the resume is still due.

The start can return while a deferred checkpoint read is still blocked if a pause, a successful cancel, another
resume, a stop or a shutdown takes off the queued resume. A successful cancel can do this before the start
finishes its turn.

When code running inside a start calls `start(true)` again, a subscription whose checkpoint read has returned can
resume while another read is still blocked. A pending resume continues after the outer start releases the model
lock. A pause, a successful cancel or a park can reach that subscription while the read is still blocked.

If another call holds the subscription's claim, the relaunch waits for it outside the model lock. If the replay is
gone and the wrapped model still holds the same subscription paused, the normal resume reads the checkpoint outside
the lock.

An explicit `resumeSubscription(id)` of an unknown or successfully cancelled id throws
`UnknownSubscriptionException` even while a concurrent `start(true)` finishes.

### Who is affected

Code that stops, starts or resumes a blocking catch-up model's subscriptions from the action of one of its
subscriptions. In 0.34.0 a `stop()` from a replay's action parked the replay and returned, and a `start(..)`, `stop()`
or `resumeSubscription(id)` from a live call's action ran before the action returned. A call to a model that wraps the
catch-up reaches it from inside the action too, so the
`stop()` of the `CompetingConsumerSubscriptionModel` that the blocking Spring Boot starter puts over its
`CatchupSubscriptionModel` is affected when the action calls it. A call from the action of a model that doesn't wrap
the catch-up is not affected.

### What changes

* A `start(..)` or `stop()` from the action of a replay or a live call returns at once, without waiting for another
  `start(..)`, `stop()` or `shutdown()` of the model, since the call under way can be waiting for that action to
  return. A lifecycle thread, shared by the models of one dispatcher, runs the call once the action has returned and
  no other of the three calls is under way. The calls of one action run in the order the action made them, and calls
  from two actions run in the order the actions returned. It doesn't run the call once a `shutdown()` has begun, and
  logs an `ERROR` naming the model when the call throws.
* A `resumeSubscription(id)` from the action of a replay or a live call returns at once as well, whether the model is
  stopped or runs. The lifecycle thread resumes the subscription once the action has returned, after the calls the
  action handed over before it, and starts the model first when the model is stopped and the subscription is paused.
  So `stop()` and then `resumeSubscription(id)` from one action leave the model running and the subscription resumed.
  The handle it returns starts once the lifecycle thread has resumed the subscription, so don't wait for it inside the
  action. What the resume throws there doesn't reach the action. The handle's `waitUntilStarted` throws it, and it is
  logged at `ERROR`. A resume from inside the action of a replay that a `cancelSubscription(id)` that threw ended no
  longer throws `IllegalStateException`. It resumes the subscription once that action has returned.
* A `pauseSubscription(id)`, `resumeSubscription(id, startAt)`, `cancelSubscription(id)`, `subscribe(..)` or
  `subscribePaused(..)` from an action that has already handed one of these calls over returns at once too, and takes
  effect after the calls handed over before it, so the calls an action makes take effect in the order it made them.
  So `start(false)` and then `subscribe(..)` from one action subscribe on a started model, and
  `resumeSubscription(id)` and then `cancelSubscription(id)` cancel the resumed subscription. A subscribe or a resume
  at a position returns a handle whose `waitUntilStarted` throws what the call threw, which is also logged at
  `ERROR`. What a handed `pauseSubscription(id)` or `cancelSubscription(id)` throws reaches neither the action nor any
  other caller, and is only logged at `ERROR`. A call for one subscription that the lifecycle thread has waited 10
  seconds for, such as one whose checkpoint storage doesn't answer, is withdrawn and changes nothing, unless it has
  entered its turn under the model's lock or taken the subscription's claim by then. Either way the calls handed over
  after it go on, and that is logged at `ERROR` too. One that isn't withdrawn takes effect once it finishes, after
  those calls. Made before the action hands a call over, these calls run at once as in 0.34.0.
* A resume queued by a handed `start(true)` is never withdrawn. A later `stop()`, a successful pause or cancel, or
  a new registration for the id prevents that resume from changing the subscription. While the start still owes a
  resume for a registered subscription, an explicit `resumeSubscription(id)` throws
  `SubscriptionAlreadyRunningException` unless a `stop()` has intervened.
* After a `stop()` from a replay's action, that replay delivers no further event once the action has returned, also
  when the lifecycle thread hasn't run the `stop()` yet. Other replays can go on to their next event until the
  lifecycle thread runs it. After a `stop()` from a live call's action, the wrapped model can go on delivering live
  events to the action until then. In 0.34.0 the wrapped model had stopped by the time `stop()` returned. The tests of
  this release run these calls over test models of the wrapped model, not over the MongoDB subscription models the
  Spring Boot starter sets up.
* A `stop()` of the `CompetingConsumerSubscriptionModel` from a replay's action keeps the subscription's lease on the
  node until the catch-up has applied the pause the `stop()` asked for, so no other node delivers the subscription
  while this node is still in the action. That has no time limit of its own, and lasts at least while the action
  runs. Each try that finds the pause not yet applied tries again after a backoff that starts at 100 milliseconds and
  doubles up to 2 seconds. The first try that finds it applied gives the lease up.
* A `start(..)`, `stop()` or `resumeSubscription(id)` from any other thread, made while a call an action handed over
  hasn't run yet, waits for it and takes effect after it. So when the action signals another thread to call `start(..)`
  or `resumeSubscription(id)` after its own `stop()`, the model ends up started. The call waits at most 10 seconds for
  the action to return, and then throws `IllegalStateException` and changes nothing. A `resumeSubscription(id)` waits
  only for an action of `id`, or for one that handed over a call for `id`, a `start(..)` or a `stop()`, so an action of
  another subscription that never returns doesn't keep `id` from resuming. A `resumeSubscription(id)` from a
  `CatchupListener` doesn't wait, since the call it would wait for can be waiting for the replay that runs the
  listener. It takes effect before that call, and when the model was stopped by then and the subscription is paused,
  it throws `IllegalStateException` and changes nothing, as `start(..)` does there.
* A `resumeSubscription(id)` from any other thread waits for a `start(..)`, `stop()` or `shutdown()` under way, and one of them made while the resume runs waits for it. So none of them takes effect
  between the moment the resume finds the model stopped or running and the moment it starts the model or the wrapped
  model resumes the subscription. A `stop()` from another thread made while a resume waits for a cancelled replay, up
  to ten seconds, waits that long too.
* A `start(..)` or `stop()` throws `IllegalStateException` with "Nothing was changed." in its message when called on a
  replay's thread outside the action, such as in a `CatchupListener`, or on a thread on which the model is in the
  middle of a call for one of its subscriptions.
* The public `stopReplay()` and `resumeReplay()` of `StreamCatchupSubscriptionModel` throw in the same places as
  `stop()`, and take effect after an action as `stop()` does. From any other thread they now wait
  for a `start(..)`, `stop()` or `shutdown()` under way. In 0.34.0 `resumeReplay()` only cleared the replay's stopped
  state.
* From an action, or from a thread on which the model is in the middle of a call for one of its subscriptions,
  `shutdown()` neither waits nor throws. It forgets the catch-ups at once, and returns before the wrapped model is shut
  down. The lifecycle thread shuts the wrapped model down once the action has returned and the calls it handed over
  before have run, and logs an `ERROR` naming the model when that throws. From any other thread it doesn't wait for the
  calls handed over, or for a `start(..)` or `stop()` from another thread that waits behind them, and then none of
  them changes anything. Apart from what the wrapped model's `shutdown()` throws, it throws `IllegalStateException`
  only once it has waited 10 seconds behind a wait for one subscription, or behind code the caller supplied, both
  described below. A `start(..)` under way resumes no subscription after the `shutdown()` began. Once the wrapped model's
  `shutdown()` has returned normally, a later `shutdown()` doesn't call it again. After one that threw, the next `shutdown()` calls it again. A `start(..)` after a `shutdown()`, with no handed call left to
  wait for, calls the wrapped model's
  `start(..)`, as in 0.34.0, and the next `shutdown()` calls its `shutdown()` again. In 0.34.0 every `shutdown()` called
  the wrapped model's `shutdown()`.
* Elsewhere, each of `start(..)`, `stop()` and `shutdown()` waits until one already under way on the model has
  returned. There are two exceptions, both for a `shutdown()` from outside an action. One is a `shutdown()` made while a
  `start(..)` is inside the wrapped model's `start(..)`. It calls the wrapped model's `shutdown()` without waiting for
  that start, since a wrapped model can hold its start until it's shut down, as a MongoDB subscription model retrying
  its start through an outage does, and then calls it once more after the start has returned.
* The other is a `shutdown()` made while the call under way has waited 100 milliseconds or more for one subscription,
  such as a `stop()` waiting for a replay whose checkpoint storage doesn't answer, or a resume that blocks in the
  wrapped model's `resumeSubscription(id)`. The `shutdown()` calls the wrapped model's `shutdown()` without waiting for
  that call, and goes on waiting for it. Most such waits give up after 10 seconds. When the wait and the `shutdown()`
  have both lasted 10 seconds, the `shutdown()` throws `IllegalStateException`. That happens for a wait with no time
  limit of its own, such as a resume that blocks in the wrapped model, and can happen for one that gives up at about
  the same moment. A thread of its own then shuts the wrapped model down once more after
  that call has returned, with no further call needed.
* A `shutdown()` made on the thread of a `start(..)`, from a `StartAt.dynamic(..)` function that start asks or from
  inside the wrapped model's `start(..)`, doesn't wait for the start either, since the start can't return before it.
  The start then doesn't call the wrapped model's `start(..)` after the `shutdown()`. When the `shutdown()` came from
  inside the wrapped model's `start(..)`, the start calls the wrapped model's `shutdown()` once more after that
  `start(..)` has returned, before the start itself returns, since the wrapped model may have started after all.
* A `stop()` made on the thread of a `start(..)` the same way takes effect at once, and the model ends stopped with
  the wrapped model stopped, as if the stop came after the start. The start resumes nothing after the `stop()`, and
  doesn't call the wrapped model's `start(..)` when the `stop()` came before it. When the `stop()` came from inside the
  wrapped model's `start(..)`, or from a method of the wrapped model the start calls after it, the start stops the
  model once more before it returns, since the wrapped model may have started after all. A `start(..)` made on the same
  thread after that `stop()` starts the model again, unless it throws and stops the model again, as a start does when
  the wrapped model's `start(..)` throws. The model then ends stopped as after the `stop()`. A start made after a
  `shutdown()` has returned handles such a `stop()` the same way. A `resumeReplay()` made on the same thread after the
  `stop()` lets replays run again, and the start then stops only the wrapped model once more. A `stop()` from a
  `CatchupListener` still throws `IllegalStateException` and changes nothing.
* Code the caller supplied, a `StartAt.dynamic(..)` function or a `CatchupListener`, can run under the model's lock.
  Two examples are the function a `start(true)` or a `resumeSubscription(id)` asks for a subscription with a
  dynamic start, and a listener that a `resumeSubscription(id)` calls when it relaunches a parked replay. The function
  of a subscribe handed over from an action runs without the lock. While such code runs there, each of the waits
  above on another thread ends once that code and the wait have both run for 10 seconds. A `start(..)`, `stop()`,
  `stopReplay()`, `resumeReplay()` or `resumeSubscription(..)` then throws `IllegalStateException` with "Nothing was
  changed." in its message. A `shutdown()` throws `IllegalStateException` too, but by then it has ended the catch-up
  replays and marked the model as shutting down. The wrapped model goes on running until that code returns, and is
  then shut down with no further call. A `start(..)`, `stop()` or `resumeSubscription(id)` made before that shutdown
  has returned changes nothing. That covers a `shutdown()` the Spring context makes while it closes.

### What to do

From an action, the call can stay where it is, but code after it in the action runs before the call takes effect, so
don't rely on the model being stopped or started, or on the subscription being resumed, there. Don't wait in the action for a call you asked another thread to
make after it, since that call waits for the action to return and throws after 10 seconds. An action that never
returns keeps the calls it made from taking effect. While it runs, a `start(..)`, `stop()`, `stopReplay()` or
`resumeReplay()` made on another thread throws `IllegalStateException` after 10 seconds and changes nothing, and so does
a `resumeSubscription(id)` for the action's own subscription or for one it handed a call for. A resume of any other
subscription goes ahead, unless the action handed over a `start(..)` or a `stop()`.

Don't wait in a `StartAt.dynamic(..)` function or a `CatchupListener` for a `start(..)`, `stop()`, `shutdown()` or
resume you asked another thread to make, since that call waits for the function or the listener to return and throws
after 10 seconds. That includes a listener the replay's thread tells when a replay runs again, and a `stop()` that
throws there has stopped the model all the same. No lifecycle call waits for the predicate given to
`andPersistCheckpointDuringCatchupPhaseWhen(..)`, so a call that predicate waits for goes ahead. When a `shutdown()` throws that way, the wrapped model is shut down once the function or the
listener has returned, so there's no need to call it again. A `shutdown()` you do call again doesn't shut the wrapped
model down a second time.

## A dynamic `StartAt.now()` over `ReactorDurableSubscriptionModel` fails when the wrapped model answers nothing

`ReactorDurableSubscriptionModel` starts a subscription whose `StartAt.dynamic(..)` function answers `StartAt.now()`
from where the feed was when `subscribe(..)` was called, as `globalCheckpointAsOfNow()` of the wrapped model answers it.
When the read answers nothing, the subscription doesn't start. `waitUntilStarted()` of the subscription `subscribe(..)`
returned fails with an `IllegalStateException`, and an `ERROR` is logged. In 0.34.0 the subscription started from
wherever the feed had reached when the wrapped model got it, and skipped what was written before that.

A read that fails is read again, with a `WARN` for each failed read, and the subscription waits without starting until a
read answers or a cancel of the id or a `shutdown()` ends the wait. When the read has failed before the hand-over to
the wrapped model waits for it, the hand-over reads again at once. After each failed read that the hand-over waited
for, it waits before it reads again. The first wait is between 100 and 150 milliseconds, and the waits about double
from there, up to 5 seconds, which the seventh wait is the first that can reach. When `globalCheckpointAsOfNow()`
throws instead of returning a `Mono`, nothing is read, and `waitUntilStarted()` fails with what it threw.

### Who is affected

A `ReactorDurableSubscriptionModel` over a model that manages named subscriptions and whose `globalCheckpointAsOfNow()`
can answer empty, with a subscription whose `StartAt.dynamic(..)` function answers `StartAt.now()`. That includes a
subscribe that waits for a checkpoint that a cancel of the id deleted to be written back.

A wrapped model of your own that breaks the contract of `CheckpointAwareSubscriptionModel.globalCheckpointAsOfNow()`
is affected too:

* When it throws a `RuntimeException` instead of returning a `Mono`, `waitUntilStarted()` now fails with what it threw.
* When the `Mono` it returns fails on every read, the subscription never starts, and a `WARN` is logged for each
  failed read.

In 0.34.0 the subscription started in both cases, unless the subscribe waited for such a write back.

`ReactorMongoSubscriptionModel` answers empty when MongoDB's reply to `hello` has no `localTime`, so such a subscription
doesn't start over it. It didn't start in 0.34.0 either. The model opened its change stream at the present with the same
request, and stopped the subscription with an `IllegalStateException` that says the reply has no `localTime`. A
subscribe that waited for such a write back read the position again after each failure instead, and neither started nor
failed. With `startWhenNoStartPositionCanBeRecorded(true)` the subscription is handed to the model as `StartAt.now()`.
It stops with that `IllegalStateException` when the model's own request gets a reply without `localTime` too, and
otherwise opens where the feed is then and skips what was written since `subscribe(..)`, as that setting accepts. When
MongoDB can't be reached, the read fails and is read again until MongoDB answers, and the same request to MongoDB failed
the subscription's opening at the present in 0.34.0 too. The model doesn't throw from `globalCheckpointAsOfNow()`. The
Spring Boot starter's `ReactorDurableSubscriptionModel` asks `ReactorMongoSubscriptionModel`, directly or through a
`ReactorCatchupSubscriptionModel`, so the same holds there.

### What to do

To keep the 0.34.0 behaviour, and accept that the subscription skips what was written between `subscribe(..)` and the
moment the wrapped model gets it, set `startWhenNoStartPositionCanBeRecorded(true)` on the config you pass:

```java
new ReactorDurableSubscriptionModel(wrappedModel, checkpointStorage,
        new ReactorDurableSubscriptionModelConfig(1).startWhenNoStartPositionCanBeRecorded(true));
```

The same setting lets a subscription from the subscription-model default start when no checkpoint is stored and the
read answers nothing.

Otherwise, let the subscribe fail and subscribe the id again once the wrapped model can answer. The id is free once
`waitUntilStarted()` has failed, so you don't need to call `cancelSubscription(..)` first.

The setting doesn't start a subscription over a model that throws, or whose `Mono` fails on every read. Make such a
model return a `Mono` instead of throwing. When no read again can give the position, complete the `Mono` empty. The
contract has that answer for a problem the model can't resolve, and over it the setting starts the subscription as
0.34.0 did. Fail the `Mono` only for a problem that a read again can resolve. For a subscription from a
`StartAt.dynamic(..)` function that answers `StartAt.now()`, `ReactorDurableSubscriptionModel` reads again after each
failure. For one from the subscription-model default, or from a function that answers
`StartAt.subscriptionModelDefault()`, it doesn't, so one failure fails its start when no checkpoint is stored.

### Why there is no recipe

The change is in what happens at runtime, and the code compiles unchanged. A recipe that turned on
`startWhenNoStartPositionCanBeRecorded` would accept the skipped events for you, for the subscription-model default
too, on every subscription.

## A dynamic `StartAt.now()` that the wrapped model refuses fails `waitUntilStarted()` instead of `subscribe(..)`

`ReactorDurableSubscriptionModel` hands a subscription whose `StartAt.dynamic(..)` function answers `StartAt.now()` to
a wrapped model that manages named subscriptions once it has read where the feed was at the call, which is after
`subscribe(..)` has returned. So when the wrapped model refuses the subscribe, for a filter it doesn't support for
example, `subscribe(..)` no longer throws. `waitUntilStarted()` of the subscription it returned fails with what the
wrapped model threw, and an `ERROR` is logged. A subscribe of an id that the wrapped model already reports still throws
`DuplicateSubscriptionIdException` at the call.

### Who is affected

Code that catches the wrapped model's refusal around `subscribe(..)` for such a subscription. A subscribe that waits
for a checkpoint that a cancel of the id deleted to be written back was handed over after the call in 0.34.0 already.

### What to do

Handle the refusal where you wait for `waitUntilStarted()`, as 0.34.0 already required for a subscription from the
subscription-model default. Keep handling `DuplicateSubscriptionIdException` at the call too, since it can come from
either place.

## A dynamic start position that throws fails `waitUntilStarted()` instead of the call

Where `ReactorDurableSubscriptionModel` drives a subscription itself, over a wrapped model that offers only the plain
`subscribe(filter, startAt)` primitive, it now asks a `StartAt.dynamic(..)` function on a thread of its own, after
`subscribe(..)`, `resumeSubscription(..)` or `start(boolean)` has returned. So what the function throws no longer comes
out of those calls. It fails `waitUntilStarted()` of the subscription, and an `ERROR` is logged. After a subscribe the
id is free to subscribe again, and after a resume or a start the subscription stays paused and can be resumed again.
A resume of a subscription whose function has not returned since an earlier start waits for that call to return
before it asks the function again, so `waitUntilStarted()` stays pending until then. Only the subscription that made
the call waits for it. After `cancelSubscription(..)`, a new `subscribe(..)` of the same id asks its own function at
once. `ReactorMongoSubscriptionModel` waits the same way for a subscription with an id. Both models log a `WARN` when a subscription starts to wait, and
again every 10 seconds while it waits. An id has at most two calls of its function that haven't returned, and the call
of a cancelled subscription counts until its function returns or throws. A `subscribe(..)` that finds two calls of its id that
haven't returned starts no thread. `ReactorDurableSubscriptionModel` keeps the subscription and waits, with the same
`WARN`, until one of those calls returns or throws, and then asks the function, so `waitUntilStarted()` stays pending
until then. A cancel of the subscription ends the wait. `ReactorMongoSubscriptionModel` fails the start with an
`IllegalStateException` that names the id, and restarts the subscription after a backoff, as it does when the function
throws.

### Who is affected

Code that catches what a dynamic start position throws around `subscribe(..)`, `resumeSubscription(..)` or
`start(boolean)` of such a model. A subscription that the model hands to a wrapped model that manages named
subscriptions is not affected, since the function is still asked during the call there.

### What to do

Call `waitUntilStarted()` on the subscription and handle the error there, as for a dynamic `StartAt.now()` that the
wrapped model refuses. After `resumeSubscription(..)` that is the subscription the resume returned, and after
`start(boolean)` it is the one `subscribe(..)` returned for the id. That one fails with what the function threw, and
as in 0.34.0 it doesn't complete when `start(boolean)` starts the subscription.

## A resumed MongoDB subscription waits for the action that ran when it was paused

`pauseSubscription(id)` and `stop()` on `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel` wait at most a
second for a running action. In 0.34.0 a `resumeSubscription(id)` or a `start(true)` after that could call the action
for the next events while the call from before the pause still ran, so two calls for one subscription ran at once and a
later event could be handled before an earlier one. A resumed subscription now opens its change stream and then waits,
with no deadline, until that call returns, before it calls the action again.

### Who is affected

Code that pauses or stops one of these models while an action can run for longer than a second, and then resumes it.
An action that pauses and resumes its own subscription is affected however short it is, since a pause from inside the
action returns at once. The resumed subscription calls the action again only once that call returns, so an action that
then waits until its subscription delivers never returns. In 0.34.0 it got the event. A
`CompetingConsumerSubscriptionModel` over one of them pauses and resumes its subscriptions as its lease moves, so it is
affected too.

### What changes

* While the earlier call runs, the resumed subscription calls the action for no event. An action that never returns
  holds the resumed subscription back for as long as it runs, where 0.34.0 delivered the events after it.
* `start(true)` returns, and `waitUntilStarted(..)` answers `true`, once the change stream has opened, without waiting
  for that call. `resumeSubscription(id)` returns without waiting for either.
* When MongoDB reports as the resumed change stream opens that the history is lost, the subscription waits for that
  call too, before it does anything about the loss. It counts as started once it waits, so `start(true)` and
  `waitUntilStarted(..)` don't wait for that call there either.
* A warning in the log names the subscription when it starts to wait, and another says how long it waited once the call
  returns.
* Under a `CompetingConsumerSubscriptionModel` the node whose subscription waits keeps the lease meanwhile, so no other
  node runs the subscription until the call returns or the subscription is paused on that node.
* The pause still returns after at most a second.

### What to do

Give an action that can block for good a timeout of its own, since a resume no longer gets past it. The code compiles
unchanged, and there is no OpenRewrite recipe, because no signature changes. Nothing stored changes.

## A subscription on a stopped MongoDB model asks for the present before subscribe returns

### Who is affected

You are affected if you call `subscribe(..)` on a `NativeMongoSubscriptionModel` or a `SpringMongoSubscriptionModel`
that is stopped, or call `subscribePaused(..)` on one, with `StartAt.now()`, no position, or a `StartAt.dynamic(..)`
position. A Spring model with `autoStartup` off is stopped until `start(..)` runs. `DurableSubscriptionModel`, the
blocking catch-up models and `CompetingConsumerSubscriptionModel` can call `subscribePaused(..)` on the model they
wrap, so a subscribe through them can be affected too.

### What changes

In 0.34.0 `subscribe(..)` returned at once and asked MongoDB where the present is on the model's executor. An event
written after `subscribe(..)` returned and before MongoDB answered was never delivered, although the javadoc of
`subscribePaused(..)` said the subscription gets the events written from the call on.

In 0.35.0 `subscribe(..)` asks MongoDB once on the calling thread, and records the answer before it returns. When
that attempt succeeds, an event written after `subscribe(..)` returns is delivered once `start(..)` or a resume opens
the change stream.

* While MongoDB can't be reached, `subscribe(..)` blocks until that one attempt fails. While no server can be
  selected, the driver ends the attempt after its server selection timeout, 30 seconds unless you set another. Once a
  server is selected, the attempt waits as long as the client's socket timeout or `timeoutMS` lets it.
* When that attempt fails, `subscribe(..)` throws the failure, a `MongoException` in practice, and the subscription
  id is free again. The model doesn't ask again, and the `RetryStrategy` doesn't retry the attempt, since an answer
  after `subscribe(..)` returned would skip what was written in between. An `Error` from the attempt is thrown the
  same way. In 0.34.0 `subscribe(..)` returned and the model retried on its executor.
* A `StartAt.dynamic(..)` position is the exception, since it can resolve to a checkpoint, such as the one
  `DurableSubscriptionModel` stored, and opening at a checkpoint doesn't ask MongoDB for the present. `subscribe(..)` logs the failure and returns. A position that
  resolves to a checkpoint opens there, and one that resolves to the present is refused when `start(true)` or a resume
  goes to open its change stream. `start(true)`, and `waitUntilStarted(..)` on the handle `subscribe(..)` or the
  resume returned, then throw an `UnsupportedStartAtException` with the failure as its cause. The subscription is
  removed from the model, so its id is free, and the listeners added through `addStartRefusalListener(..)` are told,
  as when MongoDB gives no position.
* On a running model `subscribe(..)` returns at once, as in 0.34.0, and its change stream asks MongoDB with the
  `RetryStrategy`. When the strategy gives up, the model doesn't ask again, and the start is refused the same way
  unless a dynamic position resolves to a checkpoint. In 0.34.0 the subscription stayed running with no change
  stream, and pausing and resuming it asked MongoDB again.
* The model's monitor isn't held during the attempt, so `stop()`, a pause and a cancel don't wait for it.
  `start(true)` can, because it waits for the change streams it opens, and one of those waits for the attempt. A
  change stream that a `start(..)` or a resume opens during the attempt waits for it to end, also when the resume
  was given a checkpoint. When the attempt fails, that change stream doesn't open, so the action isn't called for a
  subscribe that throws.
* `DurableSubscriptionModel` and the blocking catch-up models hold a lock for the subscription id while they subscribe,
  and so during the attempt too. A cancel or a resume of that id through `DurableSubscriptionModel` waits for the
  attempt. A cancel through a catch-up model waits up to its lifecycle wait and then throws an `IllegalStateException`.
* Apart from the give-up on a running model, a subscription on a running model, and one at a checkpoint or another
  fixed position, behaves as in 0.34.0.

### What to do

If you subscribe on a stopped model while MongoDB can be down, catch the failure `subscribe(..)` now throws and
subscribe again once MongoDB can be reached. If the subscribe runs on a thread that can't wait for the attempt, such
as a request thread with a short deadline, subscribe on another thread, or lower `serverSelectionTimeoutMS` on the
`MongoClient`. If you pause and resume a subscription after its retry strategy gave up asking for the present,
subscribe it again once the start is refused instead. The code compiles unchanged, there is no OpenRewrite recipe,
and nothing stored changes.

## A MongoDB subscription at the present is refused when the server gives it no position

`NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel` record a position for a subscription started at the
present before its change stream opens. A replica set and a sharded cluster send MongoDB's operation time with every
reply, and the models record that. On a server whose reply to `ping` has no operation time, the model logs a `WARN`,
reads the change stream once, and records the commit time of the event that read returns, or the resume token of an
empty read. A pause and resume, or a restart, before the first event then opens at that position, where 0.34.0 opened
at a later present and skipped what was written in between.

When that read returns neither an event nor a resume token, the subscription can't start at the present:

* `subscribe(..)` doesn't throw. On a stopped model it does the read before it returns, as
  [A subscription on a stopped MongoDB model asks for the present before subscribe returns](#a-subscription-on-a-stopped-mongodb-model-asks-for-the-present-before-subscribe-returns)
  describes.
* `waitUntilStarted(..)` on the handle it returned throws an `UnsupportedStartAtException`, and so does `start(true)`
  when it starts the subscription. The message says MongoDB gave neither an operation time nor a change stream
  position. The subscription is removed from the model, and the listeners added through
  `StartRefusalReportingSubscriptions` are told, as for a catch-up's checkpoint.
* A `resumeSubscription(id, StartAt.now())` does the read when the resumed change stream opens. When it gets neither,
  the subscription is held paused and stays in the model, `waitUntilStarted(..)` on every handle returned up to the held
  run throws the `UnsupportedStartAtException` until a resume starts it, and the listeners added through
  `StartRefusalReportingSubscriptions` are told through `handleHeldPaused(..)`, not `handleStartRefusal(..)`.
  `resumeSubscription(id)` reads the change stream again. A `StartAt.dynamic(..)` resume that resolves to the present as
  its change stream opens is held the same way.
* With `restartSubscriptionsOnChangeStreamHistoryLost` on, a restart from the present after the history was lost that
  gets neither holds the subscription paused. `isPaused(id)` answers `true`, an error in the log names it, the
  listeners are told through `handleHeldPaused(..)`, and `resumeSubscription(id)` reads the change stream again.
  `waitUntilStarted(..)` on every handle returned up to the held run, the one `subscribe(..)` returned and each one a
  resume returned, then throws the `UnsupportedStartAtException`, also when it answered earlier that the subscription
  started, until a resume starts it.
* Under a `CompetingConsumerSubscriptionModel` the node that holds a subscription paused this way holds it as if the
  user had paused it. It gives the lease back, so another node can get it, and doesn't compete for the lease again
  until `resumeSubscription(id)` is called on that node. A handle that waits for the held start throws once the lease
  is given back, or once the node finds that a resume or a cancel ended the hold first.

In 0.34.0 such a subscription opened at the present.

### Who is affected

Code that subscribes one of these models at `StartAt.now()`, at the model default, or at a `StartAt.dynamic(..)` that
resolves to one of those, on a MongoDB server that sends no operation time. A `StartAt.dynamic(..)` start does the read
at the subscribe whatever it resolves to, and when that read gives neither, it is refused if it resolves to the present
as its change stream opens. A `CompetingConsumerSubscriptionModel` over one of these models, which the blocking Spring
Boot starter always composes, forgets a subscription whose start is refused. Once every node that subscribed it has
been refused, the subscription runs on no node. A replica set and a sharded cluster aren't affected.

### What to do

Subscribe at a checkpoint instead, such as a `MongoOperationTimeCheckpoint` for the time to start from, and handle the
`UnsupportedStartAtException` where you call `waitUntilStarted(..)` or `start(true)`. The code compiles unchanged, and
there is no OpenRewrite recipe, because no signature changes.

The blocking Spring Boot starter waits for a subscription at `NOW` or `DEFAULT` to start by default, so on such a server
the exception can stop the application from starting, with no call of your own in the stack trace. Set
`startupMode = BACKGROUND` on the annotation to start the subscription in the background instead, or pass
`waitUntilStarted = false` to the Kotlin DSL's `subscribe(..)`. The refusal is then logged as an error and the
subscription is removed.

## A MongoDB subscription refuses a checkpoint with a missing operation time

`NativeMongoSubscriptionModel`, `SpringMongoSubscriptionModel` and `ReactorMongoSubscriptionModel` refuse a
`StringBasedCheckpoint` holding `{"operationTime":null}` before opening a change stream. The operation time
tells MongoDB where to start reading. Opening without it could skip events after the checkpoint.

For a subscription with an id, `subscribe(..)` throws `UnsupportedStartAtException` for a fixed checkpoint.
If a dynamic `StartAt` returns the checkpoint, `waitUntilStarted(..)` reports the exception and the start
ends without retrying. An unnamed reactor subscription reports the exception through its `Flux`. A
`canResumeFrom(..)` check also reports the exception before it asks MongoDB.

On the two blocking models, `resumeSubscription(id, startAt)` throws when a fixed checkpoint fails validation.
When the worker finds the invalid checkpoint, such as when a dynamic `StartAt` returns it,
`waitUntilStarted(..)` on the resume handle throws. The subscription stays paused.

If you pause a rewind before it opens a change stream, the rewind stays pending. This includes a dynamic rewind
paused after the model reads the present for it. `resumeSubscription(id)` retries the pending rewind.

While a rewind is pending, the start you pass to `resumeSubscription(id, startAt)` determines what happens if its
checkpoint is refused.

* A start that returns the pending dynamic `StartAt` itself ends the rewind if its checkpoint is refused.
* The earlier rewind stays pending if a start supplies the refused checkpoint directly or by calling
  `pending.get(ctx)`. A plain resume retries it and can report the same refusal. A start with a valid checkpoint
  bypasses the pending rewind.

If a plain resume retries the pending rewind and its checkpoint is refused, that refusal ends the rewind.
The subscription also stays paused if the supplier returns the refused checkpoint on a retry after the model
couldn't read a restart position from MongoDB following a loss of change stream history.

If the model gives up trying to dispatch a resume to its executor, it restores the prior paused state. If the call
already returned a handle, `waitUntilStarted(..)` throws the executor failure.

With no rewind pending after the refusal, `resumeSubscription(id)` tries to open at the checkpoint of the last event
the paused run finished handling. If an action is still running, the worker waits for it to return before choosing
where to open the stream. If the action throws, its event is eligible for delivery again.

The recovery handle can report started while the action is still running. This lets an action resume its own
subscription and wait for the handle before returning.

If MongoDB can open that checkpoint, delivery continues after it. If its history is gone, the outcome depends on
the restart setting and the listeners. [Outcomes when the checkpoint has expired](../runbooks/mongodb-subscription-refused-rewind.md#outcomes-when-the-checkpoint-has-expired)

A start at the present can skip events the subscription still needs to handle.
If you need to replay from the beginning, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

## The Spring Boot starters stop restarting a subscription whose history is lost

`occurrent.subscription.mongodb.restart-on-change-stream-history-lost` now defaults to `false` in the blocking and the
reactive Spring Boot starter. In 0.34.0 it defaulted to `true`, so a subscription whose position had fallen out of the
oplog restarted from the current time, and the events committed in between were never delivered. With the new default
the subscription fails instead. A subscription model you build yourself keeps the default it had.

### Who is affected

Applications that don't set the property, or its deprecated form
`occurrent.subscription.restart-on-change-stream-history-lost`, and have a subscription that the starter runs without a
catch-up subscription. With the default store capabilities every annotated subscription runs through a catch-up, which
doesn't read the property, see
[A subscription whose resume token is gone stops instead of restarting from now](#a-subscription-whose-resume-token-is-gone-stops-instead-of-restarting-from-now).

### What changes

| Starter | Exception |
|---|---|
| Blocking | [`StartPositionLostException`](#a-blocking-mongodb-subscription-refused-for-lost-history-throws-startpositionlostexception) |
| Reactive | [`HistoryLostException`](#a-reactor-mongodb-subscription-whose-history-is-lost-fails-with-historylostexception) |

When the history is already gone as the application starts, the outcome depends on `startupMode`:

* With `startupMode = WAIT_UNTIL_STARTED`, or with `startupMode` unset on a subscription that starts at `NOW` or
  `DEFAULT`, the application fails to start.
* With `startupMode = BACKGROUND`, the application starts and that subscription doesn't run. On the blocking starter
  the `competingConsumers` health indicator names `StartPositionLostException` as the failure of its id.

When the history is lost while the application runs, the subscription ends and the model frees its id.

### What to do

To get the 0.34.0 behaviour back, set the property to `true`, which accepts that the events between the lost position
and the restart are never delivered:

```properties
occurrent.subscription.mongodb.restart-on-change-stream-history-lost=true
```

To recover a subscription that failed, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

## A MongoDB subscription whose history is lost is refused when restarts are off

`NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel` ask their history-loss listeners before
applying `restartSubscriptionsOnChangeStreamHistoryLost`. The setting applies when every listener asked about
the loss returns normally without taking over or when none is asked.

With the setting off, which is the default on these models, the following happens.

* When MongoDB reports the loss as the change stream opens, or through a mongos with the change stream's first
  reply, `waitUntilStarted()` and `start(true)` throw an
  `UnsupportedStartAtException`, and so does `waitUntilStarted(..)` with a timeout, which answered `false` in 0.34.0.
  `startAt()` on the exception is the checkpoint whose history is gone, or the subscription's current start position
  when there is no checkpoint to name, which after a resume at a new position is that position. MongoDB's error, code 286 (`ChangeStreamHistoryLost`), is in its cause chain, and
  its message names the fixes below.
* The listeners added through `StartRefusalReportingSubscriptions` are told through `handleStartRefusal(..)`. A
  `CompetingConsumerSubscriptionModel` forgets the subscription on that node, as it does for any refused start.
* The id is free, so `subscribe(..)` with it works again.
* A loss on a later read, after the handle answered that the subscription started, tells the listeners and frees the
  id the same way. The original handle and every resume handle without a failure of its own throw
  `UnsupportedStartAtException` from their next `waitUntilStarted(..)` on. A
  `CompetingConsumerSubscriptionModel` handle asks the handle it wraps.

In 0.34.0 the model removed the subscription and released no waiter, so a `waitUntilStarted()` with no timeout never
returned, one with a timeout answered `false`, and `start(true)` returned.

If a listener throws before taking over and the retry strategy gives up, the worker stops without recording
a history-loss refusal. The id stays in `subscriptionIds()`, and `isRunning(id)` can still return `true`.
The [refused rewind runbook](../runbooks/mongodb-subscription-refused-rewind.md#listener-retries-that-give-up)
lists the log messages that identify this case.

Through a mongos, whatever `restartSubscriptionsOnChangeStreamHistoryLost` is set to, a subscription that opens at a
stored position, or at the position a resumed subscription read to, such as after a pause, `stop()` and `start(true)`,
or a competing consumer's lease takeover, now counts as started only once the change stream's first reply came, where
0.34.0 counted it as started as the change stream opened. On a quiet collection a wait can then take up to the
`maxAwaitTime` configured, or the server's default when none is, so a `waitUntilStarted(..)` with a shorter timeout
answers `false`. So does a subscription at the present that opens at the position `subscribe(..)` read for it, unless
its change stream opens right after that read on the first try. One made while the model was stopped and started later,
one resumed after a pause before its first reply, and one whose first try to open failed wait, since that position can
have left the oplog by then. A start at the present read right before the change stream opens counts as started as it
opens, which covers a `subscribe(..)` at `StartAt.now()` on a started model and a resume at `StartAt.now()`. So does
every start on a replica set, unless the model can't ask MongoDB whether it reaches it through a mongos. It then waits
for the first reply, as through a mongos, and asks again at the next start.

### Who is affected

Code that waits for one of these subscriptions to start with restarts after a loss of history off. The blocking Spring
Boot starter turns restarts off by default, so this reaches it unless it sets
`occurrent.subscription.mongodb.restart-on-change-stream-history-lost=true`. It waits for a subscription at
`NOW` or `DEFAULT` to start by default, so an application that runs one without a catch-up subscription, and whose
stored checkpoint is older than the oplog's history, can fail to start with the `UnsupportedStartAtException`. Set
`startupMode = BACKGROUND` on the annotation, or pass `waitUntilStarted = false` to the Kotlin DSL's `subscribe(..)`,
to start it in the background.

Code that waits with a timeout for a subscription that reaches a sharded cluster through a mongos and opens at a
stored position, at the position a resumed subscription read to, such as after a pause, `stop()` and `start(true)`, or
a competing consumer's lease takeover, or at a present that `subscribe(..)` read earlier than right before the change
stream opened, whatever `restartSubscriptionsOnChangeStreamHistoryLost` is set to. Give the wait a timeout with room
for opening the change stream and for its `maxAwaitTime`, or the server's default when none is set.

### What to do

To rebuild from the event store, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
Follow it even if the model has freed the id.

## A reactor MongoDB subscription whose history is lost fails with `HistoryLostException`

With `restartSubscriptionsOnChangeStreamHistoryLost` off, `ReactorMongoSubscriptionModel` now reports a change stream
whose history MongoDB no longer has with a `HistoryLostException`. `lostFrom()` on it is the position the subscription
had reached, and its cause is MongoDB's error, code 286 (`ChangeStreamHistoryLost`).

* A plain `subscribe(filter, startAt)` fails its `Flux` with `HistoryLostException`, where it failed with MongoDB's
  error before. When the model knows no position to name, the `Flux` still fails with MongoDB's error.
* A subscription with an id that no history-loss listener takes over ends and frees its id, as before. A
  `waitUntilStarted()` called after that fails with the `HistoryLostException`, also when the subscription had already
  started. Before, the model only logged the error, and the handle kept answering that the subscription had started.

### Who is affected

Code that uses `ReactorMongoSubscriptionModel` with restarts off and handles MongoDB's error from a plain
`subscribe(..)` `Flux`, such as an `onErrorResume` that matches a `MongoCommandException` with code 286. The reactive
Spring Boot starter turns restarts off by default, so this reaches it unless it sets
`occurrent.subscription.mongodb.restart-on-change-stream-history-lost=true`.

### What to do

Catch `HistoryLostException` from `org.occurrent.subscription.api.reactor` instead, and read MongoDB's error from
`getCause()` when you need it. Keep the MongoDB error handling as well for a subscription that can start without a
position, such as at `StartAt.now()`. To rebuild from the event store, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

## A blocking MongoDB subscription refused for lost history throws `StartPositionLostException`

With `restartSubscriptionsOnChangeStreamHistoryLost` off, `NativeMongoSubscriptionModel` and
`SpringMongoSubscriptionModel` refuse a subscription whose checkpoint the change stream history no longer has, and
`waitUntilStarted(..)` and `start(true)` throw the refusal. That refusal is now a `StartPositionLostException`, a new
subclass of `UnsupportedStartAtException` in `org.occurrent.subscription`. `lostFrom()` on it names the checkpoint the
history no longer reaches back to, and is empty when the subscription had no checkpoint to name. MongoDB's error, code
286 (`ChangeStreamHistoryLost`), is in its cause chain. The other refusals stay a plain `UnsupportedStartAtException`.

In the Spring Boot starter, this reaches a subscription that runs without a catch-up. With the default store
capabilities every annotated subscription runs through a catch-up, which refuses a lost stored position with
`CatchupCannotResumeException` as before. What each startup mode does with the refusal is unchanged. Under
`startupMode = BACKGROUND` the `competingConsumers` health indicator now names `StartPositionLostException` as the
failure of the refused id.

### Who is affected

Code that checks for the exact class, such as `isExactlyInstanceOf(UnsupportedStartAtException.class)` or a
comparison of `getClass()`. A `catch (UnsupportedStartAtException e)` still catches the refusal. Compiles unchanged.

### What to do

Match `StartPositionLostException` to tell a loss of history from the other refusals, instead of reading the message.
To rebuild from the event store, follow the
[recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

## A subscription handle throws once the model gives the subscription up

In 0.34.0 a `Subscription` handle kept answering `true` from `waitUntilStarted(..)` once its subscription had started,
also after a pause, a stop or a lost lock race. That still holds for those three. For a handle that
`NativeMongoSubscriptionModel` or `SpringMongoSubscriptionModel` returned, the following applies after history
loss when all listeners asked about the loss return normally without taking over or none is asked.

* With `restartSubscriptionsOnChangeStreamHistoryLost` off, a loss of the change stream's history on a later read
  refuses the subscription for good. The next `waitUntilStarted(..)` throws the refusal, an
  `UnsupportedStartAtException`, and so does every call after it.
* With `restartSubscriptionsOnChangeStreamHistoryLost` on, a restart from the present that gets no position holds the
  subscription paused. Each `waitUntilStarted(..)` throws the reason until a resume starts the subscription again.

If a listener throws before taking over and the retry strategy gives up, the model keeps the id without recording
a history-loss refusal. [Listener retry errors and recovery](../runbooks/mongodb-subscription-refused-rewind.md#listener-retries-that-give-up)

A cancel or a shutdown ends a hold and frees the id. A handle of a subscription that had started answers `true` again,
and one of a subscription that never started throws an `UnsupportedStartAtException` saying that the subscription was
cancelled while it was held paused and can be subscribed again with the same id.

A permanent refusal reaches the original handle and every resume handle without a failure of its own. A hold
reaches the handles returned up to the held run, so a handle a later resume returned answers for that later run. A
handle a `CompetingConsumerSubscriptionModel` returned over one of them asks the handle it wraps, so it throws too.
[ADR 181](../architecture/decisions/0181-a-subscription-handle-throws-once-the-model-gives-the-subscription-up.md) has
the reasons.

If a dynamic `StartAt` throws `UnsupportedStartAtException` for a catch-up checkpoint while a blocking resume is
opening the change stream, the model records the refusal and frees the id if that run is still marked running.
The original subscription handle and the resume handle throw the refusal once the id is free.

### Who is affected

Code that keeps a handle and asks it later, such as a readiness check that calls `waitUntilStarted(Duration.ZERO)`.
Where it got `true` in 0.34.0 for a subscription no node ran, it now gets the `UnsupportedStartAtException`.

### What to do

Catch `UnsupportedStartAtException` where you ask a kept handle, and treat it as a subscription that needs you to act,
as the exception's message says. Ask `isRunning(id)` on the model when you want to know whether the subscription runs
now, since a handle answers about its start.

## A blocking catch-up resume at a dynamic start uses the catch-up's answer

`resumeSubscription(id, startAt)` on `StreamCatchupSubscriptionModel`, `DcbCatchupSubscriptionModel` or the blocking
`CatchupSubscriptionModel` asks a `StartAt.dynamic(..)` function for the catch-up first, with or without checkpoint
storage, and the live model resumes at the start the function answered. In 0.34.0 the catch-up passed the `StartAt`
on unchanged, and the live model asked the function for itself.

A function that answers the same position for every model sees no change. A function that answers by
`SubscriptionModelContext`, with one position for the catch-up and another for the live model, now resumes the live
model at the catch-up's position. A live model that wraps another, such as `DurableSubscriptionModel`, is still asked
whether it starts at all, as at a subscribe. When the function answers `null` for the catch-up, the live model asks it
for itself, as in 0.34.0. To resume the live model at a position of its own, pass that position with
`StartAt.checkpoint(..)` instead of the dynamic start.

## A blocking catch-up refuses a resume at a position of a subscription that runs

`resumeSubscription(id, startAt)` on `StreamCatchupSubscriptionModel`, `DcbCatchupSubscriptionModel` or the blocking
`CatchupSubscriptionModel` throws `SubscriptionAlreadyRunningException` when the catch-up made the subscription and it
runs. It throws before it stores anything and before it asks a `StartAt.dynamic(..)` function. A subscription runs here
when it isn't paused, the replay its `subscribe(..)` started didn't end before the live model got it, and no replay that
`resumeSubscription(id)` started runs for it or is about to start to take over a live start the live model lost. That
includes one whose `subscribe(..)` replay still runs, and one the live model is still opening after `subscribe(..)`
returned, as the MongoDB models do. In 0.34.0 the catch-up passed such a resume on to the live model. The MongoDB
models threw `SubscriptionAlreadyRunningException` for a subscription they held, which is what the catch-up throws
now. While the `subscribe(..)` replay ran they didn't hold it yet, and threw `UnknownSubscriptionException`.

`RepositionableSubscriptions` already says that `resumeSubscription(id, startAt)` throws
`SubscriptionAlreadyRunningException` for a subscription that runs. A `catch` of that exception, of
`SubscriptionRefusedException` or of `IllegalArgumentException`, which it extends, catches it. A `catch` of
`UnknownSubscriptionException` no longer catches a resume during the `subscribe(..)` replay. A subscription you pause
while its `subscribe(..)` replay runs isn't refused this way. The live model doesn't hold it until that replay hands
over, so a resume at a position before then still throws `UnknownSubscriptionException` from a MongoDB model, as in
0.34.0.

## A catch-up marker on the reactor stack is a position to resume after

This applies to the reactor `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` and `DomainEventFeed` when you
give them a `CheckpointStorage` for the catch-up marker. It also applies to every `@Projection` with `source = PUSH` in
the reactive Spring Boot starter, unless it sets `catchup = NONE`. The starter builds the push model with the
application's `CheckpointStorage` bean, so you never pass one yourself. The blocking ones, and every `@Projection` or
`@Saga` with `source = PUSH` in the blocking starter, keep the 0.34.0 meaning. A `position:<n>` marker means the
catch-up finished, and a start that finds it skips its replay. The blocking `CatchupThenPushSubscriptionModel` also saves an
`unconfirmed:position:<n>` value first, and a start that finds that one replays the whole history, see
[Unconfirmed catch-up markers and 0.34.0 nodes](#unconfirmed-catch-up-markers-and-0340-nodes). Their cancel changes
too, see [A blocking cancel no longer promises a rebuild](#a-blocking-cancel-no-longer-promises-a-rebuild).

In 0.34.0 a stored marker meant that the history had been read in full, and a catch-up that found it went live without
a replay. In 0.35.0 a reactor catch-up start that reads a stored position replays the events after it. See "What a
reactor catch-up start replays" in
[ADR 179](../architecture/decisions/0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md#what-a-reactor-catch-up-start-replays)
for what a start reads, replays and stores, and the cases that change it. ADR 179 also says why the blocking stack
keeps the 0.34.0 marker.

What you see:

- A restart can replay events the projection handled live before it. The cache that removes duplicates is in memory,
  so the projection applies those events again. Delivery was already at least once, so a projection that applies an
  event twice with the same result as once needs no change.
- `catchUp()` on a feed with a stored marker replays the events after it, where 0.34.0 went straight to live.
- A `@Projection` with `source = PUSH` waits for its catch-up at startup unless it sets `startupMode = BACKGROUND`, and
  the marker is stored only once the replay is done. In 0.34.0 a start that found a stored marker went live at once,
  and now it replays the events after the marker first. When the replay takes longer than a startup probe, such as a
  Kubernetes one, allows, the probe can restart the application before the marker is written, and the next start can
  replay those events again. Set `startupMode = BACKGROUND` so the application starts while the catch-up runs.
- On `CatchupProjectionFeed` and `DomainEventFeed`, where a catch-up can run again after `goLive()`, a catch-up can
  leave the stored marker as it was while an event that the feed's own handler or callbacks fed back waits to be
  handled. A handler that feeds back an event whenever it handles one, under steady live traffic, can then keep the
  marker from moving on, so later starts replay more. `CatchupThenPushSubscriptionModel` runs each catch-up before its
  subscription goes live, so it doesn't meet that cost.
- When a reactor feed or push model runs on more than one replica, an event a handler writes to the event store and
  feeds back needs a durable path of its own. Either your forwarder publishes it to the broker queue the listener
  reads, as it does for any other written event, or the handler feeds it again whenever the event that triggered it is
  delivered again, also when the write is already stored. Replicas share the catch-up marker, so another replica's
  catch-up can store a marker at or above an event this replica fed back and has not handled yet. Without either path,
  a feed or push model that runs on more than one replica can lose such an event, and
  [ADR 179](../architecture/decisions/0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md)
  lists when in "Fed-back events on the reactor stack". 0.34.0 has the same gap.
- `cancelSubscription(id)` still deletes the marker, after it cancels, and the `Mono` it returns completes once the
  delete is done. A later subscribe of the id can still resume after a stored marker, and "What a reactor catch-up
  start replays" in ADR 179 says when. A marker from an earlier filter can skip events the new filter matches.
  Follow the [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
- A catch-up that reads a checkpoint stored under the subscription id takes it as its marker. When something other
  than a catch-up stored it, such as a durable subscription that used the id before it moved to `source = PUSH`, and
  it is not a position, that catch-up fails with an `IllegalStateException` that names the id. 0.34.0 took any stored
  checkpoint as a finished catch-up and skipped the replay. A failed catch-up
  does not delete that checkpoint, but the push model's `cancelSubscription(id)` does. When a durable checkpoint is a
  position, a catch-up can resume after it and replace it. So don't share a subscription id between a durable subscription and a catch-up-then-push model,
  `CatchupProjectionFeed` or `DomainEventFeed`, on either stack.
- `ReactiveReplayAware`, and a `ReplayAware` view on a reactor feed, hear `replayStarted()`, `replayCompleted()` and
  `replayAbandoned()` only for a replay from the beginning, as in 0.34.0. A replay after a marker delivers its events
  the way the live feed does, without those calls. A `CatchupListener` on the reactor push model follows the same rule,
  and hears `catchupStarted`, `historyRead` and `alreadyDeliveredByReplay` only for a replay from the beginning. In
  0.34.0 it heard `catchupStarted` on every start, and the applied-append recorder of the reactive Spring Boot starter
  deleted its records then, so a wait for an append applied before a restart could time out. The next start of the id,
  whether it replays from the beginning or resumes after a marker, first sends `historyRead` for a catch-up the listener
  heard start and that a stop, a cancel or a failure cut short, so the listener stops waiting for it. A catch-up a
  shutdown cuts short gets no `historyRead`. A listener of your own that counted on hearing every start needs a look.

0.34.0 wrote the marker only after a replay from the beginning, and a 0.34.0 start that found it skipped its replay and
never wrote it again. The first 0.35.0 start that reads that marker resumes after it, so for an id that has run for
long it can replay most of the history. That replay sends no replay callbacks, so a view that batches its writes during
a replay, such as the one `Projections` builds, reads and writes once per event through it, and the applied-append
recorder writes a record for each append the projection applies. Plan for that replay, and set
`startupMode = BACKGROUND` when a startup probe could cut it short. A 0.34.0 node that reads a marker 0.35.0 stored
skips its replay, as it always did. For a `position:<n>` marker that needs nothing more on either side. An
unconfirmed marker does, as the next part says.

### Unconfirmed catch-up markers and 0.34.0 nodes

Some 0.35.0 classes save a catch-up marker twice, first as `unconfirmed:position:<n>` and then as `position:<n>`. Both
`CatchupThenPushSubscriptionModel`s do that, and so do the reactor `CatchupProjectionFeed` and `DomainEventFeed`. It
includes every `@Projection` or `@Saga` with `source = PUSH` in the Spring Boot starters, unless it sets
`catchup = NONE`. These classes replay the whole history when they find the unconfirmed value. 0.34.0 only asks whether
a marker exists, so a 0.34.0 node, blocking or reactor, reads that value as a finished catch-up, skips the replay and
can miss events. The blocking `CatchupProjectionFeed` and `DomainEventFeed` in 0.35.0 save only `position:<n>` and read
any stored value as a finished catch-up.

On the blocking `CatchupThenPushSubscriptionModel` the unconfirmed value stays stored in these cases:

- The first save stores it and then throws, so the catch-up fails.
- The second save fails without storing. When it fails with an exception, the subscription goes live anyway and logs a
  `WARN`.
- The process stops between the two saves.
- The store loses the second save after accepting it, for example in a Redis failover.
- The store applies a first save late, after the second save or after a cancel deleted the marker.

The next 0.35.0 start of the id on the blocking stack then replays the whole history, and the handler applies those
events again, because delivery is at least once.

The reactor stack saves the unconfirmed value before it delivers the live events it held during the replay, and
`position:<n>` after them. The unconfirmed value is therefore stored for as long as that delivery takes, and it stays
when the second save never happens, unless something deletes the marker.

Upgrade the nodes that run these subscriptions and feeds with a stop-then-start deploy. Stop every such 0.34.0 node
before any 0.35.0 node starts. A 0.34.0 node reads the marker when it starts a catch-up, so one restart of a 0.34.0 node
during a rolling deploy is enough to skip a replay.

To roll back to 0.34.0:

1. Stop every 0.35.0 node that runs these subscriptions and feeds, and wait until each of those processes has exited.
2. Establish that your store has applied or dropped every write those processes sent. A store can apply a write after the
   process that sent it has exited. If you can't establish this, don't continue with these steps. Rebuild under new
   subscription ids instead, as described after the list of stores below.
3. Delete each marker whose value starts with `unconfirmed:`.
4. Confirm that those deletes survive a failover of your checkpoint store, as described for your store below. A failover
   that loses a delete brings the marker back, and a 0.34.0 node then skips that replay. If you can't confirm it, don't
   continue with these steps. Rebuild under new subscription ids instead, as described after the list of stores.
5. Right before you start the first 0.34.0 node, look for `unconfirmed:` values again. Delete any you find, confirm
   those deletes the same way, and look once more.
6. Start the 0.34.0 nodes. A catch-up whose marker you deleted replays the whole history, and the handler applies those
   events again.

Where to find the markers depends on your `CheckpointStorage`:

- `NativeMongoCheckpointStorage`, `SpringMongoCheckpointStorage` and `ReactorCheckpointStorage` keep one document per
  subscription id, with the id in `_id` and the value in `checkpoint`. In the commands below, replace `COLLECTION` with
  the name of the collection your storage uses. When you create the storage yourself, that's the collection you give it.
  The Spring Boot starters create a storage only when your application has no `CheckpointStorage` bean, so a bean of your
  own decides where the markers are. The starter's storage picks its collection from two properties:

  | `occurrent.subscription.mongodb.collection` | `occurrent.subscription.collection` (deprecated) | Collection                          |
  |---------------------------------------------|--------------------------------------------------|-------------------------------------|
  | not set                                     | not set                                          | `subscriptions`                     |
  | set                                         | not set                                          | the `mongodb.collection` value      |
  | not set                                     | set                                              | the deprecated property's value     |
  | set                                         | set to the same value                            | that value                          |
  | set                                         | set to another value                             | none (`IllegalStateException`)      |

  ```javascript
  db.getCollection("COLLECTION").find({ checkpoint: /^unconfirmed:/ })
  db.getCollection("COLLECTION").deleteMany(
    { checkpoint: /^unconfirmed:/ },
    { writeConcern: { w: "majority", j: true } }
  )
  ```

  With this write concern, a majority of the replica set has the delete in its on-disk journal before the command
  returns. If the command fails, treat the delete as unconfirmed.

  The in-memory storage engine has no journal, and a replica set with a voting member on it has to set
  `writeConcernMajorityJournalDefault` to `false`. A majority delete can still roll back on such a replica set, so you
  can't confirm it there.

- `SpringRedisCheckpointStorage` keeps the value under a key named after the subscription id. Call
  `read(subscriptionId)` for each of your ids, and `delete(subscriptionId)` for one whose value starts with
  `unconfirmed:`.

  `WAIT` can't confirm these deletes for step 4. The [Redis documentation](https://redis.io/docs/latest/commands/wait/)
  says that a failover can still lose a write that several replicas have acknowledged. Unless you can establish by other
  means that a delete survives a failover in your deployment, rebuild your read models under new subscription ids, as
  described after the list of stores. Until you can, don't roll back sagas and other subscriptions that don't build a
  read model.
- `InMemoryCheckpointStorage` keeps the markers in the memory of one process, so there's nothing to delete.
- With a `CheckpointStorage` of your own, find and delete the markers as for Redis, and check `asString()` of what
  `read` returns. Confirm the deletes in the way your store supports. If it has none, treat them as unconfirmed.

When you can't establish that every write has been applied or dropped, or can't confirm that the deletes survive a
failover, rebuild each of these read models on 0.34.0 under a new subscription id, as in
[Fresh state under a new subscription id](../runbooks/mongodb-subscription-refused-rewind.md#fresh-state-under-a-new-subscription-id).
Register only the new ids on the 0.34.0 nodes. A marker under an old id then isn't read, whether it was written late or a
failover brought it back. So you don't have to wait for the old markers where the runbook's first step asks you to verify
that checkpoint writes have finished. The runbook covers read models. For a `@Saga`, or another subscription that doesn't
build a read model, don't roll back until you can establish that the writes are done and confirm the deletes.

## A blocking catch-up holds live events until it has delivered what it held

A blocking `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` or `DomainEventFeed` holds the live events that
arrive while it replays and delivers them once the replay ends. In 0.34.0 it went live before it delivered them, so a
live event that arrived then could reach the handler ahead of an older held one. It now goes live once it holds
nothing, and a live event that arrives meanwhile waits behind the held ones.

There is nothing to change for most applications. A listener that calls `acceptOrDefer(..)` gets `DEFERRED` until
the catch-up has delivered what it held, and has the broker deliver the event again, as it already does during the
replay. A write to the in-memory event store that reaches a `CatchupThenPushSubscriptionModel` meanwhile waits on the
writing thread until the catch-up has gone live, stopped or failed, so the catch-up goes live however fast events are
written. Don't write to the event store while holding a lock that the handler takes, since the write and the handler
then wait for each other. A handler that waits for another thread's write to the event store, such as a write it
submits to an executor and then waits on, waits forever the same way. A write never waits like this when the model reads
from that same in-memory event store, since
[the subscription then reads the store itself](#a-catch-up-subscription-on-an-in-memory-event-store-reads-the-store-itself).
`isReadyForLiveDelivery(..)` on the model or the feed answers `false` for that time too, so a RabbitMQ or Kafka source
wired with `readinessSource(..)` stays paused until the catch-up holds nothing.
A projection that calls `acceptAndWait(..)` on its own feed while it applies an event gets an `IllegalStateException`
for a held event, as it already did during the replay.
A projection, view, event ID extractor or handler of a blocking catch-up feed or subscription that calls
`acceptAndWait(..)` on another blocking feed gets an `IllegalStateException` while that other feed isn't live. In 0.34.0 the call waited for that
feed's catch-up, or applied the event at once while the feed delivered what it held, and two catch-ups whose handlers
fed each other this way could wait for each other forever. The call stays refused.
Code that lets the refusal escape while it applies a replayed event, or one its catch-up held, can fail that catch-up
for good, and its feed or subscription then refuses every later event. Feeding the event from another thread instead
can lose it, since nothing feeds it again when that call throws. In 0.34.0 the refusal of a call from the feed's own
projection said to feed the event from another thread, so change code that followed it.
[Writing a refused event to the event store](https://occurrent.org/docs/layer-0/push-subscription/#writing-a-refused-event-to-the-event-store)
says what to do instead.

A `goLive()` on a `CatchupProjectionFeed`, a `goLive(id)` on a `DomainEventFeed`, and a `catchUp()`, `catchUp(id)` or
`catchUpAll()` that finds the catch-up marker already written wait until the feed is live when they're called while
the feed delivers what it held or writes its marker. In 0.34.0 they returned at once then. So application code that
makes one of these calls while holding a lock that the projection takes now waits forever when the feed delivers a
held event to the projection, since that delivery waits for the lock. Release the lock before the call, or make the
call from another thread without waiting for it while you hold the lock. A call from the projection, view or handler of
another blocking feed or catch-up subscription doesn't wait for that delivery, as in 0.34.0.

## A full live buffer fails a blocking catch-up push subscription

A blocking `CatchupThenPushSubscriptionModel` over an event store that pushes its writes to it, such as the in-memory
event store, holds up to `maxBufferedEvents` live events until its catch-up has delivered them, 100,000 by default.
In 0.34.0 an event written once that buffer was full was refused to the writer, the catch-up went on and wrote its
marker, and the subscription never got the event. The catch-up now fails instead, writes no marker, and the
subscription refuses every later event. A `PushObserver` is told `REFUSED` for the event that found the buffer full,
where 0.34.0 told it `NOT_DELIVERABLE`. None of this applies when the model reads from that same in-memory event store,
since [the subscription then reads the store itself](#a-catch-up-subscription-on-an-in-memory-event-store-reads-the-store-itself)
and holds no live events.

The write that found the buffer full, and every later write to the in-memory event store of an event the subscription
would receive, throws once the store has committed the event. Don't retry those writes. The live events the
subscription held before the buffer filled up were reported `DELIVERED` to a `PushObserver` when they were held, and
the failed subscription never delivers them.

An event that finds the buffer full before the replay has started fails the catch-up too. The replay reads that event
from the store, but a projection that records its appends never records that event's append, so `waitUntilApplied`
would time out for it. Once the replay has ended, a write waits for the catch-up to deliver what it held instead of
adding to the buffer, unless a handler makes it, as [the section above](#a-blocking-catch-up-holds-live-events-until-it-has-delivered-what-it-held)
describes.

See the [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).

## A write to a stopped blocking catch-up subscription throws

A blocking `CatchupThenPushSubscriptionModel` over the in-memory event store gets every write through the store's
listener. In 0.34.0 a write that reached a subscription whose catch-up had been stopped before it went live returned
normally, and the subscription dropped the live event. The next replay read the event from the store and applied it,
but a projection that records its appends never recorded that write's append, so `waitUntilApplied` for it timed out.

The write now throws once the store has committed the event, with a message that says the subscription was stopped
before it went live. A `PushObserver` is told `NOT_DELIVERABLE` for that event, where 0.34.0 told it `DEFERRED`. A
write to the in-memory event store can throw this way:

* while the subscription waits 100, 200 and 400 ms to retry a catch-up that failed on an interrupted thread,
* after it gave those retries up, until `resumeSubscription(id)` or `start(true)` replays again,
* right after `resumeSubscription(id)` or `start(true)`, until the replay that call starts has begun.

A write made while the model is stopped, or while the subscription is paused, doesn't reach the subscription and still
returns normally, as in 0.34.0. When the model reads from that same in-memory event store, no write throws this way,
since the subscription then reads each write from the store itself.

Don't retry a write that threw this way, since the store already has the event and a retry stores it twice. The
subscription's next replay delivers the event. If a listener of yours feeds several models in turn, the throw from one
of them stops the models after it from getting the write, so call each one in its own `try` and rethrow once all of them
have had it.

## A blocking catch-up stopped while it delivers what it held ends there

A blocking `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` or `DomainEventFeed` delivers the live events it
held during its replay before it writes the catch-up marker. In 0.34.0 a `stopCatchUp()` that came after the last
replayed event still let a feed write its marker, and a `stop()` that came then still let a subscription deliver every
held event and go live. The catch-up now looks for a stop before each held event and once more right before it goes
live, and a stop it finds there writes no marker.

There is no code to change. The next catch-up replays the history the stopped one would have marked, and the held
events the stopped one kept reach the handler from that replay or after it. They reach it once while that replay's
de-dup cache, sized by `dedupCacheSize`, still holds them.

## A recording callback that throws fails only its own event on a blocking catch-up

A blocking `CatchupThenPushSubscriptionModel`, `CatchupProjectionFeed` or `DomainEventFeed` calls
`alreadyDeliveredByReplay(..)` on its `CatchupListener` or `ReplayAware` view for a live event its replay already
applied, so a recording projection can write down the append the event came from. In 0.34.0 a throw from that call for
an event held during the catch-up failed the whole catch-up, so it wrote no marker and refused every later event. Now
the throw fails that event alone. A feed's `acceptAndWait(..)` for it throws, and a subscription logs a warning. The
catch-up delivers the rest, goes live and writes its marker. A recording projection keeps the append the event came
from and records it on its next delivery or `pollForClear()` call, so a `waitUntilApplied(..)` for it answers `true`
once that write succeeds.

There is no code to change, unless an application relied on a recording failure to fail the catch-up. A projection
that has to stop on such a failure now sees it through the `acceptAndWait(..)` that throws, or through the warning
on a subscription.

## The reactor `HistoryLossReportingSubscriptions` gains a method

`HistoryLossReportingSubscriptions` in `org.occurrent.subscription.api.reactor` gains an abstract method:

```java
Flux<CloudEvent> subscribeFailingOnHistoryLoss(@Nullable SubscriptionFilter filter, StartAt startAt);
```

A class that implements the interface doesn't compile until it implements the method. The reactor catch-up
subscriptions read their live phase through it, so they stop instead of skipping events when the history is lost
after the subscription has read events.

### What to do

Implement it so that the returned `Flux` fails with `HistoryLostException` whenever your model loses the history it
reads from, as it opens or later, and so that your model never restarts the subscription from the current time.
Retrying another error from the position the subscription has read to is fine. Set `lostFrom` to
the position the subscription had read to, or to the position it opened at when it has read nothing. There is no
default implementation, because a model that can't report a later loss would let a catch-up subscription skip events
without saying so. The rewrite recipe doesn't add the method, since it has to be written for your model.

## The MongoDB starter adds two health contributors for competing consumers

With `spring-boot-health` on the classpath, the MongoDB Spring Boot starter adds the health contributors
`competingConsumers` and `competingConsumerLeases`. Spring Boot reports `/actuator/health` as down when any contributor
is down, so the overall status can be down in cases where 0.34.0 reported it up.

### Who is affected

An application on `occurrent-mongodb-spring-boot-starter` with Spring Boot Actuator, when something acts on the overall
status of `/actuator/health`, such as a load balancer or a Kubernetes probe pointed at that path. A probe on
`/actuator/health/liveness` or `/actuator/health/readiness` is not affected, because neither contributor is in those
groups.

### What changes

`competingConsumers` has one component per subscription id, and `competingConsumerLeases` one per
`SpringMongoLeaseCompetingConsumerStrategy` bean. A component is down in these cases:

| Contributor | Down when | Up again when |
| --- | --- | --- |
| `competingConsumers` | The wrapped model refused to start the subscription after `subscribe` returned, so the subscription was given up. | The id is subscribed again or cancelled. |
| `competingConsumers` | The wrapped model refused to start or resume the subscription from its position, so it's held paused. | The subscription is resumed. |
| `competingConsumers` | A call to the lease strategy or the wrapped model failed, and the model keeps trying it. | A try succeeds. |
| `competingConsumerLeases` | The latest lease refresh attempt failed, for example because MongoDB refuses writes. | A refresh attempt refreshes every lease. |

A node on standby, a subscription you paused and a stopped model are up. The details of a component that is down
include the failure and since when it has been failing. When two `CompetingConsumerSubscriptionModel`s use the same
subscription id, its component is down when one of them reports a failure.

### What to do

Nothing, if a node should report down in these cases. To leave one out, set
`management.health.competingconsumers.enabled=false` or `management.health.competingconsumerleases.enabled=false`. To
change what one reports, declare your own `HealthContributor` bean named `competingConsumers` or
`competingConsumerLeases`, which replaces the starter's.

`CompetingConsumerSubscriptionModel#competingConsumerStatus(subscriptionId)`, and `leaseRefreshFailure()` on
`SpringMongoLeaseCompetingConsumerStrategy` and `NativeMongoLeaseCompetingConsumerStrategy`, return the same information
to code of your own. The
code compiles unchanged, there is no OpenRewrite recipe, and nothing stored changes. See
[ADR 183](../architecture/decisions/0183-a-competing-consumer-reports-its-status-and-the-mongodb-starter-turns-it-into-health.md).

## `CompetingConsumerStrategy.hasLock` returns without waiting for other strategy calls

A competing consumer status read can call `hasLock` while `unregisterCompetingConsumer` runs for the same consumer.
The `hasLock` javadoc asks a strategy to return without waiting for another call to the strategy to finish.

### Who is affected

An application with its own `CompetingConsumerStrategy` whose `hasLock` waits for another call to the strategy, for
example because both take the same lock. The MongoDB lease strategies need no change.

### What to do

Answer `hasLock` from memory without waiting, as the MongoDB lease strategies do. If you keep the wait, a status read
and the health response wait as long as `hasLock` does.

The code compiles unchanged, there is no OpenRewrite recipe, and nothing stored changes.

## A record pattern over `PositionBackfillResult` stops compiling

`PositionBackfillResult`, which `PositionBackfill.run()` returns, gains `streamsReordered` as its 4th component. It is
the number of streams whose positions the backfill has put back in stream version order, as
[the runbook](../runbooks/position-backfill.md) describes.

```java
// Before, stops compiling
case PositionBackfillResult(var eventsPositioned, var seededCounterTo, var completed) -> ...

// After
case PositionBackfillResult(var eventsPositioned, var seededCounterTo, var completed, var streamsReordered) -> ...
```

Add the 4th binding by hand, in an `instanceof` pattern too. There is no OpenRewrite recipe for this. The three-argument
constructor still compiles and sets `streamsReordered` to 0.

## The snapshot stores and PositionBackfill retry a failing MongoDB call

`SpringMongoSnapshotStore`, `ReactiveSpringMongoSnapshotStore` and `PositionBackfill` accepted no retry strategy in 0.34.0, so the
first failing call to MongoDB, for example during a failover, reached the caller. In 0.35.0 each retries, by default, a call that fails
with a failure that can pass on its own, such as a lost connection, a server selection timeout or a primary that stepped down.
The snapshot stores retry a read and a delete but not a save. MongoDB can apply a save and still answer with an error, and a
save sent again would bring back a snapshot that a delete in between, such as a reset's, removed.

A refused command or a failed login is not retried, and neither is a `MongoOperationTimeoutException`, which the driver throws
when the `timeoutMS` you set on the client runs out. On a client that sets `timeoutMS`, 0 included, the driver throws one for
every server selection timeout too, so on such a client a server selection timeout is not retried. A `timeoutMS` of 0 sets no
limit on the whole call, but server selection still stops after `serverSelectionTimeoutMS`, 30 seconds unless you set another.

The snapshot stores try a read or a delete up to 10 times and wait between attempts with a backoff from 100 milliseconds up to 2 seconds.
The blocking store waits 11.1 seconds in all, and the reactive store adds random jitter to each wait, so its total differs
from call to call. Each attempt can also take as long as the client's server selection timeout, 30 seconds unless you set
another. On a client without `timeoutMS`, a read or a delete made while MongoDB can't be reached then fails after about 5 minutes,
where 0.34.0 failed after about 30 seconds. On a client that sets `timeoutMS`, it fails at the first server selection timeout.

On a client without `timeoutMS`, a `PositionBackfill` with the default strategy retries until MongoDB answers, because it is a one-off job that should
survive a failover. A connection string with a host nobody answers on or a replica set name no member has looks the same as
a server that is down, so a backfill started with it retries, with a warning about every 32 seconds, until you stop it.
On a client that sets `timeoutMS`, the first server selection timeout ends a run with the default strategy, and running it again resumes from its checkpoint.
A retried call in `PositionBackfill` can reserve a position that it then does not use, so the positions can have gaps. It never reuses one.

### Who is affected

- Code that built one of the three with the old constructor and relied on the first failure reaching it, for example a
  command that fails fast while MongoDB is down.
- Applications on `occurrent-mongodb-spring-boot-starter` or `occurrent-mongodb-reactive-spring-boot-starter` with a
  `@Snapshot` that names no store while the application declares no `SnapshotStore` bean. The starter builds that store with
  the default retry.
- Scripts that run `PositionBackfill` and expect it to exit with an error when MongoDB can't be reached.

### What to do

Pass your own strategy to the new constructor. `RetryStrategy.none()` gives the 0.34.0 behaviour to the blocking store and
`PositionBackfill`:

```java
new SpringMongoSnapshotStore<>(mongoOperations, State.class, "snapshots", RetryStrategy.none());
```

For the reactive store, pass `Retry.max(0).filter(error -> false)`. A plain `Retry.max(0)` also fails on the first attempt,
but with Reactor's `RetryExhaustedException` wrapping the exception the call failed with:

```java
new ReactiveSpringMongoSnapshotStore<>(mongoOperations, State.class, "snapshots", Retry.max(0).filter(error -> false));
```

With a Spring Boot starter, declare your own `DefaultSnapshotStoreProvider` bean, or `DefaultReactiveSnapshotStoreProvider`
for the reactive starter. It replaces the starter's for every `@Snapshot` that names no store, and it builds the store with
the constructor above in the collection the starter used, `occurrent-snapshot-` followed by the snapshot id, so the snapshots
stored so far stay where they are:

```java
@Bean
DefaultSnapshotStoreProvider snapshotStoreProvider(MongoOperations mongoOperations) {
    return new DefaultSnapshotStoreProvider() {
        @Override
        public <S> SnapshotStore<S> createDefaultSnapshotStore(String snapshotId, Class<S> stateType) {
            return new SpringMongoSnapshotStore<>(mongoOperations, stateType, "occurrent-snapshot-" + snapshotId, RetryStrategy.none());
        }
    };
}
```

Don't declare a single `SnapshotStore` bean instead. Every `@Snapshot` that names no store then uses that bean, and with two
such beans each of them fails at startup. If you do declare one, name it with `storeName` on every `@Snapshot`.

`PositionBackfill.main` takes no retry strategy and always uses the default, which has no limit. To make a backfill give up,
a script needs its own entry point that uses the four-argument constructor with a strategy that has a limit, for example
`RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f).maxAttempts(10)`. Nothing else
changes, and nothing stored changes.

## A DCB append whose converter writes another type than `getCloudEventType` returns is refused

A DCB criterion built from a class with `DcbCriteriaBuilder` reads by the CloudEvent type the
converter's `getCloudEventType` returns for that class. A converter whose `toCloudEvent` writes another type, such as a
two-argument `GenericCloudEventConverter` whose writer stores `Class.getName()` while its getter defaults to
`Class.getSimpleName()`, wrote events those criteria never read. The decision ran without them, and the append condition
didn't see another command append the same type, with no error.

The blocking and the reactor `GenericDcbApplicationService` now compare each converted event's type with
`getCloudEventType` of its class before they append. When one differs, `execute` throws an `IllegalStateException`
that names the class and both types, and writes none of the events. It also throws when the converter returns another
number of CloudEvents than it was given domain events.
It also throws when a type the converter writes is blank, since `DcbCriterion` refuses a blank type and no criterion
could name the event.

The check runs on every append, whatever the command's criteria, so a command whose criteria name only tags or type
strings you wrote yourself is refused too. `execute` calls `getCloudEventType` for the class of every event it appends,
so a `getCloudEventType` that throws for such a class makes `execute` fail with that exception.

The DCB services refuse a two-argument `GenericCloudEventConverter` whose writer stores another type than
`Class.getSimpleName()`, since the getter of that constructor returns the simple name.

They also refuse a converter or type mapper that gives instances of one class different types, for example a mapper
whose `getCloudEventType(event)` reads a field of the event, or a `toCloudEvent` that writes a type stored in a field of the event.
`getCloudEventType` of the class can return only one of those types, so a criterion built from the class would read
only the events written under that one. A stream application service and a read of an event stream don't check the
type and are unaffected.

### What to do

Make `getCloudEventType` return the type `toCloudEvent` writes. With a `GenericCloudEventConverter`, pass the function
your writer uses to the three-argument constructor, for example `Class::getName` next to a writer that stores
`getClass().getName()`. Events already stored under the type your writer used keep matching, since the getter now
returns that type. There is no OpenRewrite recipe, since the fix depends on what your converter writes.

For a converter that gives instances of one class different types, give each class one type, or use it only with a
stream application service. Events already stored under the class's other types keep those types, so a criterion that
should read them names them itself, for example with `DcbCriteria.types(..)`.

Changing the type a class is written under needs a rollout order. A criterion or filter built from a class matches only the types that class maps to today, and a subscription delivers only the types its criteria or filter name. Say the converter wrote `ClinicianAdded` and the class is now written as `ClinicianRegistered`. A node still on 0.34.0 that names only `ClinicianAdded` doesn't see a `ClinicianRegistered` event in its decision or in its append condition, and a subscription naming only `ClinicianAdded` isn't delivered it.

Every decider, subscription and converter reads both types on every node, and every durable subscription keeps its current id, before any node writes the new type. Each keeps reading both for as long as any node can still write the old type or any event of it is stored. A subscription on `NativeMongoSubscriptionModel`, `SpringMongoSubscriptionModel` or `ReactorMongoSubscriptionModel` that widens its filter resumes with a different change stream pipeline, which [MongoDB's documentation on resuming a change stream](https://www.mongodb.com/docs/manual/changestreams/#resume-a-change-stream) warns against.

Check that each reader can name both types before you rely on this. A Spring `@Subscription`, `@StreamSubscription`, `@SynchronousSubscription` or `@DcbSubscription` can't, since its `eventTypes` take classes and the registrar derives each CloudEvent type from the converter.

Run that on every node, and only then switch the writer to the new type. Decider criteria, subscription filters and the converter keep reading the old type for as long as any node can still write it or any event is stored under it, because a decision, an append condition or a replay reads those events. Once any node has written the new type, roll back only to a release that still matches and decodes both types, since a release that reads only the old type skips the events stored under the new one.

A Kotlin `subscribe<E>()` with no subscription id uses the CloudEvent type `getCloudEventType` returns for `E` as its
id, so changing what `getCloudEventType` returns gives that subscription a new id. A durable subscription then no longer
finds the position it stored under the old id. The fix does not replay the events that subscription missed while its
getter and writer disagreed, and whether it receives them depends on where it starts under its new id.

A converter that writes a blank type already agrees with its getter, and the append still throws. Make `toCloudEvent`
and `getCloudEventType` return a type that isn't blank.

## A DCB criterion matches a type as written

`DcbCriterion` now matches a type and an excluded type exactly as written, where 0.34.0 stripped the whitespace around
them, so `DcbCriteria.type(" OrderPlaced")` reads only the events stored under `" OrderPlaced"`.

Pass each type and excluded type exactly as the events are stored under it. A criterion that relied on the stripping, such as `DcbCriteria.type("TicketSold ")` for events stored as `TicketSold`, now reads none of them, so remove its whitespace before or with the upgrade, and old and new nodes then read the same events.

## A second push registration on a feed a parent context holds fails at startup

A `PushSubscriptionModel` delivers to one subscription only. In 0.34.0 the Spring Boot starter refused a second
`@Projection` or `@Saga` with `source = PUSH` on one feed when the context refreshed, but only when both registrations
were made in the same application context. In a context hierarchy, two child contexts could each register one on a
feed bean that their shared parent holds, and so could the parent and a child, and every refresh succeeded. Starting
both then failed on the second subscribe. Under `occurrent.subscription.mode=manual`, starting only one of them could
leave a Kafka or RabbitMQ source asking the catch-up in the other context whether it was ready. That catch-up never
ran, so the source stayed paused and nothing reported it.

### Who is affected

An application that builds a context hierarchy, declares a `PushSubscriptionModel` bean in a parent context, and
registers more than one `@Projection` or `@Saga` with `source = PUSH` on it across the parent and its children. An
application with one context is not affected.

### What changes

The starter records each registration in the context whose bean factory holds the feed bean. The context that
registers a second `@Projection` or `@Saga` on that feed fails its refresh with an `IllegalArgumentException` that names
both registrations and the context the first was registered in. The context that registered first keeps running. A
child context gives its registrations back when it's closed, or when its own refresh fails, so its own earlier
registrations don't make a refresh after a restart fail.

### What to do

Give each registration a feed of its own, for example a `PushSubscriptionModel` bean in each child context, or
register only one `@Projection` or `@Saga` on the feed the parent holds.

## A blocking `PushObserver` is told `DELIVERED` when a handler throws a checked exception

A handler written in Kotlin can throw a checked exception it doesn't declare, and so can Java code that rethrows one
without declaring it. In 0.34.0 a blocking `PushSubscriptionModel` caught only a `RuntimeException` or an
`AssertionError` from the handler before it told its `PushObserver` the outcome, so for a checked exception the
observer was told nothing. It's now told `DELIVERED`, as it is for a `RuntimeException`, and as the reactor stack
already did. The exception still reaches the caller of `accept(..)` or `acceptOrDefer(..)` unchanged. A checked
exception from the filter still reaches the caller with the observer told nothing.

There is no code to change. A `PushObserver` that counts outcomes counts such an event as `DELIVERED`, where 0.34.0
left it out.

## A simple `ReflectionCloudEventTypeMapper` refuses a class it can't map back

A simple `ReflectionCloudEventTypeMapper`, from `simple(Class)`, `simple(Function)` or
`fromClassName(ClassName.simple(..))`, writes an event under the simple name of its class and reads it back by looking
that name up. When the lookup returns neither the same class nor a superclass or interface of it other than `Object`,
`getCloudEventType` throws an
`IllegalArgumentException` that names the class, the type and the class the type maps back to. 0.34.0 returned the
simple name, so with a converter that reads the class back through the mapper, such as `JacksonCloudEventConverter`,
the event was written and then read back as another class, or couldn't be read. A converter that reads the class from
its payload, such as an `XStreamCloudEventConverter` given the mapper as its type getter, wrote and read such an event
in 0.34.0, and it now gets the exception when it writes one.

### Who is affected

An application whose simple mapper is given a concrete event class that is one of these, and whose simple name doesn't
map back to a superclass or interface of it other than `Object`:

- a class whose simple name maps back to `Object`
- a class in another package than the one the mapper looks the name up in
- a nested, local or anonymous class, such as a record declared inside a sealed interface
- a class in the unnamed package
- the same class loaded by another class loader than the mapper's
- a class the `simple(Function)` function doesn't return for its simple name, including a function that returns `null`
  or throws for it

An interface or an abstract class, such as a sealed root a filter is derived from, still gets its simple name. So does
a class whose `simple(Function)` function returns a superclass or interface of it other than `Object` for its
name, such as a sealed interface that the converter reads into the concrete class the payload names. A concrete base
class reads back as the subtype only with a polymorphic decoder, such as Jackson with `@JsonTypeInfo`, and a plain
decoder reads it as the base, and a handler for the subtype then fails the delivery of that event rather than
skipping it. A handler for the subtype fails on any event that decodes as its concrete parent, as in 0.34.0, and giving
a concrete class and its subclass one CloudEvent type causes it. In a new mapping, give each concrete class a
CloudEvent type of its own, or make the shared root abstract or a sealed interface, before any of its events are
stored.
`qualified()` is unchanged.

### What changes

An annotated subscription (`@Subscription`, `@SynchronousSubscription` or `@DcbSubscription`) whose event type is or
covers such a class fails at startup with the mapper's message. An application service throws it when it converts an
event of that class. Any other call that asks for the CloudEvent type of the class, such as deriving a filter from it,
throws it too.

### What to do

When the event classes have unique simple names, give the mapper a `simple(Function)` that returns the right class for
each name. The types stay the same, so the events already stored read back as before. For records declared inside a
sealed interface `OrderEvent`:

```java
ReflectionCloudEventTypeMapper<OrderEvent> typeMapper = ReflectionCloudEventTypeMapper.simple(name -> switch (name) {
    case "OrderPlaced" -> OrderEvent.OrderPlaced.class;
    case "OrderShipped" -> OrderEvent.OrderShipped.class;
    default -> throw new IllegalArgumentException("Unknown event type " + name);
});
```

Moving each event class to a top-level class in the package the mapper looks names up in keeps the types the same too.

Switching to `qualified()` writes new events under the fully qualified class name, and `qualified()` can't read the
events already stored under a simple name. It fits an application with no stored events, or one that rewrites the
types of its stored events. Changing the type also changes the default id of a Kotlin `subscribe<E>()`, so a durable
subscription no longer finds the position it stored under the old id.

An `XStreamCloudEventConverter` reads the class from the XML and uses the mapper only for the CloudEvent type. Remove
its `typeGetter(..)` to get XStream's default, `Class::getSimpleName`, which gives every class the simple name it had
and looks nothing up. `qualified()` works with XStream too, and gives new events other types than the stored ones.

Two classes with the same simple name in different packages had their events stored under the same type, and 0.34.0
read every one of them as the class that type maps back to. Rename one of the classes so its new
events get a type of their own. The events already stored under the shared type can't be told apart by their type.

There is no OpenRewrite recipe, since the fix depends on where your event classes live and what is already stored.

## Activation calls from another blocking catch-up's callback can run after it returns

When each of two blocking feeds called `catchUp()` or `goLive()` on the other while applying an event, both calls could wait forever. Each feed waited for the other to finish applying its event. The target now queues the request. When the outermost callback on that thread returns, it submits its requests. Each target runs the requests on a virtual thread in the order it receives them, including requests from successive callbacks. Other targets can run while one target is busy.

This applies to `CatchupProjectionFeed.catchUp()` and `goLive()`, and to `DomainEventFeed.catchUp(id)`, `catchUpAll()` and `goLive(id)`. A callback can return from the call before the target reads its marker, replays or goes live. If you need the target to finish a replay before doing more work, call it from outside the callback and continue after the call returns. Keep that call outside any lock the target needs to apply an event.

A `goLive()` or `goLive(id)` on a target that has no request queued, no replay or delivery of held events running and no events held goes live before the call returns, so the callback can deliver to the target right after it. A `goLive()` made while the last request queued for the target is a `goLive()` adds nothing to the queue. A call that finds 1000 requests already queued for its target throws an `IllegalStateException` and queues nothing, which fails the event the callback was applying.

An `acceptAndWait(..)` from a handler, a callback or an event ID extractor of a blocking catch-up feed or subscription into a feed that isn't live throws an `IllegalStateException`. Without that, two feeds that are both catching up could each wait for the other to go live, and neither would. The call is refused even when the target would have gone live by itself, for example while its catch-up runs on another thread. The event isn't buffered, so it can be fed again once the target is live. A call into a live feed still applies the event, and a call that doesn't wait still buffers it.

See [#1605](https://github.com/johanhaleby/occurrent/issues/1605) and [#1686](https://github.com/johanhaleby/occurrent/issues/1686).

## A blocking feed can call its event ID extractor from several threads at once

The event ID extractor is the `eventId` function you pass to `CatchupProjectionFeed` or `DomainEventFeed`. In 0.34.0 a feed called it for live events and for events held during the replay while it had the feed locked, so those calls came one at a time. When the extractors of two feeds each delivered an event to the other feed, both threads could wait forever.

The feed is no longer locked while the extractor runs. When several threads deliver to a live feed, the extractor can run on all of them at the same time.

An extractor that only reads the id from the event needs no change. If yours uses shared state that isn't thread-safe, such as a `HashMap` cache or a `MessageDigest`, make that state thread-safe or create it per call.

See [#1861](https://github.com/johanhaleby/occurrent/issues/1861).

## A catch-up subscription on an in-memory event store reads the store itself

In 0.34.0 an event written to an `InMemoryEventStore` while a caught-up blocking `CatchupThenPushSubscriptionModel` subscription was stopped or paused was stored and never handled. Neither `start(true)` nor `resumeSubscription` brought it back, since the subscription took its events only from what the store's listener routed while it ran.

When the store is built with the push feed as its listener, as in `new InMemoryEventStore(feed::accept)`, and the model is built on that same store, each subscription reads the store itself once its catch-up is done. It keeps the position of the last event it handled and handles the events after it in position order, so an event written while it was stopped or paused is handled once it runs again. A reader that wraps the store, or a store whose listener doesn't reach the push feed, keeps the 0.34.0 behaviour.

This changes the following for a subscription that reads the store:

| What | 0.34.0 | 0.35.0 |
|---|---|---|
| When the handler runs | On the writing thread, before the write returns | On a thread of its own, and the write doesn't wait for it, so it can run before or after the write returns |
| A handler that throws after the catch-up | The write throws, and the event is never handled | The write returns, and the event is handled again 100 ms later at the earliest, doubling up to 10 seconds, while the events after it wait. The subscription looks for work every 500 ms, so a retry can come up to 500 ms after its delay |
| A handler that throws during the catch-up | The catch-up fails and the subscription handles no more events | The same |
| Two events with the same id and source in two streams | The second can be taken for a repeat of the first and not handled | The handler gets both |
| `stop`, `pauseSubscription`, `cancelSubscription` or `shutdown` while the handler handles an event written after the catch-up | Returns without waiting for the handler, which can still run afterwards | The same |
| `deleteAll`, `deleteEventStream`, `deleteEvent`, `delete` and `updateEvent` on the store | Change the store | Throw `IllegalStateException` before they change anything |
| `accept` or `acceptOrDefer` on the push feed | Routes the event | Throws `IllegalStateException` |
| A catch-up-complete marker for the subscription id | Skips the replay | The replay reads the whole history |
| A `PushObserver` on the push feed | Told about each event the write routes | Told `DELIVERED` once the handler has handled an event the subscription reads after its catch-up. Can be told `DEFERRED`, or nothing, at the write when a running subscription is replaced and its filter matches an event written meanwhile. It isn't told when the handler gets such an event during the catch-up. |

Building the model calls the store's listener once with an empty list. A listener that does more than call the push feed sees that call too.

What to do:

1. Replace a check that expects the handler's effect as soon as the write returns with a wait, for example with Awaitility.
2. Cancel the subscription, or shut the model down, before you call one of the five store operations above.
3. Feed events to such a push feed only through the store. To feed the push feed yourself as well, build the model on a reader that isn't that store.
4. Make a handler that can throw after it has changed something safe to run twice for the same event.
5. Keep a `DataFieldReader` given to the store or to the push feed from calling the store or a subscription model. A call from the store's reader can deadlock, and a write to the store from the push feed's reader can make the write it runs inside throw.

`InMemorySubscriptionModel`, and a subscription made directly on a `PushSubscriptionModel`, still handle only the events written while they run. See [#1599](https://github.com/johanhaleby/occurrent/issues/1599).

## An `InMemoryEventStore` listener gets the commits in the order they were stored

In 0.34.0 the listener given to `InMemoryEventStore` ran on the writing thread after the write had released the store's lock. Two threads that wrote at the same time could reach the listener in the opposite order of their positions, and could both be inside it at once. A `PushSubscriptionModel` fed with `new InMemoryEventStore(feed::accept)` could then hand stream version 2 to its handler before version 1. See [#1378](https://github.com/johanhaleby/occurrent/issues/1378).

In 0.35.0 the listener gets one commit at a time, in the order the commits were stored, whether a stream write or a DCB append made them. A write that finds no other call of the listener running calls the listener on its own thread before it returns, as in 0.34.0. Two other writes behave differently:

| Write | 0.34.0 | 0.35.0 |
|---|---|---|
| Made while another thread calls the listener | Calls the listener itself, at the same time | Returns at once. The thread already calling the listener calls it with this write's events after the commits stored before them |
| Made by the listener, on the same store | Calls the listener again before the outer call returns | Returns at once. The listener gets its events after the outer call has returned |
| One of the two above, with a listener that throws for its events | The write throws | The write returns. The store logs the exception at `ERROR` and goes on with the next commit |

An `InMemorySubscriptionModel` you pass to the store itself, as in `new InMemoryEventStore(model)`, is called while the store commits, on the writing thread and in commit order. Every write to that store returns only once the model has admitted its events, as in 0.34.0, and the writer gets what the model throws. Pausing a subscription after a write returned doesn't keep that write's events from it. Passed as `model::accept`, or inside a lambda, the model is called like any other listener, and a write can return before the model has admitted its events. A subclass that overrides `accept` is called like any other listener too. When the override calls `super.accept` with the list it was given, on the thread the store calls it on, the events go to the subscriptions that weren't paused when the write was committed, so a pause after the write doesn't keep them from a subscription.

`InMemorySubscriptionModel` now runs each subscription's filter on that subscription's own thread, so a filter that blocks holds up only its own subscription. While a subscription holds an event whose action failed, the filter still runs on the events written meanwhile, and only those it accepts wait behind the held event. A filter that keeps throwing is called once less than in 0.34.0, since the writing thread no longer makes the first call.

What to do:

1. Replace a check that expects a handler's effect as soon as a write returns with a wait, for example with Awaitility, when other threads write at the same time or the write comes from a handler.
2. Look for a handler exception of such a write in the log. The write that made the commit doesn't throw it.
3. Make a handler that depends on the writing thread, for example through a `ThreadLocal` or a transaction bound to that thread, get what it needs from the event.
4. Pass an `InMemorySubscriptionModel` to the store itself, not as `model::accept`, so that a pause after a write returned can't take that write's events from a subscription.

## A blocking catch-up waits for its live feed before it replays

A blocking `CatchupThenPushSubscriptionModel`, and `catchUp(..)` or `catchUpAll()` on a blocking `DomainEventFeed` or
`CatchupProjectionFeed`, no longer read the event store until whatever feeds the model or the feed has called
`liveFeedReady()` on it. In 0.34.0 a RabbitMQ source built after the catch-up had started reading could lose an
event. The event was stored after the replay's last read and published before the source bound its queue, so it
reached neither the replay nor the queue. With another queue bound to its routing key, the publish succeeded and
nothing was logged. Once the catch-up had written its marker, a restart didn't replay the event either.

`RabbitMqCloudEventSource`, `RabbitMqDomainEventSource`, `KafkaCloudEventSource` and `KafkaDomainEventSource` make the
call when they are built. A source built after the catch-up's `subscribe`, `catchUp` or `catchUpAll`, while the
catch-up still waits for that call, no longer loses events. A source whose call comes after a catch-up on the same
model or feed has started reading the event store fails its `build()` instead, see
[A source built after a catch-up started fails its build](#a-source-built-after-a-catch-up-started-fails-its-build).
So build every source on a model or feed before its catch-up starts. Only the first one can come later, because the
catch-up waits for it. The 0.34.0 rule to build the source first still applies to `goLive(id)` and to a subscription
on a `PushSubscriptionModel` with no catch-up in front, since neither of them waits.

A Kafka source whose `auto.offset.reset` is set to `latest` or `by_duration:<duration>` is the exception, as it was in
0.34.0. With `latest` it skips the records published before its first poll. With `by_duration:PT1H`, for example, a
new consumer group starts at the first record that is at most an hour old at its first poll, so it skips an event
stored after the catch-up read the event store and published more than an hour before that poll. Keep `earliest`, the
default, on a Kafka source behind a catch-up.

A RabbitMQ source consumes nothing until its `liveFeedReady()` call was accepted, so the events published to its queue
before then wait on the queue. The queue has to keep them until the source consumes them, with `declareTopology(true)`
and with `declareTopology(false)` alike. A message TTL or a length limit on the queue, set by an argument or by a
broker policy, can drop them first, and they are lost.

A `@Projection`, `@Saga`, `@Subscription`, `@StreamSubscription` or `@Snapshot` that would wait for its catch-up,
and finds that nothing has called `liveFeedReady()` yet, catches up in the background instead and logs a warning like
this one:

```
@Projection 'my-projection' catches up in the background instead of holding up its start, because nothing had called liveFeedReady() on its PushSubscriptionModel or DomainEventFeed yet, and the catch-up replays nothing until that call. ...
```

Waiting would hold the startup for good when the source is built after the application context refreshes, in an
`ApplicationRunner` or an `ApplicationReadyEvent` listener for example. A RabbitMQ or Kafka source built in a `@Bean`
method that isn't `@Lazy` makes the call before that method returns, so its subscriptions still wait for their
catch-up at startup. Build every source on a model or feed in such a bean. A second source on the same model or feed,
built in an `ApplicationRunner`, a listener or a `@Lazy` bean after the catch-up started reading, fails its
`build()`.

A `@DcbSubscription`, or a DCB `@Projection` or `@Snapshot`, can't run on a `CatchupThenPushSubscriptionModel`, so it
never catches up in the background this way. It fails the startup instead, see
[A DCB subscription on a wrapped `CatchupThenPushSubscriptionModel` fails the startup](#a-dcb-subscription-on-a-wrapped-catchupthenpushsubscriptionmodel-fails-the-startup).

A feeder you write yourself behind a blocking catch-up, such as an HTTP endpoint, a listener of your own on a broker
client, or `new InMemoryEventStore(pushModel::accept)`, makes the call once, as soon as it is ready to receive events:

```java
PushSubscriptionModel pushModel = new PushSubscriptionModel(DataFieldReader.refusing());
CatchupThenPushSubscriptionModel catchupThenPush = new CatchupThenPushSubscriptionModel(eventStore, pushModel, checkpointStorage);
// Once your feeder can hand events to pushModel
pushModel.liveFeedReady();
```

On a `DomainEventFeed`, call `domainEventFeed.liveFeedReady()`, before or after the projection is registered.

Without the call the catch-up replays nothing and logs a warning every 10 seconds, for example:

```
The catch-up of subscription my-projection is still waiting for liveFeedReady() on the PushSubscriptionModel it wraps, and replays nothing until it is called. ...
```

Meanwhile `isReadyForLiveDelivery(..)` answers `false`, and on the model `isCatchingUp(id)` answers `true`, so code of
your own that waits for the catch-up at startup waits as long as the catch-up does. On a `CatchupProjectionFeed` or
`DomainEventFeed`, `catchUp(..)` and `catchUpAll()` wait on the calling thread. A `catchUp()` the view calls from its
fold doesn't wait, and the replay it asks for waits once the fold has returned, on the thread that delivered the event
for `acceptAndWait(..)` and on a virtual thread of its own for `acceptOrDefer(..)`. A `stop()`,
`cancelSubscription(id)` or `shutdown()` on the model, or a `stopCatchUp()` on the feed, ends the wait without a replay
or a marker. A `start(..)` on the model, `start(false)` included, made before the stopped catch-up has given up its
subscription id overtakes the `stop()`, and the replay runs when `liveFeedReady()` is called. It loses no events. A
replay that gave up its id before any start is launched again by `start(true)` or `resumeSubscription(id)`, and waits
again. The subscription is on the `PushSubscriptionModel` while it waits, so `accept(..)` buffers the events for it,
and once the buffer holds `maxBufferedEvents`, 100,000 by default, the catch-up fails for good and `accept(..)` throws
for every later event the subscription would receive. On the feed, a failure recorded while `catchUp(..)` or
`catchUpAll()` waits ends the wait, and the call throws it. When the thread is interrupted while `catchUp(..)` or `catchUpAll()` waits, they throw an
`IllegalStateException` with the `InterruptedException` as its cause, replay nothing and leave the thread interrupted,
so a later call replays the history.

With `declareTopology(false)` on a RabbitMQ source, the source doesn't create the queue or its bindings, so create
them before the source is built. `build()` checks that the queue exists with a passive declare, which creates nothing,
and throws a `RabbitMqSourceException` when it doesn't. In 0.34.0 `build()` returned. The default retry strategy
doesn't retry that failure, so create the queue first, or pass a `retryStrategy(..)` that retries it. The user the
`Connection` was opened with needs no permission for the passive declare on RabbitMQ 4.2.5 and earlier. RabbitMQ 4.2.6
and 4.3.0 ask for the configure permission on the queue. RabbitMQ 4.2.7 and 4.3.1, and the versions after them, accept
any of configure, write and read, and the source needs read anyway to consume.

The code compiles unchanged, and there is no OpenRewrite recipe, since the call goes in your feeder. See
[ADR 189](../architecture/decisions/0189-a-blocking-catch-up-replays-only-once-its-live-feed-is-in-place.md).

## A reactor catch-up waits for its live feed before it replays

A reactor `CatchupThenPushSubscriptionModel`, and `catchUp(..)` or `catchUpAll()` on a reactor `DomainEventFeed` or
`CatchupProjectionFeed`, no longer read the event store until whatever feeds the model or the feed has called
`liveFeedReady()` on it. In 0.34.0 a reactor catch-up read the store as soon as it started. A feeder that began
delivering after that read missed every event stored after the read and published before it was running, and nothing
was logged. The running process never got those events. With a catch-up marker, a later start resumed after the
position read before the replay and got them then.

Occurrent ships no reactor source, so the feeder is one you write yourself, such as a listener on a message broker or
an HTTP endpoint. It makes the call once, as soon as it is ready to receive events:

```java
PushSubscriptionModel pushModel = new PushSubscriptionModel();
CatchupThenPushSubscriptionModel catchupThenPush = new CatchupThenPushSubscriptionModel(reader, pushModel, checkpointStorage);
// Once your feeder can hand events to pushModel
pushModel.liveFeedReady();
```

On a `DomainEventFeed`, call `domainEventFeed.liveFeedReady()`, before or after the projection is registered. On a
`CatchupProjectionFeed` you build yourself, call `liveFeedReady()` on it.

Make every call before the catch-up starts. A call after a catch-up on the same model or feed was let through to read
the event store throws an `IllegalStateException`, for as long as the model or feed lives, because an event stored
after that read and fed only by that feeder would reach neither the catch-up nor the feeder. To recover, create a new
model or feed, or restart the application, and make every call before its catch-up starts. Its catch-up replays the
events the late feeder may have missed. A reactor catch-up marker is the position the earlier catch-up read before its
replay, so a catch-up that resumes after it replays every event stored after that read, and one with no marker replays
the whole history.

Without the call the catch-up replays nothing and logs a warning every 10 seconds, for example:

```
The catch-up of subscription my-projection is still waiting for liveFeedReady() on the PushSubscriptionModel it wraps, and replays nothing until it is called. ...
```

The wait parks no thread. Meanwhile `isCatchingUp(id)` on the model answers `true`, and `waitUntilStarted()` and the
`Mono` from `catchUp(..)` or `catchUpAll()` don't complete, so code of your own that waits for the catch-up at
startup waits as long as the catch-up does. A `catchUp()` the view calls from its fold doesn't wait, and the replay it
asks for waits once the fold has returned. A `stop()`, `cancelSubscription(id)` or `shutdown()` on the model, or a
`stopCatchUp()` on the feed made after the `catchUp(..)`, ends the wait within 50 ms without a replay or a marker. After a
stopped wait, `start(true)` or `resumeSubscription(id)` launches the replay again, as after a stopped replay, and it
waits again. The subscription is on the `PushSubscriptionModel` while it waits, so
`accept(..)` buffers the events for it and `acceptOrDefer(..)` reports them `DEFERRED`. Once the buffer holds
`maxBufferedEvents`, 100,000 by default, the next event fails the catch-up without reading the store, and the `Mono`
from `accept(..)` errors for every later event the subscription would receive.

A `@Projection` with `source = PUSH` that would wait for its catch-up, and finds that nothing has called
`liveFeedReady()` yet, catches up in the background instead and logs a warning like this one:

```
@Projection 'my-projection' catches up in the background instead of holding up its start, because nothing had called liveFeedReady() on its PushSubscriptionModel or DomainEventFeed yet, and the catch-up replays nothing until that call. ...
```

Waiting would hold the startup for good when the feeder starts after the application context refreshes. A feeder
that makes the call in a `@Bean` method that isn't `@Lazy` keeps the startup waiting for the catch-up.

`goLive(id)` and a subscription on a `PushSubscriptionModel` with no catch-up in front read no history and don't wait,
so a feeder started after them still misses what was published before it was running.

The code compiles unchanged, and there is no OpenRewrite recipe, since the call goes in your feeder. See
[ADR 197](../architecture/decisions/0197-a-reactor-catch-up-replays-only-once-its-live-feed-is-in-place.md).

## A source built after a catch-up started fails its build

`liveFeedReady()` on a `PushSubscriptionModel`, a `DomainEventFeed` or a `CatchupProjectionFeed` throws an
`IllegalStateException` once a catch-up on it has started reading the event store, and so does every later call.
Before that, a second call does nothing, so any number of sources can make the call before the catch-up starts.

`RabbitMqCloudEventSource`, `RabbitMqDomainEventSource`, `KafkaCloudEventSource` and `KafkaDomainEventSource` make the
call as the last step of `build()`. A source built after the catch-up started therefore fails its `build()` with an
`IllegalStateException`. The message starts with the source's name, such as
`RabbitMqCloudEventSource on queue "orders"` or `KafkaCloudEventSource for group "orders" on topics [orders]`, and goes
on like this:

```
liveFeedReady() was called after a catch-up on this model or feed had already been let through to read the event store. ...
```

In 0.34.0 a RabbitMQ source built that late was built, and an event stored after the catch-up read the event store
and published before the source bound its queue reached neither the catch-up nor the queue. Nothing was logged.

A source consumes nothing until its call was accepted, so a refused source has taken no event. After an accepted call
it delivers while `build()` is still running, so a handler can run before `build()` returns.

### Who is affected

- A second source on one model or feed, built after the catch-up started, for example in an `ApplicationRunner`, an
  `ApplicationReadyEvent` listener or a `@Lazy` bean.
- A source that is closed and built again on the same model or feed after the catch-up started, also on the same
  queue and bindings.
- A `build()` that failed and that your code calls again after the catch-up started.
- A Kafka source in any of these cases. A Kafka source with the default `auto.offset.reset=earliest` didn't lose these
  events in 0.34.0, since the topic keeps them, so for Kafka the refusal is stricter than it needs to be.

The refused source is closed. A RabbitMQ source declares its queue and bindings before the call, so they stay on the
broker. When another consumer reads from that queue, it gets the events those bindings route there.

### What to do

Build every source on a model or feed before its catch-up starts. In Spring Boot, build each source in a `@Bean`
method that isn't `@Lazy`.

### How to recover from a refused build

See the [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
Replaying only the events the late source missed is [#1634](https://github.com/johanhaleby/occurrent/issues/1634).

The code compiles unchanged, and there is no OpenRewrite recipe, since a recipe can't change the order in which an
application builds its sources. See
[ADR 191](../architecture/decisions/0191-a-live-feed-ready-after-a-catch-up-read-is-refused.md).

## Two RabbitMQ helpers that only the sources use move to an internal package

`RabbitMqDeliveryWorker` and `RabbitMqDeliveryFailureAction` move from `org.occurrent.broker.rabbitmq.blocking` to
`org.occurrent.broker.rabbitmq.blocking.internal`. Only the RabbitMQ sources and the sink use them, and a type that only
the module's own code calls belongs in an internal package. That package isn't part of the public API, so these types
can change in any release. Four more helpers the sources share, `RabbitMqTeardown`, `RabbitMqConsumerRecovery`,
`RabbitMqSourceListenerCalls` and `RabbitMqConfirmPublisher`, live there too, and none of them was public in 0.34.0.

### Who is affected

Code that imports `RabbitMqDeliveryWorker` or `RabbitMqDeliveryFailureAction` stops compiling. Code that builds a source
or a sink through its builder is unaffected.

### What to do

Run `UpgradeToOccurrent_0_35` while the project still depends on 0.34.0. It changes each import and each fully
qualified reference. Without the recipe, change the import to the `internal` package, and better, stop depending on
the type.

## A RabbitMQ build hands its retry the source whose ready was accepted

`RabbitMqCloudEventSource.Builder#build()` and `RabbitMqDomainEventSource.Builder#build()` run each attempt inside
`retryStrategy(..)`. Once the model or feed has accepted an attempt's `liveFeedReady()`, that attempt's source is the
build's source. When the retry strategy calls the build again after that, it gets the same source back, and nothing
new is opened. In 0.34.0 each such call opened another channel and built another source on the same queue, and
nothing closed the earlier one. A retry callback that throws to get a new source built no longer gets one.

That changes what a retry callback can wait for:

- A callback that waits for a delivery through the source, while a handler of that source waits for `build()` to
  return, waits forever. There is one source, and its handler runs on one thread. In 0.34.0 the retry built another
  source, which could take that delivery. Move one of the two waits after `build()` returned, or give the callback's
  wait a timeout.
- A callback that runs before the ready was accepted and waits for a catch-up on the same model or feed waits
  forever too. The catch-up waits for the ready, and `build()` makes it only after the callback returned. In 0.34.0
  that catch-up read the event store with nothing bound. Start the catch-up after `build()` returned. The catch-up's
  warning while it waits says this too.

A source that is closed, or stops for good, after its ready was accepted fails the `build()` with a
`RabbitMqSourceException` that says which. In 0.34.0 the retry built a new source and `build()` returned it. Build the
source again while no catch-up on the model or feed has started, and replace the model or feed when one has. A retry
strategy of your own that closes the source it was handed gets the same failure.

Only a retry strategy of your own can see two more changes. The build's supplier runs one call at a time, so a call
from a second thread waits for the first. A call after `build()` ended throws an `IllegalStateException` and opens
nothing. In 0.34.0 each call opened a channel and built a source.

One thing is as it was in 0.34.0. A `build()` that throws after its source's ready was accepted, because the retry
strategy threw after that, leaves that source consuming, and `build()` gives you nothing to close it with. Close the
`Connection` the source was built with, which closes every other channel on it too.

The code compiles unchanged, and there is no OpenRewrite recipe, since a recipe can't tell what a retry callback
waits for.

## A DCB subscription on a wrapped `CatchupThenPushSubscriptionModel` fails the startup

The blocking Spring Boot starter throws `UnsupportedSubscriptionFilterException` when it registers a
`@DcbSubscription`, or a DCB `@Projection` or `@Snapshot`, whose subscription model wraps a
`CatchupThenPushSubscriptionModel`. A `ManualStartSubscriptionModel` or a `CompetingConsumerSubscriptionModel` around
it, in either order, is refused this way, and so is any other `SubscriptionModelWrapper` around it.

A `CatchupThenPushSubscriptionModel` can't replay a DCB subscription, and refuses one when it's asked to subscribe it.
Without a wrapper, that refusal fails the startup. A wrapper could put the subscribe off until the subscription was
started or the node took its lease, so in 0.34.0 the application could start with a handler that never ran.

Run the DCB subscription on a subscription model without a `CatchupThenPushSubscriptionModel` in it. The code compiles
unchanged, and there is no OpenRewrite recipe, since the fix is in which subscription model you configure.

## A named reactor catch-up over MongoDB stores the events its reconciliation delivered

This applies to a named subscription on `ReactorStreamCatchupSubscriptionModel`, `ReactorDcbCatchupSubscriptionModel`
or `ReactorCatchupSubscriptionModel`, wrapped by `ReactorDurableSubscriptionModel` over `ReactorMongoSubscriptionModel`.
The reactive MongoDB Spring Boot starter builds that stack.

The reconciliation of a catch-up delivers the events written while it read the event store. In 0.34.0 the change
stream delivered the same events again after a restart. Now the checkpoint stored for such an event holds the id and
source of every event the reconciliation has delivered so far, and the change stream skips them after a restart. See
[ADR 192](../architecture/decisions/0192-a-named-reactor-catch-up-stores-the-events-its-reconciliation-delivered.md).

Four things change for code that runs on this stack:

1. **A longer checkpoint.** The events are stored in a field named `occurrentAcknowledged`, next to the change stream
   position. A `CheckpointStorage` of your own gets a `Checkpoint` whose `asString()` holds that field as one more JSON
   member, and has to store and read back the whole string.
2. **A changed collection.** A subscription that starts from a checkpoint holding such events, stored for another event
   collection, fails with an `IllegalArgumentException`. A subscription restarted with another filter starts from the
   stored position and misses earlier events that only the new filter matches. For either change, see the
   [recovery runbook](../runbooks/mongodb-subscription-refused-rewind.md).
   When the new filter doesn't match the event of the stored resume token, the change stream opens at the time inside
   the token, see
   [the resume token section](#a-resume-token-that-mongodb-cant-find-reopens-at-its-time), and still skips the
   stored events.
3. **A checkpoint write of an earlier run.** After a pause, a stop or a resume, the next run of the subscription id
   writes a checkpoint only once the checkpoint writes of the earlier run have ended. A `CheckpointStorage` whose save
   never answers now holds up the next run of that id. A next run that reads its checkpoint while such a write is
   under way starts from the checkpoint before it, and can deliver the events after that checkpoint again. Delivery is
   at-least-once, see [ADR 59](../architecture/decisions/0059-projection-annotation.md), so handle an event you
   already handled without harm.
4. **A downgrade.** 0.34.0 reads a checkpoint 0.35.0 wrote as the change stream position alone and delivers the
   events again. Before downgrading, verify that the position is still readable and the handler can apply those
   events twice. Check the [replay history prerequisite](../runbooks/mongodb-subscription-refused-rewind.md#recovery-prerequisites)
   before stopping a process.

A `StartAt` you pass yourself, and an unnamed `Flux` from `subscribe(filter, startAt)`, start from the position and
ignore the stored events. The code compiles unchanged, and there is no OpenRewrite recipe, since nothing in your code
changes.

## A named reactor catch-up runs one call of an action at a time

This applies to a named subscription on `ReactorStreamCatchupSubscriptionModel`, `ReactorDcbCatchupSubscriptionModel`
or `ReactorCatchupSubscriptionModel`, whatever subscription model they wrap.

In 0.34.0 a `stop()` cancelled the replay, and a `start(true)` or a `resumeSubscription(id)` ran it again at once from
where it first started. An action whose `Mono` kept running after the cancel, such as
`Mono.fromFuture(() -> CompletableFuture.runAsync(..))` or an action that blocks its thread, could then handle the same
event twice at the same time. See [#1239](https://github.com/johanhaleby/occurrent/issues/1239).

Now a call of the action that has started keeps running until its `Mono` completes or fails, and the next call for the
same subscription id waits for it. That holds for the replay that runs again, for a live delivery, and for a subscribe
of the id after a cancel, on any route of one `ReactorCatchupSubscriptionModel`. The `stop()`, `start(..)`,
`resumeSubscription(id)` and `cancelSubscription(id)` calls return without waiting for the call.

Over `ReactorMongoSubscriptionModel`, directly or wrapped by `ReactorDurableSubscriptionModel`, the change stream that a
`start(true)` or a `resumeSubscription(id)` opens again reads nothing until that call has ended and every checkpoint
write an earlier run of the id started has ended.

Three things change for code that runs on these models:

1. **No cancel of a started call.** A stop, a pause, a cancel or a shutdown no longer cancels the `Mono` an action
   returned once the action has been called, so a `doOnCancel` on that `Mono` doesn't run. The next call can start on
   the thread that ended the previous call before Reactor runs that call's `doFinally`, after a stop and in a replay
   nothing interrupted alike. So an action must not block on the cleanup of the call before it, and cleanup the next
   call needs goes in `Mono.usingWhen`. The replay or the live delivery that runs again starts from a position before
   the event of that call, so it can hand the action the same event once more, one call after the other. A
   checkpoint save that was already under way can still store the event's position, and a restart of the application
   then starts after it. Delivery is
   at-least-once, see [ADR 59](../architecture/decisions/0059-projection-annotation.md).
2. **An action that never ends holds up its own subscription.** The replay that runs again, and every later call for
   that id, waits for it. Other subscriptions keep receiving events. Give a call that can hang a timeout of its own.
   When `ReactorDurableSubscriptionModel` wraps the catch-up, as in the reactive MongoDB Spring Boot starter, the call
   includes the checkpoint save after your action, so a `CheckpointStorage` save that never ends holds up the
   subscription the same way, also across a pause and a resume. In 0.34.0 a pause cancelled that save, and the resume
   handed the event to your action again.
3. **An action must not wait for its own subscription.** An action that waits for the `waitUntilStarted()` of the
   subscription it runs for, after a stop and a start of it, waits for itself. Waiting for a cancel of that
   subscription is fine, since the cancel doesn't wait for the call.

The code compiles unchanged, and there is no OpenRewrite recipe, since what changes is when your action runs.

## DcbDecider holds a DecisionBoundary

A `DcbDecider` used to hold a `Function<C, DcbCriteria>`, and a `DcbCriteria` names CloudEvent type strings, so a decider
had to write `DcbCriteria.type(ClinicianRegistered.class.getSimpleName())` and hope the converter used the simple name.
Its second component is now `boundary`, a `Function<C, DecisionBoundary<E>>`. A `DecisionBoundary` can name event
classes, and the application service turns them into the type strings its own `CloudEventConverter` returns from
`getCloudEventType`, so the boundary follows the converter.

```java
DcbDecider.fromBoundary(decider,
        command -> DecisionBoundary.<DomainEvent>events(ClinicianRegistered.class).taggedWith(clinician(command)),
        tags);
```

### Who is affected

You are affected if you call `new DcbDecider<>(decider, criteria, tags)`, match `DcbDecider(var decider, var criteria, var
tags)` in a record pattern, call `criteria()`, `criteriaFor(command)` or `criteriaFor(commands)`, or wrap a
`DcbApplicationService` in a class of your own and want a decider whose boundary names event classes to run through it.

A decider built with `DcbDecider.from(..)`, `DcbDecider.create(..)`, the Kotlin `dcbDecider(.., criteria, ..)` or
`toDcb(criteria, ..)` reads, appends and keys its snapshots with the same `DcbCriteria` as in 0.34.0, and needs
nothing from you. That includes a decider in a library compiled against 0.34.0. The old and the new canonical
constructor have the same JVM signature, so the library still links, and the code that runs a decider turns a
`DcbCriteria` the function returns into a boundary.

### What changes

- **The constructor.** `new DcbDecider<>(decider, criteria, tags)` no longer compiles, because `criteria` is a
  `Function<C, DcbCriteria>` and the constructor wants a `Function<C, DecisionBoundary<E>>`. Call
  `DcbDecider.from(decider, criteria, tags)`, which takes the same arguments.
- **A record pattern.** `DcbDecider(var decider, var criteria, var tags)` still compiles, but the second binding is now a
  `Function<C, DecisionBoundary<E>>`, so code that applies it and uses the result as a `DcbCriteria` stops compiling.
  Resolve the boundary with `decider.criteriaFor(command, typeGetter)`, where `typeGetter` is
  `applicationService::getCloudEventType`, or keep the boundary and read it with `boundary().apply(command)`. The
  recipe can't rewrite what your code does with the binding, so this stays by hand.
- **`criteria()`, `criteriaFor(command)` and `criteriaFor(commands)` are deprecated.** They keep their signatures. For
  a decider built from a `DcbCriteria` they return what they returned in 0.34.0. For a boundary that names event classes
  `criteriaFor(..)` throws `IllegalStateException`, and so does the function `criteria()` returns when you apply it,
  since only an application service has the converter that turns a class into a type.
  Use `criteriaFor(command, typeGetter)` and `criteriaFor(commands, typeGetter)`.
- **A class that wraps a `DcbApplicationService`.** `DcbApplicationService` has a new default method,
  `getCloudEventType(Class)`, which `GenericDcbApplicationService` answers with its converter. A decorator that
  doesn't forward it makes a boundary of event classes fail with `UnsupportedOperationException`, also when the service
  it wraps has a converter. A boundary built from a `DcbCriteria` never calls it, so every decider that worked before
  works behind such a decorator. Forward the method to the wrapped service.
- **A Kotlin call with positional lambdas.** `dcbDecider(.., criteria, ..)` and `toDcb(criteria, ..)` accept two
  positional lambdas as in 0.34.0, for example `dcbDecider(decider, { c -> DcbCriteria.tags(tag(c)) }, { e -> setOf(tag(e)) })`.
  The forms that take a `DecisionBoundary` are named `dcbDeciderWithBoundary(..)` and `toDcbWithBoundary(..)`. When
  they were overloads of the same names, Kotlin reported "Overload resolution ambiguity" for a call with positional
  lambdas, since it can't pick one from the type a lambda returns, and that would have broken calls that compile
  against 0.34.0.
- **Rewriting a boundary changes its snapshot key.** `DcbSnapshotKeys.canonicalKey` follows the structure of the
  `DcbCriteria`, and a boundary of event classes resolves to a different one than tags alone did. The first command after
  the deploy reads the whole boundary and saves a snapshot under the new key. The conflict check also narrows to the
  named event types. Nothing stored changes format. During the deploy, each node reads what its own boundary names, so
  a node on 0.34.0 and a node on 0.35.0 can read different events until every node runs 0.35.0.
- **A class selector reads the type string `getCloudEventType` returns.** Before you move a decider from `DcbCriteria`
  to class selectors, check that this string equals the type string stored for every event the decider reads. Where
  they differ, for example for events already stored under an older name, keep that string in a `DcbCriteria` alternative:

  ```java
  DecisionBoundary.anyOf(
          DecisionBoundary.<DomainEvent>events(ClinicianRegistered.class).taggedWith(clinician(command)),
          DecisionBoundary.of(DcbCriteria.type("ClinicianAdded").tags(clinician(command))));
  ```

  Moving a decider to class selectors doesn't change the type strings a converter writes. Keep the `DcbCriteria`
  alternative for every other string while events stored under it can match, or while an older node can still write it,
  for example after giving each class one type, as described in
  [A DCB append whose converter writes another type than `getCloudEventType` returns is refused](#a-dcb-append-whose-converter-writes-another-type-than-getcloudeventtype-returns-is-refused).

  A class selector that doesn't match the stored string drops those events from the state, and a concurrent write under
  that string passes the append condition. The converter has to decode the older string too. When the string
  `getCloudEventType` returns differs from the one the converter writes, `GenericDcbApplicationService` refuses the
  append.
- **Reactor services.** A boundary of event classes runs on the reactor application services too. The reactor
  `DcbApplicationService` has the same `getCloudEventType(Class)`, `GenericDcbApplicationService` answers it with its
  converter, and the reactor `DcbDeciderApplicationService` and `ReactiveSnapshotDcbDeciderApplicationService` resolve
  the boundary with it. A reactor class that wraps a `DcbApplicationService` has to forward the method as well, or the
  `Mono` fails with `UnsupportedOperationException` when it is subscribed to for a boundary of event classes.
- **Kotlin modules compiled against 0.34.0.** The `execute` extensions and the two-decider, infix and three-decider
  `compose` functions for `DcbDecider` are `inline`, so a module compiled against 0.34.0 keeps their old bodies, which
  resolve the boundary without the application service. They throw `IllegalStateException` for a decider with event
  classes. Rebuild each Kotlin module that calls `execute` on a DCB application service or `compose` on `DcbDecider`s
  before you give it such a decider. A decider built from a `DcbCriteria` works without a rebuild.

### What to do

Replace `new DcbDecider<>(decider, criteria, tags)` with `DcbDecider.from(decider, criteria, tags)`, or run the
recipe. Fix a record pattern by hand if it uses the second binding as a `DcbCriteria`. Switch calls to
`criteria()` and `criteriaFor(command)` to `criteriaFor(command, typeGetter)` when you move a decider to event classes,
and forward `getCloudEventType(Class)` in each class of yours that wraps a `DcbApplicationService`.

`UpgradeToOccurrent_0_35` includes `org.occurrent.MigrateDcbDeciderConstructor_0_35`, which rewrites the constructor in
Java and moves explicit type arguments to the `from` call. It doesn't change a record pattern or Kotlin code, and a
call that already compiles against the 0.35.0 constructor is left as it is. See
[ADR 188](../architecture/decisions/0188-a-deciders-read-boundary-names-event-classes-and-the-application-service-resolves-them.md).

## A RabbitMQ source keeps the order of a queue and retries failed deliveries locally

Both RabbitMQ sources hand no later delivery from a queue to the model or the feed while an earlier one is held unacknowledged, at any `prefetchCount`. In 0.34.0 a source with a `prefetchCount` above 1 applied the later events while a failed one went back to the queue, so they could be applied before it. In 0.35.0 they wait, unmapped, until the held delivery is acknowledged, and are then handled in the order the broker sent them. At the default `prefetchCount` of 1 the order was already kept.

A delivery is held when:

* it fails under `DeliveryFailurePolicy.REDELIVER`
* parking it under `DeliveryFailurePolicy.PARK` fails and no copy was parked, RabbitMQ refuses the copy with a negative acknowledgement (nack), or the copy was sent and its confirm never came
* the model or the feed answers `DEFERRED` or `UNAVAILABLE`

The source retries a held delivery on each poll, once per second by default, without a negative acknowledgement, so a local attempt doesn't count toward RabbitMQ's delivery limit. Under `REDELIVER`, and after `DEFERRED` or `UNAVAILABLE`, the retry offers the delivery to the model or the feed again. In 0.34.0 a failed delivery under `REDELIVER` and a `DEFERRED` one went back to the queue on the next poll. A park whose confirm never came, because the wait timed out, the channel or the connection shut down, or the send failed, is retried the same way, even though the copy may already be parked. A park that fails in the RabbitMQ client itself after the copy may have been sent, such as a `MetricsCollector` that throws, stops the source, since every retry could park another copy.

When a park leaves no copy, RabbitMQ refuses the copy with a nack, or the confirm never came, each retry only publishes to the parking destination again, and the model or the feed doesn't get the delivery. A projection that failed on a temporary error therefore doesn't run again while the source retries the park, even if the error clears, and the delivery and everything behind it wait. Once a park succeeds, the source acknowledges the original without applying it. Restoring the parking route can let the queue continue, but to apply that event you have to replay it from the parking destination, and Occurrent has no tool for that.

A publish that was nacked may already have reached some of the bound queues, and one whose confirm never came may already be parked, so once a park succeeds, the parking destination can hold more than one copy of the delivery. Until a park succeeds, the parking destination can still hold copies and the original can remain on the source queue, so a recovery checks both. The original can also have been applied, by this source or by another consumer, so a replay from the parking destination is safe only when applying an event twice is safe.

The source holds a delivery until `localRetryWindow(Duration)` on the builder has passed since it arrived, 15 minutes by default. Then it cancels its consumer, waits until the client reports the cancel, returns the held delivery and every delivery behind it with a negative acknowledgement and requeue, in the order they arrived, and registers a new consumer. That return counts once toward the delivery limit of every delivery it returns.

Keep the window below the acknowledgement timeout your broker is configured with, `consumer_timeout`, which is 30 minutes by default. Leave room for the longest handler call and one poll interval. RabbitMQ 4.1 and 4.2 close the channel of a delivery left unacknowledged past that timeout, and the source then stops for good. With the Spring Boot starter, set `occurrent.broker.rabbitmq.source.local-retry-window`.

To run without returns, set `localRetryWindow(Duration.ZERO)`, `local-retry-window: 0` with the starter. The source then holds a delivery for as long as it keeps failing, so raise the consumer timeout of the queue to match, with the `x-consumer-timeout` queue argument or a `consumer-timeout` policy. Otherwise the broker closes the channel after `consumer_timeout`.

The new `stopAtDeliveryCount(int)` on the builder, `occurrent.broker.rabbitmq.source.stop-at-delivery-count` with the starter, is 15 by default. A quorum queue counts every return of a delivery in its `x-delivery-count` header and deletes or dead-letters the delivery once the count passes the queue's delivery limit, which RabbitMQ 4.0 and later set to 20 by default. When a held delivery, or one waiting behind it, arrives with a count of `stopAtDeliveryCount` or more, the source logs an `error` naming the queue and the count and stops for good. It sends no negative acknowledgement, and closing its channel puts every delivery back on the queue in order.

Set `stopAtDeliveryCount` to at most the queue's delivery limit minus 1. The channel close that stops the source counts as one more return. On a quorum queue with a delivery limit of 2, a `stopAtDeliveryCount` of 2 let the broker delete the held deliveries when the source stopped, and a `stopAtDeliveryCount` of 1 kept all of them.

The source declares no queue arguments, so it can't read the queue's delivery limit, whether an `x-delivery-limit` argument or a policy sets it, and doesn't check `stopAtDeliveryCount` against it. Keep `stopAtDeliveryCount` below the limit yourself. With a limit at or below it, the broker deletes or dead-letters the held deliveries when a window goes back, before the source stops.

When the application pauses the subscription, the source returns the held deliveries the same way as when the window passes. Closing the channel, a connection drop included, puts every unacknowledged delivery back on the queue.

With the client's automatic connection recovery, which is on by default, the source starts no attempt of a delivery once the channel that delivered it has closed, and RabbitMQ delivers it again on the recovered channel. A custom `RabbitMqInboundMapper` gets its own copy of the properties, their headers and the body on every attempt, so a change it makes to them doesn't reach the next attempt or a parked delivery.

Use `DeliveryFailurePolicy.PARK` if you want to send a failed delivery to a separate destination and keep consuming. When the parking exchange routes to several queues, a park that RabbitMQ refuses with a nack can still put a copy in some of them, and each new attempt can add one more.

## `PositionOrderedEventStores` moves to an internal package

`PositionOrderedEventStores` moves to `org.occurrent.springboot.reactor.internal`. Applications using the reactor Spring Boot starter need no changes.

If your code imports it, `org.occurrent.UpgradeToOccurrent_0_35` rewrites the import. The internal package is outside the supported API.
