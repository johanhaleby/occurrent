/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.annotation;

import java.lang.annotation.*;

/**
 * Marks a no-arg factory method returning a {@code Saga} (an event-driven process manager), registering it as a
 * framework-managed saga: the framework subscribes to its events, persists per-instance state, dispatches the commands it
 * issues, and fires its timeouts. For example:
 *
 * <pre lang="java">
 * &#64;Saga(id = "orderFulfillment")
 * Saga&lt;OrderEvent, OrderSagaState, OrderCommand&gt; orderFulfillment() {
 *     return Saga.&lt;OrderEvent, OrderSagaState, OrderCommand&gt;builder(OrderSagaState.EMPTY)
 *         .correlateAll(OrderEvent::orderId)
 *         .startsOn(OrderPlaced.class)
 *         .evolve(OrderPlaced.class, (state, event) -> state.placed(event))
 *         .react(OrderPlaced.class, (state, event) -> List.of(SagaEffect.startTimeout("payment", Duration.ofMinutes(30))))
 *         .evolve(PaymentReserved.class, (state, event) -> state.paid())
 *         .react(PaymentReserved.class, (state, event) -> List.of(SagaEffect.cancelTimeout("payment"), SagaEffect.issue(new ShipOrder(event.orderId()))))
 *         .reactOnTimeout("payment", (state, timeout) -> List.of(SagaEffect.issue(new CancelOrder(timeout.sagaId()))))
 *         .build();
 * }
 * </pre>
 * The Kotlin equivalent is the {@code saga(...) { }} / flow {@code saga { }} block.
 * <p>
 * The method may live on any Spring bean: a {@code @Bean} in a {@code @Configuration}, or a method on a
 * {@code @Component}. This is a blocking-stack feature, the reactive starter does not register {@code @Saga}.
 * <p>
 * The two input paths fail differently. A failing event propagates to the subscription, and the whole step is retried
 * wherever the subscription model offers the event again. Whether it does is that model's own business. A push feed
 * lets the listener decide, and on a broker source the choice is set with
 * {@code DeliveryFailurePolicy}.
 * <p>
 * What a failing event holds up is decided by whatever feeds the subscription, and the javadoc on
 * {@code SagaStatus.QUARANTINED} says what that can be.
 * <p>
 * An instance that keeps failing can be quarantined instead, after {@code occurrent.saga.quarantine-after}, five
 * minutes by default. Set {@code occurrent.saga.quarantine-enabled=false} to turn quarantine off. A quarantined
 * instance records the events it skips, and {@code SagaSubscription.release(sagaId)} brings it back by replaying them,
 * with no event store needed. Every saga quarantines, a push saga included, and deleting a quarantined instance deletes
 * the only copy the saga keeps of those events. Whether a failing event is considered for quarantine and
 * whether a considered one is actually quarantined are separate conditions, and the javadoc on
 * {@code SagaStatus.QUARANTINED} lists both. An instance can be past its budget and still {@code ACTIVE}, so read its
 * status rather than inferring it from the budget. What failed and where decide nothing once the saga has worked out
 * which instance an event belongs to, so {@code evolve}, {@code react}, the dispatcher and the store all count towards
 * the budget, with {@code OutOfMemoryError} the one exclusion, since that says the JVM ran out of heap rather than
 * anything about the saga's work.
 * <p>
 * Only an event the saga routed to an instance is charged to that instance, and a quarantine records whichever event
 * the instance stopped on. An event it could not route, because the converter or the id extractor threw, is refused
 * on every redelivery instead, because acknowledging it would lose it. Where the subscription offers it again, the
 * refusal is logged once per interval naming the event, the budget when it is set and a fixed five minutes when it is not, so the refusal keeps getting louder even where the
 * budget is switched off. The javadoc on {@code SagaRunner}, the executor the framework builds for this saga, and
 * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0134-a-saga-instance-that-keeps-failing-is-quarantined-at-its-own-position.md">ADR 134</a>
 * have the rest, including what a quarantined instance does afterwards and how to find one.
 * <p>
 * A failing timeout is caught per instance, logged, and left due. A poll fires at most
 * {@code SagaRunnerConfig.timerBatchLimit()} instances, a hundred by default, earliest due first, and a failed fire
 * makes the timer due again one millisecond after the poll that tried it. So an instance whose timer keeps failing is
 * tried again after every instance that was due at that poll. When more than {@code timerBatchLimit} instances keep
 * failing, the healthy ones still fire, each after the failing instances due ahead of it. A store whose
 * {@code findWithDueTimers} ignores that order loses this. {@code SagaRunner} has the details.
 * <p>
 * Commands are dispatched before the state is saved and a lost save retries the step, so a receiver must be idempotent
 * and tolerate the same command arriving more than once per input.
 *
 * <h4>State store</h4>
 * <p>
 * The {@link #store()} attribute selects the {@code SagaStateStore} bean by type, {@link #storeName()} by name (or both to
 * disambiguate). With both unset, the store resolves by convention: the unique {@code SagaStateStore} bean, otherwise the
 * default MongoDB implementation (a {@code saga-<id>} collection), whose state type is read from the factory method's
 * generic return type. A core saga's state serializes with the application's {@code MongoConverter}, like the
 * snapshot store. A flow saga's received events serialize as CloudEvents through the {@code CloudEventConverter}, so they
 * persist by their stable {@code CloudEventTypeMapper} type and a domain event can move to a different package without
 * breaking in-flight saga state.
 * </p>
 *
 * <h4>Command dispatcher</h4>
 * <p>
 * The saga issues user command types, so it needs a {@code CommandDispatcher} bean to run them, resolved from
 * {@link #commandDispatcher()}/{@link #commandDispatcherName()} or the unique {@code CommandDispatcher} bean. There is no
 * default: a dispatcher is usually a lambda over an {@code ApplicationService}, with or without a decider.
 * </p>
 * <p>
 * The Spring Boot starter finds this annotation on a method the bean's class declares, inherits from a superclass, or
 * gets as an interface default method. An override without an annotation of its own runs under the overridden
 * method's annotation, and an override that repeats the annotation uses its own.
 * </p>
 */
@Target({ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Saga {
    /**
     * The unique identifier of the saga (required, no default). It is the durable subscription/checkpoint key.
     */
    String id();

    /**
     * Specify the start position as one of the predefined StartPosition values. Mutually exclusive with
     * {@link #startAtGlobalPosition()}.
     */
    StartPosition startAt() default StartPosition.DEFAULT;

    /**
     * Start after a specific global position. The default of -1 means unset, in which case {@link #startAt()} is used.
     * Mutually exclusive with a non-{@link StartPosition#DEFAULT} {@link #startAt()}.
     * <p>
     * {@code 0} replays from the beginning. A position above {@code 0} is refused at start, since an event that
     * committed below it after you read it would never be delivered. To resume after an event, keep the checkpoint
     * the subscription delivers with it ({@code EventMetadata.getCheckpoint()}) and return it from a
     * {@code SubscriptionResumePoints} bean.
     *
     * @deprecated A position above {@code 0} is refused. Start from {@link StartPosition#BEGINNING} instead, and
     * resume after an event from a {@code SubscriptionResumePoints} bean.
     */
    @Deprecated(forRemoval = true)
    long startAtGlobalPosition() default -1;

    /**
     * Specify if the resume behavior differs from when the saga is started. By default ({@link ResumeBehavior#DEFAULT}),
     * a saga that starts replaying history does so only the first time and resumes from the last received event on
     * restart.
     */
    ResumeBehavior resumeBehavior() default ResumeBehavior.DEFAULT;

    /**
     * Specify how the saga behaves during startup. The default defers to the framework.
     */
    StartupMode startupMode() default StartupMode.DEFAULT;

    /**
     * The capability scope for the saga. {@link Capability#AGNOSTIC} (the default) receives events from all capabilities
     * (stream and DCB), while {@link Capability#STREAM} receives only stream-written events.
     */
    Capability capability() default Capability.AGNOSTIC;

    /**
     * The {@code SagaStateStore} to persist instances into, given as the store bean's type. {@link Void} (the default)
     * leaves the type unset, in which case {@link #storeName()} or convention-based resolution applies. When several
     * beans of the given type exist, disambiguate with {@link #storeName()}.
     */
    Class<?> store() default Void.class;

    /**
     * Optional Spring bean name of the {@code SagaStateStore}. Used on its own to resolve the store by name, or together
     * with {@link #store()} to pick one bean when several of that type exist. An empty string (the default) means unset.
     * With both unset the store resolves by convention (the unique {@code SagaStateStore} bean, otherwise the default
     * MongoDB implementation).
     */
    String storeName() default "";

    /**
     * The {@code CommandDispatcher} that runs the commands the saga issues, given as the bean's type. {@link Void} (the
     * default) leaves the type unset, in which case {@link #commandDispatcherName()} or the unique
     * {@code CommandDispatcher} bean applies.
     */
    Class<?> commandDispatcher() default Void.class;

    /**
     * Optional Spring bean name of the {@code CommandDispatcher}. Used on its own to resolve the dispatcher by name, or
     * together with {@link #commandDispatcher()} to pick one bean when several of that type exist. An empty string (the
     * default) means unset.
     */
    String commandDispatcherName() default "";

    /**
     * Where the saga reads its events from. {@link Source#EVENT_STORE} (the default) uses the framework's asynchronous
     * catch-up and durable subscription models. {@link Source#PUSH} feeds the saga from an external push feed
     * (RabbitMQ, Kafka, ...) instead, wrapped in a replay-then-push catch-up. Select the feed bean with
     * {@link #subscriptionModel()} or {@link #subscriptionModelName()}. Unlike {@link Projection}, only a
     * {@code PushSubscriptionModel} is accepted, since a {@code DomainEventFeed} carries no stream metadata and a saga
     * needs it, see below.
     * <p>
     * A push saga catches up before it goes live: the framework puts a replay in front of the feed, works through the
     * event store's history, and then hands over to the live feed. Set {@link #catchup()} to {@link Catchup#NONE} to
     * skip the replay and take live events only, which is what a saga fed by another application's broker needs, since
     * the local event store holds none of those events.
     * <p>
     * Neither choice takes a start position, so {@link #startAt()}, {@link #startAtGlobalPosition()} and
     * {@link #resumeBehavior()} are rejected rather than silently ignored. The replay always starts at the beginning,
     * and where the live feed resumes after a restart is the broker's business, not Occurrent's.
     * {@link #startupMode()} is the exception, and applies under the default {@link Catchup#FROM_EVENT_STORE}, where
     * {@link StartupMode#BACKGROUND} keeps the replay off the startup path. It is rejected with {@link Catchup#NONE},
     * where there is no replay to wait for.
     * <p>
     * <strong>Forward the Occurrent CloudEvent extensions from your listener.</strong> A saga recognises a redelivered
     * event by its {@code streamid} together with its {@code streamversion}. Push delivery is at-least-once, so an
     * event arriving without both would be reacted to a second time and its commands issued a second time. A
     * {@code position} does not substitute for them. The catch-up leg is safe either way, because it replays from the
     * event store, whose events always carry both. It is the live leg that depends on what the listener forwards, so
     * the saga refuses an event without both unless {@link #redeliveryDetection()} says otherwise.
     */
    Source source() default Source.EVENT_STORE;

    /**
     * Whether a {@link Source#PUSH} saga is backfilled from the event store before it goes live.
     * {@link Catchup#FROM_EVENT_STORE} (the default) replays history once and hands over,
     * {@link Catchup#NONE} goes straight to the live feed and needs no event store at all. Setting this on a
     * {@link Source#EVENT_STORE} saga is rejected, since that saga chooses its history with {@link #startAt()}.
     * <p>
     * A start that finds the stored catch-up marker skips the replay, so a rebuild needs a new {@link #id()}. Under a
     * new id the saga replays the whole history and can repeat everything it did, the state it writes and the commands
     * it dispatches. The default MongoDB store keeps the instances of each saga id in a {@code saga-<id>} collection,
     * so under a new id every instance is recreated from its start event and dispatches its commands again. Stop every
     * instance on the old id before the first one on the new id starts. Stopping them doesn't prevent the repeats.
     * With more than one instance, what else a new id needs depends on where each instance keeps what it builds and
     * which broker queue or consumer group it consumes, as
     * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
     * upgrade guide</a> describes.
     * {@link #historyWithoutEffects()} prevents them, at a cost it describes.
     */
    Catchup catchup() default Catchup.FROM_EVENT_STORE;

    /**
     * What a {@link Source#PUSH} saga does with an event it cannot recognise a redelivery of, one without both a
     * {@code streamid} and a {@code streamversion}. {@link RedeliveryDetection#REQUIRED} (the default) refuses it, so
     * the feed that dropped the metadata announces itself rather than quietly costing the saga its redelivery
     * protection. {@link RedeliveryDetection#BEST_EFFORT} reacts to it anyway, warning once, for a feed that genuinely
     * carries no stream key and a saga whose commands are all safe to receive more than once. Setting this on a
     * {@link Source#EVENT_STORE} saga is rejected, since the event store's own events always carry the metadata and
     * there would be nothing for it to change.
     */
    RedeliveryDetection redeliveryDetection() default RedeliveryDetection.REQUIRED;

    /**
     * Whether the history the saga replays before it first goes live updates the state of each instance without
     * dispatching a command or arming a timer. {@code false} (the default) dispatches the commands of every event a
     * replay delivers, as in 0.34.0.
     * <p>
     * It's for a rebuild under a new {@link #id()}. The saga goes live as soon as that first catch-up has read the
     * history, and every event after that runs {@code onStart} and the reactions as before, whatever extensions it
     * has. The saga's state store records when that happened, so a restart before it goes on applying the history
     * without effects, and a restart after it reacts to the events it hasn't applied, even when no live event arrived
     * before the restart. The in-memory and MongoDB stores record it, and with a store that doesn't, every event is
     * live. So is every event behind a subscription model that doesn't say when its catch-ups begin and end. The
     * catch-up models that say so are {@code CatchupThenPushSubscriptionModel}, {@code StreamCatchupSubscriptionModel},
     * {@code DcbCatchupSubscriptionModel} and {@code CatchupSubscriptionModel}.
     * <p>
     * A saga paused in the middle of that history and resumed at {@code StartAt.now()} is live from the resume, and every
     * event it receives after that runs with its effects. The resume
     * skips the rest of the history, and a start from the stored position doesn't read it either. A later start from the
     * beginning reads it again, and then applies each event the saga hasn't applied yet with its effects.
     * <p>
     * A rebuild under it needs every writer of the events the saga handles stopped from when the old id stops until
     * {@code isLive()} on the new id's {@code SagaSubscription} bean returns {@code true}. An event written in between
     * can be read by the new id's replay, so it updates the state and gets no reaction from either id, and the commands
     * it should have caused are never dispatched.
     * <p>
     * The state store records that the saga is live a moment after the history read ends, on the saga's timer thread,
     * and {@code isLive()} returns {@code true} once it has. On every other node that runs the saga it
     * returns {@code true} at the next poll of the saga's timers there, since each node asks the state store on every
     * poll until the saga is live. If the process crashes before the store has recorded it, or closing the saga
     * gives up after 10 seconds on a store that refuses the write, the store still says the saga is replaying. The
     * restarted saga then applies its catch-up without effects again and logs a WARN, so the writers stay stopped
     * until the restarted saga's {@code isLive()} returns {@code true}.
     */
    boolean historyWithoutEffects() default false;

    /**
     * The {@code PushSubscriptionModel} bean to feed this saga when {@link #source()} is {@link Source#PUSH}, given as
     * the bean's type. {@link Void} (the default) leaves the type unset, in which case {@link #subscriptionModelName()}
     * or the unique {@code PushSubscriptionModel} bean applies. When several beans of the given type exist,
     * disambiguate with {@link #subscriptionModelName()}. Ignored for {@link Source#EVENT_STORE}.
     */
    Class<?> subscriptionModel() default Void.class;

    /**
     * Optional Spring bean name of the {@code PushSubscriptionModel}, used when {@link #source()} is
     * {@link Source#PUSH}. Used on its own to resolve the feed by name, or together with {@link #subscriptionModel()}
     * to pick one bean when several of that type exist. An empty string (the default) means unset. Ignored for
     * {@link Source#EVENT_STORE}.
     */
    String subscriptionModelName() default "";
}
