/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.dsl.saga.blocking;

import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.core.format.EventFormat;
import io.cloudevents.core.provider.EventFormatProvider;
import io.cloudevents.jackson.JsonFormat;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.service.blocking.ApplicationService;
import org.occurrent.application.service.blocking.generic.GenericApplicationService;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.command.CommandDispatcher;
import org.occurrent.command.CommandDispatchers;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.dsl.decider.DeciderApplicationService;
import org.occurrent.dsl.saga.*;
import org.occurrent.dsl.saga.codec.SagaCodec;
import org.occurrent.dsl.saga.codec.SagaStateCodec;
import org.occurrent.dsl.saga.codec.StoredSaga;
import org.occurrent.dsl.saga.flow.*;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("SagaRunner")
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaRunnerTest {

    private static final String PAYMENT_TIMER = "payment";
    private static final Duration LONG_PAYMENT_TIMEOUT = Duration.ofMinutes(30);
    private static final Duration SHORT_PAYMENT_TIMEOUT = Duration.ofMillis(150);
    // Every runner here polls fast, so a timer fires promptly and no test is slowed by the production default (15s). Set
    // the interval explicitly rather than leaning on SagaRunnerConfig.defaults(), so no test depends on that value.
    private static final SagaRunnerConfig FAST_POLL_CONFIG = SagaRunnerConfig.defaults().withTimerPollInterval(Duration.ofMillis(50));

    // --- The tiny order/payment domain described in the test brief ---

    sealed interface OrderEvent permits OrderPlaced, PaymentReserved, OrderShipped, OrderCancelled {
        String eventId();

        String orderId();
    }

    record OrderPlaced(String eventId, String orderId) implements OrderEvent {
    }

    record PaymentReserved(String eventId, String orderId) implements OrderEvent {
    }

    /** Written by the "real application service" and "decider" dispatchers below, never by the saga itself. */
    record OrderShipped(String eventId, String orderId) implements OrderEvent {
    }

    /** Written by the "real application service" and "decider" dispatchers below, never by the saga itself. */
    record OrderCancelled(String eventId, String orderId) implements OrderEvent {
    }

    sealed interface OrderCommand permits ShipOrder, CancelOrder {
        String orderId();
    }

    record ShipOrder(String orderId) implements OrderCommand {
    }

    record CancelOrder(String orderId) implements OrderCommand {
    }

    sealed interface OrderState permits AwaitingPayment, Completed, Cancelled {
    }

    record AwaitingPayment(String orderId) implements OrderState {
    }

    record Completed(String orderId) implements OrderState {
    }

    record Cancelled(String orderId) implements OrderState {
    }

    /**
     * correlateAll returns {@code null} for a blank order id, exercising the "event correlates to no instance" skip
     * path used by {@link CorrelationSkip}; every other test always supplies a real order id.
     */
    private static Saga<OrderEvent, OrderState, OrderCommand> orderFulfillment(Duration paymentTimeout) {
        return Saga.<OrderEvent, OrderState, OrderCommand>builder(null)
                .correlateAll(e -> e.orderId().isBlank() ? null : e.orderId())
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, e) -> new AwaitingPayment(e.orderId()))
                .react(OrderPlaced.class, (state, e) -> List.of(SagaEffect.startTimeout(PAYMENT_TIMER, paymentTimeout)))
                .evolve(PaymentReserved.class, (state, e) -> new Completed(e.orderId()))
                .react(PaymentReserved.class, (state, e) -> List.of(
                        SagaEffect.issue(new ShipOrder(e.orderId())),
                        SagaEffect.cancelTimeout(PAYMENT_TIMER)))
                .evolveOnTimeout(PAYMENT_TIMER, (state, t) -> new Cancelled(t.sagaId()))
                .reactOnTimeout(PAYMENT_TIMER, (state, t) -> List.of(SagaEffect.issue(new CancelOrder(t.sagaId()))))
                .isTerminal(state -> state instanceof Completed || state instanceof Cancelled)
                .build();
    }

    private InMemorySubscriptionModel subscriptionModel;
    private InMemoryEventStore eventStore;
    private CloudEventConverter<OrderEvent> converter;
    private final List<SagaSubscription> subscriptionsToClose = new ArrayList<>();

    @BeforeEach
    void createInstances() {
        subscriptionModel = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(subscriptionModel);
        converter = new JacksonCloudEventConverter.Builder<OrderEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(OrderEvent::eventId).build();
    }

    @AfterEach
    void shutdown() {
        subscriptionsToClose.forEach(SagaSubscription::close);
        subscriptionModel.shutdown();
    }

    private SagaSubscription run(String subscriptionId, Saga<OrderEvent, OrderState, OrderCommand> saga,
                                 SagaStateStore<OrderState> stateStore, CommandDispatcher<OrderCommand> dispatcher, SagaRunnerConfig config) {
        SagaRunner<OrderEvent, OrderCommand> runner = SagaRunner.agnostic(subscriptionModel, converter);
        SagaSubscription subscription = runner.run(subscriptionId, saga, stateStore, dispatcher, null, config);
        subscriptionsToClose.add(subscription);
        return subscription;
    }

    private void write(String orderId, OrderEvent... events) {
        eventStore.write(orderId, converter.toCloudEvents(List.of(events)));
    }

    @Test
    void a_saga_run_without_waiting_returns_before_its_replay_has_folded() throws Exception {
        CountDownLatch foldReached = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
        PushSubscriptionModel pushModel = new PushSubscriptionModel();
        Saga<OrderEvent, OrderState, OrderCommand> saga = Saga.<OrderEvent, OrderState, OrderCommand>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, e) -> new AwaitingPayment(e.orderId()))
                .react(OrderPlaced.class, (state, e) -> List.of(SagaEffect.issue(new ShipOrder(e.orderId()))))
                .build();

        SagaSubscription subscription = SagaRunner.<OrderEvent, OrderCommand>agnostic(pushModel, converter)
                .run("no-wait", saga, SagaStateStore.inMemory(), command -> {
                    issued.add(command);
                    foldReached.countDown();
                    try {
                        assertThat(releaseFold.await(5, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                }, null, FAST_POLL_CONFIG, () -> true, false);
        subscriptionsToClose.add(subscription);

        // The fold parks on another thread, so reaching this line at all is the point: waiting would keep the caller
        // inside run until the whole thing had folded.
        CompletableFuture<Void> pushed = CompletableFuture.runAsync(() -> pushModel.accept(
                CloudEventBuilder.v1(converter.toCloudEvent(new OrderPlaced("e1", "order-1")))
                        .withExtension(new OccurrentCloudEventExtension("order-1", 1L))
                        .build()));
        assertThat(foldReached.await(5, TimeUnit.SECONDS)).isTrue();

        releaseFold.countDown();
        pushed.get(5, TimeUnit.SECONDS);
        assertThat(issued).containsExactly(new ShipOrder("order-1"));
    }

    @Nested
    class EventToCommand {

        @Test
        void a_reservation_completes_the_instance_ships_the_order_and_clears_its_timer() {
            String orderId = "order-1";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = issued::add;
            run("event-to-command", orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, dispatcher, FAST_POLL_CONFIG).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));
            write(orderId, new PaymentReserved(UUID.randomUUID().toString(), orderId));

            await().untilAsserted(() -> assertThat(issued).containsExactly(new ShipOrder(orderId)));
            await().untilAsserted(() -> {
                SagaEnvelope<OrderState> envelope = SagaEnvelopes.of(stateStore, null).find(orderId).orElseThrow();
                assertAll(
                        () -> assertThat(envelope.status()).isEqualTo(SagaStatus.COMPLETED),
                        () -> assertThat(envelope.timers()).isEmpty()
                );
            });
        }
    }

    @Nested
    class ProgrammaticObservation {

        /**
         * The observation facade is justified by serving the programmatic path as well as Spring's, but only the Spring
         * path had coverage: nothing invoked {@code SagaSubscription.instances()} or {@code SagaInstances.findByStatus}.
         * This drives a real saga through the runner and observes it through the handle {@code run(...)} hands back.
         */
        @Test
        void observes_an_instance_through_the_handle_the_runner_returns() {
            String orderId = "order-observed";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            SagaSubscription subscription = run("programmatic-observation", orderFulfillment(LONG_PAYMENT_TIMEOUT),
                    stateStore, command -> {
                    }, FAST_POLL_CONFIG);
            subscription.waitUntilStarted();
            SagaInstances instances = subscription.instances();
            Instant wellAfterNow = Instant.now().plusSeconds(60);

            assertThat(instances.find(orderId)).as("nothing is observable before the saga starts").isEmpty();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));

            await().untilAsserted(() -> assertThat(instances.find(orderId)).isPresent());
            SagaInstance active = instances.find(orderId).orElseThrow();
            assertAll(
                    () -> assertThat(active.sagaId()).isEqualTo(orderId),
                    () -> assertThat(active.status()).isEqualTo(SagaStatus.ACTIVE),
                    () -> assertThat(active.isCompleted()).isFalse(),
                    () -> assertThat(active.createdAt()).isNotNull(),
                    () -> assertThat(active.completedAt()).as("still running").isNull(),
                    () -> assertThat(active.nextTimerAt()).as("the payment timeout is pending").isNotNull(),
                    () -> assertThat(active.currentStep()).as("a core saga has no flow step").isNull(),
                    () -> assertThat(instances.findByStatus(SagaStatus.ACTIVE, wellAfterNow, 10))
                            .extracting(SagaInstance::sagaId).containsExactly(orderId),
                    () -> assertThat(instances.findByStatus(SagaStatus.COMPLETED, wellAfterNow, 10)).isEmpty()
            );

            write(orderId, new PaymentReserved(UUID.randomUUID().toString(), orderId));

            await().untilAsserted(() -> assertThat(instances.find(orderId).orElseThrow().isCompleted()).isTrue());
            SagaInstance completed = instances.find(orderId).orElseThrow();
            assertAll(
                    () -> assertThat(completed.status()).isEqualTo(SagaStatus.COMPLETED),
                    () -> assertThat(completed.completedAt()).isNotNull(),
                    () -> assertThat(completed.nextTimerAt()).as("a terminal instance holds no timers").isNull(),
                    () -> assertThat(instances.findByStatus(SagaStatus.COMPLETED, Instant.now().plusSeconds(60), 10))
                            .extracting(SagaInstance::sagaId).containsExactly(orderId),
                    () -> assertThat(instances.findByStatus(SagaStatus.ACTIVE, Instant.now().plusSeconds(60), 10)).isEmpty()
            );
        }
    }

    @Nested
    class CasContention {

        // Drives the compare-and-set retry with a scripted store: find() is always empty, so every attempt starts the
        // OrderPlaced instance fresh and produces an envelope to save, and compareAndSave decides whether that attempt wins.
        // A failed apply also lists its stream version as pending, through compareAndSaveWithoutState. That write is counted
        // apart, in pendingSaveAttempts, and scripted by the same arguments, so a store that loses or throws loses or throws on both.
        private final class ScriptedCasStore implements SagaStateStore<OrderState> {
            private final IntPredicate savedOnAttempt; // 1-based attempt number, did that save win? Counted separately for each kind of save.
            private final RuntimeException failWith;    // when set, a save throws instead of returning
            int saveAttempts = 0;
            int pendingSaveAttempts = 0;

            ScriptedCasStore(IntPredicate savedOnAttempt, RuntimeException failWith) {
                this.savedOnAttempt = savedOnAttempt;
                this.failWith = failWith;
            }

            @Override
            public SagaStateCodec<OrderState> stateCodec() {
                return SagaStateCodec.identity();
            }

            @Override
            public Optional<StoredSaga> find(@NonNull String sagaId) {
                return Optional.empty();
            }

            @Override
            public Optional<StoredSaga> findWithoutState(@NonNull String sagaId) {
                return Optional.empty();
            }

            @Override
            public boolean compareAndSave(@NonNull StoredSaga saga, long expectedVersion) {
                // The record that lists an input as pending is an insert here, since find() is always empty, and the
                // executor writes an insert in full. It is still counted as the pending save it stands for.
                if (listsAPendingInput(saga)) {
                    return compareAndSaveWithoutState(saga, expectedVersion);
                }
                saveAttempts++;
                if (failWith != null) {
                    throw failWith;
                }
                return savedOnAttempt.test(saveAttempts);
            }

            private boolean listsAPendingInput(StoredSaga saga) {
                return SagaCodec.of(stateCodec(), null).decode(saga).streamMarks().values().stream().anyMatch(marks -> !marks.pending().isEmpty());
            }

            @Override
            public boolean compareAndSaveWithoutState(@NonNull StoredSaga saga, long expectedVersion) {
                pendingSaveAttempts++;
                if (failWith != null) {
                    throw failWith;
                }
                return savedOnAttempt.test(pendingSaveAttempts);
            }

            @Override
            public List<StoredSaga> findWithDueTimers(@NonNull Instant now, int limit) {
                return List.of();
            }


            @Override
            public void delete(@NonNull String sagaId) {
            }
        }

        // Carries the stream metadata a stored event always has, so these stay about what they are named for rather
        // than tripping the redelivery-detection refusal on the way in.
        private CloudEvent orderPlaced(String orderId) {
            CloudEvent event = converter.toCloudEvents(List.of(new OrderPlaced(UUID.randomUUID().toString(), orderId))).getFirst();
            return CloudEventBuilder.v1(event).withExtension(new OccurrentCloudEventExtension(orderId, 1L)).build();
        }

        // Quarantine off, because these tests count saves and a failure record is a save of its own. What is under
        // test here is the compare-and-set retry, not the budget.
        private SagaExecution<OrderEvent, OrderState, OrderCommand> execution(SagaStateStore<OrderState> store, int maxCasAttempts) {
            return execution(store, new SagaRunnerConfig(Duration.ofMinutes(1), 100, maxCasAttempts).disableQuarantine());
        }

        private SagaExecution<OrderEvent, OrderState, OrderCommand> execution(SagaStateStore<OrderState> store, SagaRunnerConfig config) {
            return new SagaExecution<>("cas-retry", orderFulfillment(LONG_PAYMENT_TIMEOUT), store, command -> {
            }, converter, config);
        }

        @Test
        void a_lost_compare_and_set_retries_until_it_wins() {
            ScriptedCasStore store = new ScriptedCasStore(attempt -> attempt >= 3, null);

            execution(store, 5).onCloudEvent(orderPlaced("order-cas-1"));

            assertThat(store.saveAttempts).isEqualTo(3);
        }

        @Test
        void exhausting_the_retries_raises_SagaConcurrencyException_after_exactly_maxCasAttempts_saves() {
            ScriptedCasStore store = new ScriptedCasStore(attempt -> false, null);

            assertThatThrownBy(() -> execution(store, 3).onCloudEvent(orderPlaced("order-cas-2")))
                    .isInstanceOf(SagaConcurrencyException.class)
                    .hasMessageContaining("after 3 attempts");
            assertThat(store.saveAttempts).isEqualTo(3);
            // The pending record is retried on a lost compare-and-set too, and given up after the same number of attempts.
            assertThat(store.pendingSaveAttempts).isEqualTo(3);
        }

        @Test
        void a_non_concurrency_failure_propagates_on_the_first_attempt_without_retrying() {
            RuntimeException storeDown = new IllegalStateException("saga store is down");
            ScriptedCasStore store = new ScriptedCasStore(attempt -> false, storeDown);

            assertThatThrownBy(() -> execution(store, 5).onCloudEvent(orderPlaced("order-cas-3")))
                    .isSameAs(storeDown);
            assertThat(store.saveAttempts).isEqualTo(1);
            // The pending record is tried once and its failure is not what propagates, the apply failure above is.
            assertThat(store.pendingSaveAttempts).isEqualTo(1);
        }

        @Test
        void keeps_the_original_failure_when_the_quarantine_write_throws_the_same_exception() {
            // This store hands out one exception object for every save, so the quarantine write fails with the very
            // object that got us here. Java refuses to suppress an exception under itself, and the caller would see
            // IllegalArgumentException instead of the store failure.
            RuntimeException storeDown = new IllegalStateException("saga store is down");
            ScriptedCasStore store = new ScriptedCasStore(attempt -> false, storeDown);
            SagaRunnerConfig quarantining = new SagaRunnerConfig(Duration.ofMinutes(1), 100, 5).withQuarantineAfter(Duration.ofMinutes(5));

            assertThatThrownBy(() -> execution(store, quarantining).onCloudEvent(orderPlaced("order-cas-4")))
                    .isSameAs(storeDown);
        }
    }

    @Nested
    class RealApplicationServiceDispatcher {

        @Test
        void a_plain_lambda_over_an_ApplicationService_dispatches_commands_without_a_decider() {
            String orderId = "order-2";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            // A separate, unwired event store: writes here must never feed back into this saga's own subscription.
            InMemoryEventStore commandEventStore = new InMemoryEventStore();
            ApplicationService<OrderEvent> applicationService = new GenericApplicationService<>(commandEventStore, converter);
            CommandDispatcher<OrderCommand> dispatcher = cmd -> applicationService.execute(cmd.orderId(), events -> List.of(toShipmentEvent(cmd)));
            run("real-application-service", orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, dispatcher, FAST_POLL_CONFIG).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));
            write(orderId, new PaymentReserved(UUID.randomUUID().toString(), orderId));

            await().untilAsserted(() -> {
                List<OrderEvent> commandEvents = commandEventStore.read(orderId).eventList().stream().map(converter::toDomainEvent).toList();
                assertThat(commandEvents).containsExactly(new OrderShipped(commandEvents.getFirst().eventId(), orderId));
            });
        }

        private OrderEvent toShipmentEvent(OrderCommand cmd) {
            return switch (cmd) {
                case ShipOrder shipOrder -> new OrderShipped(UUID.randomUUID().toString(), shipOrder.orderId());
                case CancelOrder cancelOrder -> new OrderCancelled(UUID.randomUUID().toString(), cancelOrder.orderId());
            };
        }
    }

    @Nested
    class TimerFires {

        @Test
        void an_unpaid_order_is_cancelled_once_its_payment_timer_expires() {
            String orderId = "order-3";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = issued::add;
            run("timer-fires", orderFulfillment(SHORT_PAYMENT_TIMEOUT), stateStore, dispatcher, FAST_POLL_CONFIG).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));

            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(issued).containsExactly(new CancelOrder(orderId)));
            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                SagaEnvelope<OrderState> envelope = SagaEnvelopes.of(stateStore, null).find(orderId).orElseThrow();
                assertAll(
                        () -> assertThat(envelope.status()).isEqualTo(SagaStatus.COMPLETED),
                        () -> assertThat(envelope.state()).isEqualTo(new Cancelled(orderId)),
                        () -> assertThat(envelope.timers()).isEmpty()
                );
            });
        }
    }

    @Nested
    class TimerCancelledByEvent {

        @Test
        void a_reservation_arriving_before_the_timer_fires_cancels_it_so_no_cancellation_ever_follows() {
            String orderId = "order-4";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = issued::add;
            run("timer-cancelled", orderFulfillment(SHORT_PAYMENT_TIMEOUT), stateStore, dispatcher, FAST_POLL_CONFIG).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));
            write(orderId, new PaymentReserved(UUID.randomUUID().toString(), orderId));

            await().untilAsserted(() -> assertThat(issued).containsExactly(new ShipOrder(orderId)));
            // Outlive the (short) payment timeout by a comfortable margin: if cancellation were not wired up, the
            // timer poller would have fired CancelOrder well within this window.
            await().pollDelay(SHORT_PAYMENT_TIMEOUT.multipliedBy(3)).atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(issued).containsExactly(new ShipOrder(orderId)));
        }
    }

    @Nested
    class CorrelationSkip {

        @Test
        void an_event_that_correlates_to_no_instance_is_ignored() {
            String goodOrderId = "order-5";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = issued::add;
            run("correlation-skip", orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, dispatcher, FAST_POLL_CONFIG).waitUntilStarted();

            // A blank order id correlates to null per orderFulfillment()'s correlateAll and must be skipped.
            write("blank-stream", new OrderPlaced(UUID.randomUUID().toString(), ""));
            // A witness on a real order id proves the blank event has already had its chance to be processed.
            write(goodOrderId, new OrderPlaced(UUID.randomUUID().toString(), goodOrderId));
            write(goodOrderId, new PaymentReserved(UUID.randomUUID().toString(), goodOrderId));

            await().untilAsserted(() -> assertThat(issued).containsExactly(new ShipOrder(goodOrderId)));
            assertThat(SagaEnvelopes.of(stateStore, null).find("")).isEmpty();
        }

        /**
         * The redelivery refusal comes after the saga has said which instance an event belongs to, so an event it
         * correlates to no instance returns before reaching that check. Nothing said so until this test, and a change
         * that put the check ahead of the correlation made every such event refuse under REQUIRED instead. A push feed
         * is what makes the case reachable, since an event store always writes the extensions the check looks for.
         */
        @Test
        void an_event_that_correlates_to_no_instance_is_ignored_even_when_it_carries_nothing_to_detect_a_redelivery_with() {
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            SagaSubscription subscription = SagaRunner.<OrderEvent, OrderCommand>agnostic(pushModel, converter)
                    .run("uncorrelated-without-dedup", orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, issued::add, null, FAST_POLL_CONFIG);
            subscriptionsToClose.add(subscription);

            // None of the Occurrent extensions, which is what a listener forwarding a converter-produced CloudEvent
            // delivers, and a blank order id, which correlateAll answers null for.
            Throwable refusal = catchThrowable(() -> pushModel.accept(converter.toCloudEvent(new OrderPlaced("e1", ""))));

            assertAll(
                    () -> assertThat(refusal).isNull(),
                    () -> assertThat(issued).isEmpty(),
                    () -> assertThat(SagaEnvelopes.of(stateStore, null).find("")).isEmpty()
            );
        }
    }

    @Nested
    @DisplayName("when a saga subscribed under a new id is delivered its history, which it applies without effects only if it opts in")
    class BeforeTheStartPoint {

        private static final String SAGA_ID = "before-the-start-point";

        // Null while no runner is subscribed, so an event written then is only in the history
        private final AtomicReference<PushSubscriptionModel> liveFeed = new AtomicReference<>();
        private final InMemoryEventStore history = new InMemoryEventStore(events -> {
            PushSubscriptionModel feed = liveFeed.get();
            if (feed != null) {
                feed.accept(events);
            }
        });
        private final SagaStateStore<OrderState> store = SagaStateStore.inMemory();
        private final List<String> issued = new CopyOnWriteArrayList<>();
        private CatchupThenPushSubscriptionModel runningModel;

        @Test
        void replayed_history_folds_every_instance_without_dispatching_a_command_or_arming_a_timer() {
            // Given
            writeHistory("waiting", new OrderPlaced("e1", "waiting"));
            writeHistory("paid", new OrderPlaced("e2", "paid"), new PaymentReserved("e3", "paid"));

            // When
            startOverCatchUp(history);

            // Then
            assertAll(
                    () -> assertThat(instance("waiting").state()).as("state folded from history").isEqualTo(new AwaitingPayment("waiting")),
                    () -> assertThat(instance("paid").state()).as("state folded from history").isEqualTo(new Completed("paid")),
                    () -> assertThat(issued).as("no command is dispatched for an event before the start point").isEmpty(),
                    () -> assertThat(instance("waiting").timers()).as("no timer is armed for an event before the start point").isEmpty(),
                    () -> assertThat(instance("paid").timers()).as("no timer is armed for an event before the start point").isEmpty()
            );
        }

        @Test
        void live_events_after_the_handover_dispatch_their_commands_and_a_live_start_runs_onStart() {
            // Given
            writeHistory("waiting", new OrderPlaced("e1", "waiting"));
            startOverCatchUp(history);

            // When
            writeHistory("waiting", new PaymentReserved("e2", "waiting"));
            writeHistory("fresh", new OrderPlaced("e3", "fresh"));

            // Then
            awaitIssued("live events dispatch, and only live events", "paid waiting", "onStart fresh", "placed fresh");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(instance("fresh").timers()).as("a live start event arms its timer")
                            .extracting(SagaEnvelope.TimerEntry::name).containsExactly(PAYMENT_TIMER));
        }

        @Test
        void an_event_written_while_the_history_is_still_being_read_is_live_and_dispatches() throws Exception {
            // Given
            writeHistory("old", new OrderPlaced("e1", "old"));
            CountDownLatch reading = new CountDownLatch(1);
            CountDownLatch releaseRead = new CountDownLatch(1);
            PositionOrderedReader gatedHistory = new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return history.readInPositionOrder(filter, range).peek(event -> {
                        reading.countDown();
                        try {
                            assertThat(releaseRead.await(10, TimeUnit.SECONDS)).as("the history read is released").isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                }

                @Override
                public long currentPosition() {
                    return history.currentPosition();
                }

                @Override
                public boolean writesPosition() {
                    return history.writesPosition();
                }
            };
            FutureTask<SagaSubscription> starting = new FutureTask<>(() -> startOverCatchUp(gatedHistory));
            Thread runner = new Thread(starting, "saga-runner-start");
            runner.setDaemon(true);
            runner.start();
            assertThat(reading.await(5, TimeUnit.SECONDS)).as("control: the history is being read").isTrue();

            // When
            writeHistory("during", new OrderPlaced("e2", "during"));
            releaseRead.countDown();
            starting.get(10, TimeUnit.SECONDS);

            // Then
            awaitIssued("the event written after the replay began is not history", "onStart during", "placed during");
        }

        @Test
        void a_restart_of_a_saga_that_went_live_dispatches_for_replayed_events_it_has_not_applied() {
            // Given
            writeHistory("old", new OrderPlaced("e1", "old"));
            SagaSubscription first = startOverCatchUp(history);
            writeHistory("live", new OrderPlaced("e2", "live"));
            awaitIssued("control: the saga went live", "onStart live", "placed live");
            stop(first);
            writeHistory("offline", new OrderPlaced("e3", "offline"));

            // When
            startOverCatchUp(history);

            // Then
            awaitIssued("a live saga reacts to replayed events, and skips those it already applied", "onStart offline", "placed offline");
        }

        @Test
        void a_store_already_holding_an_instance_dispatches_for_the_replayed_history_as_0_34_did() {
            // Given an instance written under another id, so this id has a populated store and nothing recorded
            SagaStateStoreActivations activations = (SagaStateStoreActivations) store;
            SagaSubscription seed = startOverCatchUp("seed", history);
            writeHistory("legacy", new OrderPlaced("e1", "legacy"));
            awaitIssued("control: the store holds an instance", "onStart legacy", "placed legacy");
            stop(seed);
            writeHistory("missed", new OrderPlaced("e2", "missed"));

            // When
            startOverCatchUp(history);

            // Then the legacy event is new to this id's subscription too, but the instance already applied it
            awaitIssued("replayed events react for an adopted id", "onStart missed", "placed missed");
            assertThat(activations.activate(SAGA_ID)).as("the adopted id is recorded live")
                    .isEqualTo(SagaStateStoreActivations.SagaActivation.LIVE);
        }

        @Test
        void an_event_held_until_a_start_event_also_in_history_dispatches_nothing() {
            // Given a payment of another stream that comes before the start event
            writeHistory("payment-of-early", new PaymentReserved("e1", "early"));
            writeHistory("early", new OrderPlaced("e2", "early"));

            // When
            startOverCatchUp(SAGA_ID, history, FAST_POLL_CONFIG.applyHistoryWithoutEffects().withKeepEventsBeforeTheStart(true));

            // Then
            assertAll(
                    () -> assertThat(instance("early").state()).as("the held event is folded").isEqualTo(new Completed("early")),
                    () -> assertThat(issued).as("neither the held event nor the start dispatches").isEmpty(),
                    () -> assertThat(instance("early").timers()).as("no timer is armed").isEmpty()
            );
        }

        @Test
        void an_event_held_from_history_stays_without_effects_when_a_live_start_event_folds_it() {
            // Given
            writeHistory("payment-of-early", new PaymentReserved("e1", "early"));
            startOverCatchUp(SAGA_ID, history, FAST_POLL_CONFIG.applyHistoryWithoutEffects().withKeepEventsBeforeTheStart(true));

            // When
            writeHistory("early", new OrderPlaced("e2", "early"));

            // Then
            awaitIssued("the live start dispatches, the event held from history does not", "onStart early", "placed early");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(instance("early").state()).as("the held event is folded").isEqualTo(new Completed("early")));
            assertThat(issued).as("nothing more is dispatched once the held event is folded")
                    .containsExactlyInAnyOrder("onStart early", "placed early");
        }

        @Test
        void a_subscription_model_that_announces_no_catch_up_dispatches_from_the_first_event() {
            // Given
            subscriptionsToClose.add(SagaRunner.<OrderEvent, String>agnostic(subscriptionModel, converter)
                    .run(SAGA_ID, saga(), store, issued::add, null, FAST_POLL_CONFIG.applyHistoryWithoutEffects()));

            // When
            write("plain", new OrderPlaced("e1", "plain"));

            // Then
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(issued).containsExactlyInAnyOrder("onStart plain", "placed plain"));
        }

        @Test
        void a_saga_that_does_not_apply_its_history_without_effects_dispatches_for_the_replayed_history() {
            // Given
            writeHistory("waiting", new OrderPlaced("e1", "waiting"));
            writeHistory("paid", new OrderPlaced("e2", "paid"), new PaymentReserved("e3", "paid"));

            // When
            startOverCatchUp(SAGA_ID, history, FAST_POLL_CONFIG);

            // Then
            awaitIssued("the whole replayed history dispatches", "onStart waiting", "placed waiting", "onStart paid", "placed paid", "paid paid");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(instance("waiting").timers()).as("a replayed start event arms its timer")
                            .extracting(SagaEnvelope.TimerEntry::name).containsExactly(PAYMENT_TIMER));
        }

        @Test
        void a_restart_in_the_middle_of_the_history_read_applies_the_replayed_history_without_effects_again() {
            // Given a run that is closed while its history is still being read
            writeHistory("old", new OrderPlaced("e1", "old"));
            writeHistory("live", new OrderPlaced("e2", "live"));
            ManualCatchUpModel beforeCrash = new ManualCatchUpModel();
            SagaSubscription first = startOverManualCatchUp(beforeCrash);
            beforeCrash.readHistory(storedEvent("old"));
            assertThat(issued).as("control: history dispatches nothing").isEmpty();
            first.close();
            // and retention deletes the instance the history started
            store.delete("old");

            // When the restarted catch-up reads the history again, as it does from an older checkpoint, and hands over
            ManualCatchUpModel afterCrash = new ManualCatchUpModel();
            startOverManualCatchUp(afterCrash);
            afterCrash.replayHistory(storedEvent("old"));
            afterCrash.handOver();
            afterCrash.deliver(storedEvent("live"));

            // Then
            assertThat(issued).as("nothing is dispatched for old, whose start event is history again after the restart")
                    .noneMatch(command -> command.endsWith(" old"));
            assertThat(issued).as("the event delivered after the handover dispatches")
                    .containsExactlyInAnyOrder("onStart live", "placed live");
            assertThat(instance("old").timers()).as("no timer is armed for old").isEmpty();
            assertThat(((SagaStateStoreActivations) store).activate(SAGA_ID)).as("the saga is recorded live after the handover")
                    .isEqualTo(SagaStateStoreActivations.SagaActivation.LIVE);
        }

        @Test
        void a_restart_after_the_history_read_dispatches_for_an_event_not_yet_applied_even_without_a_handover() {
            // Given a run that gets past its history read, but is closed before the model hands over to live delivery
            writeHistory("old", new OrderPlaced("e1", "old"));
            ManualCatchUpModel beforeCrash = new ManualCatchUpModel();
            SagaSubscription first = startOverManualCatchUp(beforeCrash);
            beforeCrash.replayHistory(storedEvent("old"));
            first.close();
            writeHistory("missed", new OrderPlaced("e2", "missed"));

            // When the restarted catch-up reads both events
            ManualCatchUpModel afterCrash = new ManualCatchUpModel();
            startOverManualCatchUp(afterCrash);
            afterCrash.replayHistory(storedEvent("old"), storedEvent("missed"));

            // Then
            assertThat(issued).as("the saga was recorded live at the end of the history read, so only the unapplied event dispatches")
                    .containsExactlyInAnyOrder("onStart missed", "placed missed");
        }

        @Test
        void a_restart_after_the_handover_with_no_live_event_dispatches_for_an_event_written_while_it_was_down() {
            // Given a run that reads its history and hands over, but is stopped before any live delivery
            writeHistory("old", new OrderPlaced("e1", "old"));
            SagaSubscription first = startOverCatchUp(history);
            assertThat(issued).as("control: nothing was delivered live").isEmpty();
            stop(first);
            writeHistory("offline", new OrderPlaced("e2", "offline"));

            // When
            startOverCatchUp(history);

            // Then
            awaitIssued("an event written while the saga was down is not history", "onStart offline", "placed offline");
        }

        @Test
        void a_catch_up_is_told_its_history_is_read_without_waiting_for_the_store_to_record_the_saga_live() throws InterruptedException {
            // Given a store that doesn't finish recording the saga live until it is released
            writeHistory("old", new OrderPlaced("e1", "old"));
            CountDownLatch recordingLive = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ManualCatchUpModel model = new ManualCatchUpModel();
            SagaSubscription subscription = SagaRunner.<OrderEvent, String>agnostic(model, converter)
                    .run(SAGA_ID, saga(), storeThatHoldsGoingLive(recordingLive, release), issued::add, null, FAST_POLL_CONFIG.applyHistoryWithoutEffects());
            subscriptionsToClose.add(subscription);
            CountDownLatch catchUpReturned = new CountDownLatch(1);
            Thread catchUp = new Thread(() -> {
                model.replayHistory(storedEvent("old"));
                catchUpReturned.countDown();
            });

            try {
                // When
                catchUp.start();

                // Then
                assertThat(catchUpReturned.await(5, TimeUnit.SECONDS)).as("the catch-up is not held up by the store").isTrue();
                model.handOver();
                assertThat(recordingLive.await(5, TimeUnit.SECONDS)).as("control: the timer poll records the saga live, and the store is holding it").isTrue();
            } finally {
                release.countDown();
                catchUp.join(Duration.ofSeconds(10));
                subscription.close();
            }
        }

        @Test
        void a_close_while_the_saga_is_recording_that_it_went_live_waits_for_that_write() throws InterruptedException {
            // Given a catch-up that has read its history, and a store holding the write that records the saga live
            writeHistory("old", new OrderPlaced("e1", "old"));
            CountDownLatch recordingLive = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ManualCatchUpModel model = new ManualCatchUpModel();
            // No timer poll comes due during the test, so no poll can be what records the saga live
            SagaRunnerConfig noPoll = SagaRunnerConfig.defaults().withTimerPollInterval(Duration.ofHours(1)).applyHistoryWithoutEffects();
            SagaSubscription subscription = SagaRunner.<OrderEvent, String>agnostic(model, converter)
                    .run(SAGA_ID, saga(), storeThatHoldsGoingLive(recordingLive, release), issued::add, null, noPoll);
            subscriptionsToClose.add(subscription);
            model.replayHistory(storedEvent("old"));
            boolean writeStarted = recordingLive.await(5, TimeUnit.SECONDS);
            CountDownLatch closeReturned = new CountDownLatch(1);
            Thread closing = new Thread(() -> {
                subscription.close();
                closeReturned.countDown();
            });

            // When close starts while the write is held, and the write is released within the time close waits
            boolean returnedWhileHeld;
            try {
                closing.start();
                returnedWhileHeld = closeReturned.await(500, TimeUnit.MILLISECONDS);
            } finally {
                release.countDown();
            }
            boolean returnedAfterRelease = closeReturned.await(10, TimeUnit.SECONDS);

            // Then
            assertAll(
                    () -> assertThat(writeStarted).as("the write recording the saga live started without a timer poll").isTrue(),
                    () -> assertThat(returnedWhileHeld).as("close waits for the write").isFalse(),
                    () -> assertThat(returnedAfterRelease).as("close returns once the write is done").isTrue(),
                    () -> assertThat(((SagaStateStoreActivations) store).activate(SAGA_ID)).as("the saga is recorded live when close has returned")
                            .isEqualTo(SagaStateStoreActivations.SagaActivation.LIVE)
            );
        }

        // The in-memory store with every capability it has, except that goLive waits until released
        @SuppressWarnings("unchecked")
        private SagaStateStore<OrderState> storeThatHoldsGoingLive(CountDownLatch entered, CountDownLatch release) {
            return (SagaStateStore<OrderState>) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{SagaStateStore.class, SagaStateStoreQueries.class, SagaStateStoreActivations.class, SagaStateStoreSkippedInputs.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("goLive")) {
                            entered.countDown();
                            if (!release.await(30, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("goLive was never released");
                            }
                        }
                        try {
                            return method.invoke(store, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        }

        @Test
        void a_live_event_carrying_the_history_extension_dispatches_with_the_option_on() {
            // Given
            startOverCatchUp(history);

            // When
            writeCarryingTheHistoryExtension("marked", new OrderPlaced("e1", "marked"));

            // Then
            awaitIssued("an extension on an incoming event does not make it history", "onStart marked", "placed marked");
        }

        @Test
        void a_live_event_carrying_the_history_extension_dispatches_with_the_option_off() {
            // Given
            startOverCatchUp(SAGA_ID, history, FAST_POLL_CONFIG);

            // When
            writeCarryingTheHistoryExtension("marked", new OrderPlaced("e1", "marked"));

            // Then
            awaitIssued("a saga without the option ignores the extension", "onStart marked", "placed marked");
        }

        private void writeCarryingTheHistoryExtension(String orderId, OrderEvent event) {
            history.write(orderId, converter.toCloudEvents(List.of(event)).stream()
                    .map(cloudEvent -> CloudEventBuilder.from(cloudEvent).withExtension("occurrentsagahistory", "true").build())
                    .toList());
        }

        private SagaSubscription startOverManualCatchUp(ManualCatchUpModel model) {
            SagaSubscription subscription = SagaRunner.<OrderEvent, String>agnostic(model, converter)
                    .run(SAGA_ID, saga(), store, issued::add, null, FAST_POLL_CONFIG.applyHistoryWithoutEffects());
            subscriptionsToClose.add(subscription);
            return subscription;
        }

        // The event as the store holds it, with its stream id and stream version
        private CloudEvent storedEvent(String orderId) {
            return history.read(orderId).events().toList().get(0);
        }

        private Saga<OrderEvent, OrderState, String> saga() {
            return Saga.<OrderEvent, OrderState, String>builder(null)
                    .correlateAll(OrderEvent::orderId)
                    .startsOn(OrderPlaced.class)
                    .evolve(OrderPlaced.class, (state, e) -> new AwaitingPayment(e.orderId()))
                    .evolve(PaymentReserved.class, (state, e) -> new Completed(e.orderId()))
                    .onStart((OrderState state, OrderEvent e) -> List.of(SagaEffect.issue("onStart " + e.orderId())))
                    .react(OrderPlaced.class, (state, e) -> List.of(
                            SagaEffect.issue("placed " + e.orderId()),
                            SagaEffect.startTimeout(PAYMENT_TIMER, LONG_PAYMENT_TIMEOUT)))
                    .react(PaymentReserved.class, (state, e) -> List.of(SagaEffect.issue("paid " + e.orderId())))
                    .build();
        }

        private void writeHistory(String orderId, OrderEvent... events) {
            history.write(orderId, converter.toCloudEvents(List.of(events)));
        }

        private SagaSubscription startOverCatchUp(PositionOrderedReader reader) {
            return startOverCatchUp(SAGA_ID, reader);
        }

        // Live events are delivered on the model's own thread, so what they dispatch is awaited
        private void awaitIssued(String property, String... commands) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(List.copyOf(issued)).as(property).containsExactlyInAnyOrder(commands));
        }

        private void stop(SagaSubscription subscription) {
            subscription.close();
            runningModel.shutdown();
            liveFeed.set(null);
            issued.clear();
        }

        private SagaSubscription startOverCatchUp(String subscriptionId, PositionOrderedReader reader) {
            return startOverCatchUp(subscriptionId, reader, FAST_POLL_CONFIG.applyHistoryWithoutEffects());
        }

        // A new model without a checkpoint store replays the whole history, as a restart does
        private SagaSubscription startOverCatchUp(String subscriptionId, PositionOrderedReader reader, SagaRunnerConfig config) {
            PushSubscriptionModel feed = new PushSubscriptionModel();
            feed.liveFeedReady();
            liveFeed.set(feed);
            CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
            runningModel = model;
            SagaSubscription subscription = SagaRunner.<OrderEvent, String>agnostic(model, converter)
                    .run(subscriptionId, saga(), store, issued::add, null, config);
            subscriptionsToClose.add(subscription);
            await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(subscriptionId) && !model.isCatchingUp(subscriptionId));
            return subscription;
        }

        private SagaEnvelope<OrderState> instance(String orderId) {
            return SagaEnvelopes.of(store, null).find(orderId).orElseThrow();
        }
    }

    // Delivers on the calling thread and hands over only when told to, so a test can close a saga between the end of the
    // history read and the handover
    private static final class ManualCatchUpModel implements Subscribable, ReplayAwareSubscriptions {
        private final Object episode = new Object();
        // Stays null when the saga doesn't listen, which is the case once it's recorded live
        private CatchupListener listener;
        private Consumer<CloudEvent> action;
        private boolean catchingUp = true;

        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            this.action = action;
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }

        @Override
        public boolean isCatchingUp(String subscriptionId) {
            return catchingUp;
        }

        @Override
        public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
            this.listener = listener;
            return true;
        }

        // Delivers history without ever saying the read ended
        void readHistory(CloudEvent... events) {
            if (listener != null) {
                listener.catchupStarted(episode);
            }
            Stream.of(events).forEach(this::deliver);
        }

        void replayHistory(CloudEvent... events) {
            readHistory(events);
            if (listener != null) {
                listener.historyRead(episode);
            }
        }

        void deliver(CloudEvent event) {
            action.accept(event);
        }

        void handOver() {
            catchingUp = false;
        }
    }

    @Nested
    class ReplayDedup {

        // InMemorySubscriptionModel cannot replay to a new subscription, so these drive a PushSubscriptionModel
        // instead, which redelivers whatever you hand it twice. That is also the shape a broker listener has.
        // Ships on every OrderPlaced and never becomes terminal, so a second delivery is governed by dedup alone
        // rather than by the terminal-instance skip, which would hide the thing under test.
        private Saga<OrderEvent, OrderState, OrderCommand> shipsOnEveryPlaced() {
            return Saga.<OrderEvent, OrderState, OrderCommand>builder(null)
                    .correlateAll(OrderEvent::orderId)
                    .startsOn(OrderPlaced.class)
                    .evolve(OrderPlaced.class, (state, e) -> new AwaitingPayment(e.orderId()))
                    .react(OrderPlaced.class, (state, e) -> List.of(SagaEffect.issue(new ShipOrder(e.orderId()))))
                    .build();
        }

        private SagaSubscription runOn(PushSubscriptionModel pushModel, String subscriptionId,
                                       SagaStateStore<OrderState> stateStore, CommandDispatcher<OrderCommand> dispatcher) {
            return runOn(pushModel, subscriptionId, stateStore, dispatcher, FAST_POLL_CONFIG);
        }

        private SagaSubscription runOn(PushSubscriptionModel pushModel, String subscriptionId,
                                       SagaStateStore<OrderState> stateStore, CommandDispatcher<OrderCommand> dispatcher,
                                       SagaRunnerConfig config) {
            SagaSubscription subscription = SagaRunner.<OrderEvent, OrderCommand>agnostic(pushModel, converter)
                    .run(subscriptionId, shipsOnEveryPlaced(), stateStore, dispatcher, null, config);
            subscriptionsToClose.add(subscription);
            return subscription;
        }

        private CloudEvent taggedEvent(OrderEvent event, String streamId, long streamVersion) {
            return CloudEventBuilder.v1(converter.toCloudEvent(event))
                    .withExtension(new OccurrentCloudEventExtension(streamId, streamVersion))
                    .build();
        }

        @Test
        void a_redelivered_event_carrying_its_stream_version_is_recognised_and_not_reacted_to_twice() {
            // Given a saga fed by a push model, as a broker listener would
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            runOn(pushModel, "push-dedup", stateStore, issued::add);
            CloudEvent placed = taggedEvent(new OrderPlaced("e1", "order-1"), "order-1", 1L);

            // When the same event is delivered twice, which at-least-once delivery does
            pushModel.accept(placed);
            pushModel.accept(placed);

            // Then the reaction ran once
            assertThat(issued).containsExactly(new ShipOrder("order-1"));
        }

        @Test
        void an_event_carrying_no_stream_metadata_is_refused_by_default_and_no_command_is_issued() {
            // Given the same saga fed events with none of the Occurrent extensions, which is what a listener that
            // forwards a converter-produced CloudEvent delivers
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            runOn(pushModel, "push-no-dedup", stateStore, issued::add);
            CloudEvent placed = converter.toCloudEvent(new OrderPlaced("e1", "order-2"));

            // When
            Throwable refusal = catchThrowable(() -> pushModel.accept(placed));

            // Then the refusal reaches the feed, so the event goes unacknowledged instead of the saga silently taking
            // on duplicate commands, and it names the way out
            assertAll(
                    () -> assertThat(refusal).isInstanceOf(SagaRedeliveryDetectionException.class)
                            .hasMessageContaining("push-no-dedup")
                            .hasMessageContaining("BEST_EFFORT"),
                    () -> assertThat(issued).isEmpty()
            );
        }

        @Test
        void an_event_carrying_no_stream_metadata_is_reacted_to_twice_under_best_effort() {
            // Given a saga that knowingly accepts a feed carrying none of the metadata, which is what another
            // application's broker delivers
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            runOn(pushModel, "push-best-effort", stateStore, issued::add,
                    FAST_POLL_CONFIG.withRedeliveryDetection(RedeliveryDetection.BEST_EFFORT));
            CloudEvent placed = converter.toCloudEvent(new OrderPlaced("e1", "order-2"));

            // When
            pushModel.accept(placed);
            pushModel.accept(placed);

            // Then the command goes out twice, which is the cost BEST_EFFORT accepts. Pinned so the consequence of
            // opting out is written down as behaviour rather than only in prose.
            assertThat(issued).containsExactly(new ShipOrder("order-2"), new ShipOrder("order-2"));
        }

        @Test
        void an_event_that_has_been_through_cloud_events_json_still_deduplicates() {
            // Given the realistic broker shape: the stored event serialized out and rebuilt on the listener side,
            // which turns the streamversion extension into a string
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            runOn(pushModel, "push-json-dedup", stateStore, issued::add);
            EventFormat json = requireNonNull(EventFormatProvider.getInstance().resolveFormat(JsonFormat.CONTENT_TYPE));
            CloudEvent roundTripped = json.deserialize(json.serialize(taggedEvent(new OrderPlaced("e1", "order-3"), "order-3", 1L)));

            // When
            pushModel.accept(roundTripped);
            pushModel.accept(roundTripped);

            // Then dedup still works, so the round trip did not cost the saga its redelivery protection
            assertThat(issued).containsExactly(new ShipOrder("order-3"));
        }
    }

    @Nested
    class DeciderDispatcher {

        @Test
        void CommandDispatchers_decider_wires_a_decider_backed_ApplicationService_as_the_dispatcher() {
            String orderId = "order-6";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            InMemoryEventStore commandEventStore = new InMemoryEventStore();
            ApplicationService<OrderEvent> applicationService = new GenericApplicationService<>(commandEventStore, converter);
            DeciderApplicationService<OrderEvent> deciderApplicationService = new DeciderApplicationService<>(applicationService);
            Decider<OrderCommand, Void, OrderEvent> shipmentDecider = Decider.create(
                    null,
                    (OrderCommand cmd, Void state) -> List.of(switch (cmd) {
                        case ShipOrder shipOrder -> new OrderShipped(UUID.randomUUID().toString(), shipOrder.orderId());
                        case CancelOrder cancelOrder -> new OrderCancelled(UUID.randomUUID().toString(), cancelOrder.orderId());
                    }),
                    (state, event) -> state
            );
            CommandDispatcher<OrderCommand> dispatcher = CommandDispatchers.decider(deciderApplicationService, shipmentDecider, OrderCommand::orderId);
            run("decider-dispatcher", orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, dispatcher, FAST_POLL_CONFIG).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));
            write(orderId, new PaymentReserved(UUID.randomUUID().toString(), orderId));

            await().untilAsserted(() -> {
                List<OrderEvent> commandEvents = commandEventStore.read(orderId).eventList().stream().map(converter::toDomainEvent).toList();
                assertThat(commandEvents).hasSize(1);
                assertThat(commandEvents.getFirst()).isInstanceOf(OrderShipped.class);
            });
        }
    }

    @Nested
    class CrashBetweenDispatchAndSave {

        @Test
        void a_dispatcher_that_fails_once_still_gets_the_command_delivered_exactly_once_after_redelivery() {
            // InMemorySubscription retries a failed delivery of the SAME cloud event through its RetryStrategy
            // (see InMemorySubscription.run -> executeWithRetry), which is exactly the at-least-once redelivery this
            // proves: the failed attempt dispatches nothing and only lists its stream version as pending, so the
            // eventual, successful redelivery is the only one that records the command and completes the instance.
            String orderId = "order-7";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            AtomicInteger shipAttempts = new AtomicInteger();
            CommandDispatcher<OrderCommand> flaky = cmd -> {
                if (cmd instanceof ShipOrder && shipAttempts.getAndIncrement() == 0) {
                    throw new RuntimeException("simulated dispatch failure");
                }
                issued.add(cmd);
            };
            run("crash-between-dispatch-and-save", orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, flaky, FAST_POLL_CONFIG).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));
            write(orderId, new PaymentReserved(UUID.randomUUID().toString(), orderId));

            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(issued).containsExactly(new ShipOrder(orderId)));
            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                SagaEnvelope<OrderState> envelope = SagaEnvelopes.of(stateStore, null).find(orderId).orElseThrow();
                assertAll(
                        () -> assertThat(shipAttempts.get()).isGreaterThanOrEqualTo(2),
                        () -> assertThat(envelope.status()).isEqualTo(SagaStatus.COMPLETED),
                        // Three saves: OrderPlaced, then the failed PaymentReserved, then its successful redelivery. With quarantine
                        // off the failed attempt still lists its stream version as pending, which is one save, and the pending
                        // record is no failure, so failure() below stays null.
                        () -> assertThat(envelope.version()).isEqualTo(3),
                        () -> assertThat(envelope.failure()).isNull()
                );
            });
        }
    }

    @Nested
    class DispatchAll {

        /** Reacts to OrderPlaced with two commands in one list, unlike orderFulfillment's single-command reactions. */
        private static Saga<OrderEvent, OrderState, OrderCommand> issuesTwoCommandsOnStart() {
            return Saga.<OrderEvent, OrderState, OrderCommand>builder(null)
                    .correlateAll(OrderEvent::orderId)
                    .startsOn(OrderPlaced.class)
                    .evolve(OrderPlaced.class, (state, e) -> new Completed(e.orderId()))
                    .react(OrderPlaced.class, (state, e) -> List.of(
                            SagaEffect.issue(new ShipOrder(e.orderId())),
                            SagaEffect.issue(new CancelOrder(e.orderId()))))
                    .isTerminal(state -> true)
                    .build();
        }

        // Carries the stream metadata a stored event always has, so these stay about what they are named for rather
        // than tripping the redelivery-detection refusal on the way in.
        private CloudEvent orderPlaced(String orderId) {
            CloudEvent event = converter.toCloudEvents(List.of(new OrderPlaced(UUID.randomUUID().toString(), orderId))).getFirst();
            return CloudEventBuilder.v1(event).withExtension(new OccurrentCloudEventExtension(orderId, 1L)).build();
        }

        private SagaExecution<OrderEvent, OrderState, OrderCommand> execution(CommandDispatcher<OrderCommand> dispatcher) {
            return new SagaExecution<>("dispatch-all", issuesTwoCommandsOnStart(), SagaStateStore.inMemory(), dispatcher, converter, SagaRunnerConfig.defaults());
        }

        @Test
        void a_plain_lambda_dispatcher_still_receives_one_call_per_command_through_the_default() {
            String orderId = "order-dispatch-all-1";
            List<OrderCommand> received = new ArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = received::add; // a lambda only implements dispatch, so dispatchAll's default loop applies.

            execution(dispatcher).onCloudEvent(orderPlaced(orderId));

            assertThat(received).containsExactly(new ShipOrder(orderId), new CancelOrder(orderId));
        }

        @Test
        void a_dispatcher_overriding_dispatchAll_receives_the_reactions_whole_command_list_in_a_single_call() {
            String orderId = "order-dispatch-all-2";
            List<List<OrderCommand>> batches = new ArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = new CommandDispatcher<>() {
                @Override
                public void dispatch(OrderCommand command) {
                    throw new AssertionError("dispatch(C) must not be called once dispatchAll is overridden");
                }

                @Override
                public void dispatchAll(List<OrderCommand> commands) {
                    batches.add(commands);
                }
            };

            execution(dispatcher).onCloudEvent(orderPlaced(orderId));

            assertThat(batches).containsExactly(List.of(new ShipOrder(orderId), new CancelOrder(orderId)));
        }
    }

    @Nested
    class TimerLeaseGating {

        private static final Duration FAST_POLL = Duration.ofMillis(30);
        private static final SagaRunnerConfig FAST = new SagaRunnerConfig(FAST_POLL, 100, 50);

        // Records what the runner asked of the strategy and lets a test flip leadership on and off.
        private final class StubStrategy implements CompetingConsumerStrategy {
            private final AtomicBoolean locked;
            private final CopyOnWriteArrayList<String> registered = new CopyOnWriteArrayList<>();
            private final CopyOnWriteArrayList<String> unregistered = new CopyOnWriteArrayList<>();

            StubStrategy(boolean initiallyLocked) {
                this.locked = new AtomicBoolean(initiallyLocked);
            }

            @Override
            public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
                registered.add(subscriptionId + "|" + subscriberId);
                return locked.get();
            }

            @Override
            public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
                unregistered.add(subscriptionId + "|" + subscriberId);
            }

            @Override
            public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            }

            @Override
            public boolean hasLock(String subscriptionId, String subscriberId) {
                return locked.get();
            }

            @Override
            public void addListener(CompetingConsumerListener listenerConsumer) {
            }

            @Override
            public void removeListener(CompetingConsumerListener listenerConsumer) {
            }
        }

        // Wraps an in-memory store and counts the due-timer queries, the DB load this feature is meant to remove.
        private final class CountingStateStore implements SagaStateStore<OrderState>, SagaStateStoreSkippedInputs {
            private final SagaStateStore<OrderState> delegate = SagaStateStore.inMemory();
            private final SagaStateStoreSkippedInputs skippedInputs = (SagaStateStoreSkippedInputs) delegate;
            private final AtomicInteger dueTimerQueries = new AtomicInteger();

            @Override
            public void requireAtomicTransitions() {
                skippedInputs.requireAtomicTransitions();
            }

            @Override
            public boolean holdsEventsBeforeTheStart() {
                return skippedInputs.holdsEventsBeforeTheStart();
            }

            @Override
            public List<String> findReleasingSagaIds(String after, int limit) {
                return skippedInputs.findReleasingSagaIds(after, limit);
            }

            @Override
            public List<SkippedInput> findSkippedInputs(@NonNull String sagaId, @NonNull String quarantineId, int limit) {
                return skippedInputs.findSkippedInputs(sagaId, quarantineId, limit);
            }

            @Override
            public Optional<StoredSagaWithFirstSkippedInput> findWithFirstSkippedInput(@NonNull String sagaId) {
                return skippedInputs.findWithFirstSkippedInput(sagaId);
            }

            @Override
            public Optional<StoredSagaWithFirstSkippedInputKey> findWithFirstSkippedInputKey(@NonNull String sagaId) {
                return skippedInputs.findWithFirstSkippedInputKey(sagaId);
            }

            @Override
            public boolean compareAndSaveSkipped(@NonNull StoredSaga saga, long expectedVersion, @NonNull String quarantineId, @NonNull SkippedInput input) {
                return skippedInputs.compareAndSaveSkipped(saga, expectedVersion, quarantineId, input);
            }

            @Override
            public boolean compareAndSaveReplayed(@NonNull StoredSaga saga, long expectedVersion, @NonNull String quarantineId, StoredSagaWithFirstSkippedInputKey.@NonNull RecordKey replayed) {
                return skippedInputs.compareAndSaveReplayed(saga, expectedVersion, quarantineId, replayed);
            }

            @Override
            public boolean compareAndSaveQuarantineEnded(@NonNull StoredSaga saga, long expectedVersion, @NonNull String quarantineId) {
                return skippedInputs.compareAndSaveQuarantineEnded(saga, expectedVersion, quarantineId);
            }

            @Override
            public boolean fits(@NonNull StoredSaga candidate) {
                return skippedInputs.fits(candidate);
            }

            @Override
            public boolean fitsWithoutState(@NonNull StoredSaga saga, long expectedVersion) {
                return skippedInputs.fitsWithoutState(saga, expectedVersion);
            }

            @Override
            public SagaStateCodec<OrderState> stateCodec() {
                return delegate.stateCodec();
            }

            @Override
            public Optional<StoredSaga> find(@NonNull String sagaId) {
                return delegate.find(sagaId);
            }

            @Override
            public Optional<StoredSaga> findWithoutState(@NonNull String sagaId) {
                return delegate.findWithoutState(sagaId);
            }

            @Override
            public boolean compareAndSave(@NonNull StoredSaga saga, long expectedVersion) {
                return delegate.compareAndSave(saga, expectedVersion);
            }

            @Override
            public boolean compareAndSaveWithoutState(@NonNull StoredSaga saga, long expectedVersion) {
                return delegate.compareAndSaveWithoutState(saga, expectedVersion);
            }

            @Override
            public List<StoredSaga> findWithDueTimers(@NonNull Instant now, int limit) {
                dueTimerQueries.incrementAndGet();
                return delegate.findWithDueTimers(now, limit);
            }


            @Override
            public void delete(@NonNull String sagaId) {
                delegate.delete(sagaId);
            }
        }

        private SagaSubscription run(String subscriptionId, SagaStateStore<OrderState> stateStore,
                                    CommandDispatcher<OrderCommand> dispatcher, CompetingConsumerStrategy strategy) {
            SagaRunner<OrderEvent, OrderCommand> runner = SagaRunner.<OrderEvent, OrderCommand>agnostic(subscriptionModel, converter)
                    .competingConsumerStrategy(strategy);
            SagaSubscription subscription = runner.run(subscriptionId, orderFulfillment(LONG_PAYMENT_TIMEOUT), stateStore, dispatcher, null, FAST);
            subscriptionsToClose.add(subscription);
            return subscription;
        }

        @Test
        void competingConsumerStrategy_returns_a_distinct_runner_without_mutating_the_original() {
            SagaRunner<OrderEvent, OrderCommand> base = SagaRunner.agnostic(subscriptionModel, converter);
            SagaRunner<OrderEvent, OrderCommand> gated = base.competingConsumerStrategy(new StubStrategy(true));
            assertThat(gated).isNotSameAs(base);
        }

        @Test
        void competingConsumerStrategy_rejects_a_null_strategy() {
            SagaRunner<OrderEvent, OrderCommand> runner = SagaRunner.agnostic(subscriptionModel, converter);
            assertThatThrownBy(() -> runner.competingConsumerStrategy(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessageContaining("competingConsumerStrategy");
        }

        @Test
        void a_standby_instance_never_queries_the_store_for_due_timers() {
            CountingStateStore store = new CountingStateStore();
            run("standby", store, cmd -> {
            }, new StubStrategy(false)).waitUntilStarted();

            // The poller ticks several times over this window, and a non-leader must not touch the store on any tick.
            await().during(Duration.ofMillis(250)).atMost(Duration.ofSeconds(1)).until(() -> store.dueTimerQueries.get() == 0);
        }

        @Test
        void the_leader_instance_polls_the_store_for_due_timers() {
            CountingStateStore store = new CountingStateStore();
            run("leader", store, cmd -> {
            }, new StubStrategy(true)).waitUntilStarted();

            await().atMost(Duration.ofSeconds(2)).until(() -> store.dueTimerQueries.get() > 0);
        }

        @Test
        void polling_starts_when_this_instance_wins_the_lease() {
            CountingStateStore store = new CountingStateStore();
            StubStrategy strategy = new StubStrategy(false);
            run("failover", store, cmd -> {
            }, strategy).waitUntilStarted();

            await().during(Duration.ofMillis(200)).atMost(Duration.ofSeconds(1)).until(() -> store.dueTimerQueries.get() == 0);
            strategy.locked.set(true);
            await().atMost(Duration.ofSeconds(2)).until(() -> store.dueTimerQueries.get() > 0);
        }

        @Test
        void the_poller_registers_and_releases_a_lease_keyed_apart_from_the_event_subscription() {
            String subscriptionId = "lease-key-order";
            StubStrategy strategy = new StubStrategy(true);
            SagaSubscription subscription = run(subscriptionId, new CountingStateStore(), cmd -> {
            }, strategy);
            subscription.waitUntilStarted();

            assertThat(strategy.registered).hasSize(1);
            String registration = strategy.registered.getFirst();
            String leaseKey = registration.substring(0, registration.indexOf('|'));
            assertAll(
                    () -> assertThat(leaseKey).isEqualTo(SagaRunner.timerLeaseKey(subscriptionId)),
                    () -> assertThat(leaseKey).isNotEqualTo(subscriptionId)
            );

            subscription.close();
            subscriptionsToClose.remove(subscription);
            assertThat(strategy.unregistered).containsExactly(registration);
        }

        @Test
        void without_a_strategy_the_poller_runs_on_every_instance() {
            CountingStateStore store = new CountingStateStore();
            SagaRunner<OrderEvent, OrderCommand> runner = SagaRunner.agnostic(subscriptionModel, converter);
            SagaSubscription subscription = runner.run("ungated", orderFulfillment(LONG_PAYMENT_TIMEOUT), store, cmd -> {
            }, null, FAST);
            subscriptionsToClose.add(subscription);
            subscription.waitUntilStarted();

            await().atMost(Duration.ofSeconds(2)).until(() -> store.dueTimerQueries.get() > 0);
        }
    }

    @Nested
    class TimersEnabledGating {

        private static final Duration FAST_POLL = Duration.ofMillis(30);
        private static final SagaRunnerConfig FAST = new SagaRunnerConfig(FAST_POLL, 100, 50);

        private SagaSubscription run(String subscriptionId, SagaStateStore<OrderState> stateStore,
                                    CommandDispatcher<OrderCommand> dispatcher, BooleanSupplier timersEnabled) {
            SagaRunner<OrderEvent, OrderCommand> runner = SagaRunner.agnostic(subscriptionModel, converter);
            SagaSubscription subscription = runner.run(subscriptionId, orderFulfillment(SHORT_PAYMENT_TIMEOUT), stateStore, dispatcher, null, FAST, timersEnabled);
            subscriptionsToClose.add(subscription);
            return subscription;
        }

        @Test
        void a_due_timer_is_not_dispatched_while_the_supplier_returns_false_and_fires_once_it_returns_true() {
            String orderId = "order-timers-enabled";
            SagaStateStore<OrderState> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();
            CommandDispatcher<OrderCommand> dispatcher = issued::add;
            AtomicBoolean timersEnabled = new AtomicBoolean(false);
            run("timers-enabled-gating", stateStore, dispatcher, timersEnabled::get).waitUntilStarted();

            write(orderId, new OrderPlaced(UUID.randomUUID().toString(), orderId));

            // The timeout is short and the poller ticks fast, so several polls elapse with the timer due; none of them
            // may dispatch while the supplier stays false.
            await().pollDelay(SHORT_PAYMENT_TIMEOUT.multipliedBy(3)).atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(issued).isEmpty());

            timersEnabled.set(true);

            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(issued).containsExactly(new CancelOrder(orderId)));
        }
    }

    @Nested
    class FlowSagaConditionStep {

        // A single-leaf allOf window condition already gets runner coverage for free through InvocationSagaTest's
        // twoPaymentsFlow. A richer on(StepCondition) tree does not, so this drives one through the real executor,
        // subscription, timer poller and command dispatch together, not the pure evolve/react unit tests FlowSagaTest
        // and SagaFlowExtensionsTest cover.
        sealed interface ReviewEvent permits ReviewRequested, Approved, Escalated {
            String eventId();

            String reviewId();
        }

        record ReviewRequested(String eventId, String reviewId) implements ReviewEvent {
        }

        record Approved(String eventId, String reviewId, int score) implements ReviewEvent {
        }

        record Escalated(String eventId, String reviewId) implements ReviewEvent {
        }

        sealed interface ReviewCommand permits Publish {
        }

        record Publish(String reviewId) implements ReviewCommand {
        }

        private Saga<ReviewEvent, FlowState<ReviewEvent>, ReviewCommand> reviewSaga() {
            return FlowSaga.<ReviewEvent, ReviewCommand>builder()
                    .startsOn(ReviewRequested.class)
                    .correlateAll(ReviewEvent::reviewId)
                    .step("awaiting-approval", step -> step
                            .on(StepCondition.anyOf(
                                            StepCondition.event(Approved.class, (Approved a) -> a.score() >= 80),
                                            StepCondition.event(Escalated.class)),
                                    Continuation.end(),
                                    received -> List.of(new Publish(received.initiating(ReviewRequested.class).reviewId()))))
                    .build();
        }

        @Test
        void an_anyOf_predicate_condition_step_fires_through_the_real_executor() {
            String reviewId = "review-1";
            CloudEventConverter<ReviewEvent> reviewConverter =
                    new JacksonCloudEventConverter.Builder<ReviewEvent>(new ObjectMapper(), URI.create("urn:test"))
                            .idMapper(ReviewEvent::eventId).build();
            SagaStateStore<FlowState<ReviewEvent>> stateStore = SagaStateStore.inMemory();
            CopyOnWriteArrayList<ReviewCommand> issued = new CopyOnWriteArrayList<>();
            SagaRunner<ReviewEvent, ReviewCommand> runner = SagaRunner.agnostic(subscriptionModel, reviewConverter);
            SagaSubscription subscription = runner.run("condition-step", reviewSaga(), stateStore, issued::add, null, FAST_POLL_CONFIG);
            subscriptionsToClose.add(subscription);
            subscription.waitUntilStarted();

            eventStore.write(reviewId, reviewConverter.toCloudEvents(List.of(new ReviewRequested(UUID.randomUUID().toString(), reviewId))));
            // A low-scoring approval satisfies neither alternative in the anyOf, so the saga stays open on it alone.
            eventStore.write(reviewId, reviewConverter.toCloudEvents(List.of(new Approved(UUID.randomUUID().toString(), reviewId, 50))));
            eventStore.write(reviewId, reviewConverter.toCloudEvents(List.of(new Escalated(UUID.randomUUID().toString(), reviewId))));

            await().untilAsserted(() -> assertThat(issued).containsExactly(new Publish(reviewId)));
            await().untilAsserted(() -> assertThat(SagaEnvelopes.of(stateStore, reviewConverter).find(reviewId).orElseThrow().status()).isEqualTo(SagaStatus.COMPLETED));
        }
    }
}
