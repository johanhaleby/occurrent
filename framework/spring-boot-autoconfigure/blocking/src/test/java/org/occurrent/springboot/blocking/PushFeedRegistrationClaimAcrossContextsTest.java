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

package org.occurrent.springboot.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Saga;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.command.CommandDispatcher;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.internal.SagaInstancesRegistryImpl;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.SubscriptionMode;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;

/**
 * A {@code PushSubscriptionModel} delivers to one subscription only, also when the feed bean lives in a parent
 * application context and the registrations are made in child contexts of it. These tests declare the feed in the
 * parent only and check that the child registering a second {@code @Projection} or {@code @Saga} on it fails its own
 * refresh, that a child giving its registration back by closing frees the feed again, and that the parent is
 * unaffected. They also check that closing a child cancels its own subscription and leaves the parent's feed running.
 * <p>
 * They start no containers. They use an empty in-memory reader, a mocked checkpoint storage and the real
 * {@code PushSubscriptionModel}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class PushFeedRegistrationClaimAcrossContextsTest {

    private AnnotationConfigApplicationContext parent;

    @BeforeEach
    void start_a_parent_context_that_holds_the_feed() {
        parent = parentWith(ParentFixture.class);
    }

    @AfterEach
    void close_the_parent_context() {
        parent.close();
    }

    @Test
    void a_push_projection_in_a_child_fails_that_childs_refresh_when_the_parent_registered_another_on_the_feed() {
        parent.close();
        parent = parentWith(ParentFixture.class, RegistrationSupport.class, FirstProjection.class);

        childRunner(SecondProjection.class).run(child -> assertRefusedOnParentFeed(child, "@Projection 'second'", "@Projection 'first'"));
    }

    @Test
    void the_second_of_two_sibling_children_registering_on_the_parents_feed_fails_its_own_refresh() {
        childRunner(FirstProjection.class).run(first ->
                childRunner(SecondProjection.class).run(second -> assertRefusedOnParentFeed(second, "@Projection 'second'", "@Projection 'first'")));
    }

    @Test
    void the_first_of_two_sibling_children_registering_on_the_parents_feed_stays_running() {
        childRunner(FirstProjection.class).run(first ->
                childRunner(SecondProjection.class).run(second ->
                        assertThat(first).hasNotFailed()));
    }

    @Test
    void a_saga_in_a_second_sibling_child_is_refused_on_a_feed_a_projection_in_the_first_registered_on() {
        childRunner(FirstProjection.class).run(first ->
                childRunner(NoCatchupSaga.class).run(second -> assertRefusedOnParentFeed(second, "@Saga 'the-saga'", "@Projection 'first'")));
    }

    @Test
    void a_child_that_registered_on_the_parents_feed_and_was_closed_lets_a_new_child_register_another_registration_there() {
        childRunner(FirstProjection.class).run(first -> assertThat(first).hasNotFailed());

        childRunner(SecondProjection.class).run(second -> assertThat(second).hasNotFailed());
    }

    @Test
    void the_same_saga_id_registered_by_a_second_sibling_child_on_the_parents_feed_fails_that_childs_refresh() {
        childRunner(NoCatchupSaga.class).run(first ->
                childRunner(NoCatchupSaga.class).run(second -> assertRefusedOnParentFeed(second, "@Saga 'the-saga'", "@Saga 'the-saga'")));
    }

    @Test
    void a_catch_up_push_projection_keeps_receiving_events_from_the_parents_feed_after_a_second_child_is_refused_on_it() {
        childRunner(FirstProjection.class).run(first -> {
            PushSubscriptionModel feed = parent.getBean(PushSubscriptionModel.class);
            // A catch-up registration started before liveFeedReady() replays nothing, and every source calls it when built
            feed.liveFeedReady();
            first.getBean(ManualStartPushSources.class).start("first");
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(feed.isRunning("first")).as("the first child's projection is running on the parent's feed before the second child registers").isTrue());

            childRunner(SecondProjection.class).run(second -> assertRefusedOnParentFeed(second, "@Projection 'second'", "@Projection 'first'"));

            feed.accept(orderPlaced("e1", "order-1", 1L));
            @SuppressWarnings("unchecked")
            ViewStateRepository<Integer, String> views = first.getBean(ViewStateRepository.class);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(views.findById("order-1"))
                            .as("the first child's projection applies an event pushed to the parent's feed after the second child was refused and closed")
                            .contains(1));
        });
    }

    @Test
    void a_catch_up_push_saga_keeps_receiving_events_from_the_parents_feed_after_a_second_child_is_refused_on_it() {
        childRunner(CatchupSaga.class).run(first -> {
            PushSubscriptionModel feed = parent.getBean(PushSubscriptionModel.class);
            // A catch-up registration started before liveFeedReady() replays nothing, and every source calls it when built
            feed.liveFeedReady();
            first.getBean(ManualStartPushSources.class).start("catchup-saga");
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(feed.isRunning("catchup-saga")).as("the first child's saga is running on the parent's feed before the second child registers").isTrue());

            childRunner(SecondCatchupSaga.class).run(second -> assertRefusedOnParentFeed(second, "@Saga 'second-saga'", "@Saga 'catchup-saga'"));

            feed.accept(orderPlaced("e1", "order-1", 1L));
            RecordingDispatcher dispatcher = first.getBean(RecordingDispatcher.class);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(dispatcher.issued)
                            .as("the first child's saga issues the command for an event pushed to the parent's feed after the second child was refused and closed")
                            .containsExactly(new ShipOrder("order-1")));
        });
    }

    @ParameterizedTest
    @MethodSource("pushRegistrations")
    void closing_a_child_cancels_its_subscription_and_leaves_the_parents_feed_running(Class<?> registration, String id) {
        PushSubscriptionModel feed = parent.getBean(PushSubscriptionModel.class);
        feed.liveFeedReady();
        AtomicReference<CheckpointStorage> markers = new AtomicReference<>();

        childRunner(registration).run(child -> {
            startAndAwaitRunning(child, feed, id);
            markers.set(child.getBean(CheckpointStorage.class));
        });

        assertAll(
                () -> assertThat(feed.isRunning()).as("the parent's feed is running after the child closed").isTrue(),
                () -> assertThat(feed.subscriptionIds()).as("subscriptions left on the parent's feed").isEmpty(),
                () -> then(markers.get()).should(never()).delete(anyString()));
    }

    @ParameterizedTest
    @MethodSource("pushRegistrations")
    void a_new_child_takes_the_same_id_on_the_parents_feed_and_is_the_only_one_to_receive_events(Class<?> registration, String id) {
        PushSubscriptionModel feed = parent.getBean(PushSubscriptionModel.class);
        feed.liveFeedReady();
        AtomicReference<ViewStateRepository<Integer, String>> closedViews = new AtomicReference<>();
        AtomicReference<RecordingDispatcher> closedDispatcher = new AtomicReference<>();
        childRunner(registration).run(first -> {
            startAndAwaitRunning(first, feed, id);
            closedViews.set(viewsOf(first));
            closedDispatcher.set(first.getBean(RecordingDispatcher.class));
        });
        assertAll(
                () -> assertThat(feed.isRunning()).as("the parent's feed is running after the child closed").isTrue(),
                () -> assertThat(feed.subscriptionIds()).as("subscriptions left on the parent's feed").isEmpty());

        childRunner(registration).run(second -> {
            startAndAwaitRunning(second, feed, id);

            feed.accept(orderPlaced("e1", "order-1", 1L));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(effectsOf(viewsOf(second), second.getBean(RecordingDispatcher.class))).as("effects in the new child").hasSize(1));
            assertThat(effectsOf(closedViews.get(), closedDispatcher.get())).as("effects in the closed child").isEmpty();
        });
    }

    @ParameterizedTest
    @MethodSource("pushRegistrations")
    void a_start_requested_after_the_child_closed_leaves_the_parents_feed_running_and_without_the_subscription(Class<?> registration, String id) {
        PushSubscriptionModel feed = parent.getBean(PushSubscriptionModel.class);
        feed.liveFeedReady();
        AtomicReference<ManualStartPushSources> sources = new AtomicReference<>();
        childRunner(registration).run(child -> sources.set(child.getBean(ManualStartPushSources.class)));

        sources.get().start(id);

        assertAll(
                () -> assertThat(feed.isRunning()).as("the parent's feed is running after the late start").isTrue(),
                () -> assertThat(feed.subscriptionIds()).as("subscriptions left on the parent's feed").isEmpty());
    }

    private static Stream<Arguments> pushRegistrations() {
        return Stream.of(
                Arguments.of(FirstProjection.class, "first"),
                Arguments.of(NoCatchupProjection.class, "live-only"),
                Arguments.of(CatchupSaga.class, "catchup-saga"),
                Arguments.of(NoCatchupSaga.class, "the-saga"));
    }

    private static void startAndAwaitRunning(AssertableApplicationContext child, PushSubscriptionModel feed, String id) {
        child.getBean(ManualStartPushSources.class).start(id);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(feed.isRunning(id)).as("'%s' is running on the parent's feed", id).isTrue());
    }

    @SuppressWarnings("unchecked")
    private static ViewStateRepository<Integer, String> viewsOf(AssertableApplicationContext child) {
        return child.getBean(ViewStateRepository.class);
    }

    // A projection leaves a view and a saga a command, so one of them is empty for every registration
    private static List<Object> effectsOf(ViewStateRepository<Integer, String> views, RecordingDispatcher dispatcher) {
        return Stream.concat(views.findById("order-1").stream(), dispatcher.issued.stream()).map(Object.class::cast).toList();
    }

    private ApplicationContextRunner childRunner(Class<?>... configurations) {
        OccurrentProperties properties = manualStartProperties();
        return new ApplicationContextRunner()
                .withParent(parent)
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withBean(OccurrentProperties.class, () -> properties)
                .withUserConfiguration(RegistrationSupport.class)
                .withUserConfiguration(configurations);
    }

    private static AnnotationConfigApplicationContext parentWith(Class<?>... configurations) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.register(configurations);
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(ManualStartPushSources.class, ManualStartPushSources::new);
        context.registerBean(OccurrentProperties.class, () -> manualStartProperties());
        context.refresh();
        return context;
    }

    private static OccurrentProperties manualStartProperties() {
        OccurrentProperties properties = new OccurrentProperties();
        properties.getSubscription().setMode(SubscriptionMode.MANUAL);
        return properties;
    }

    // Asserts on the child's own failure, never on the parent, whose own registrations the child's refresh must not break.
    private void assertRefusedOnParentFeed(AssertableApplicationContext child, String refusedRegistration, String existingRegistration) {
        assertThat(child).hasFailed();
        assertThat(NestedExceptionUtils.getMostSpecificCause(child.getStartupFailure()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot register " + refusedRegistration + " on push feed bean 'pushModel'")
                .hasMessageContainingAll(refusedRegistration, existingRegistration);
    }

    // --- Fixtures ---

    sealed interface OrderEvent {
        String eventId();

        String orderId();
    }

    record OrderPlaced(String eventId, String orderId) implements OrderEvent {
    }

    sealed interface OrderCommand {
    }

    record ShipOrder(String orderId) implements OrderCommand {
    }

    record OrderState(String orderId) {
    }

    private static CloudEvent orderPlaced(String eventId, String orderId, long streamVersion) {
        return CloudEventBuilder.v1()
                .withId(eventId)
                .withSource(URI.create("urn:test"))
                .withType(OrderPlaced.class.getSimpleName())
                .withSubject(orderId)
                .withExtension(new OccurrentCloudEventExtension(orderId, streamVersion))
                .build();
    }

    static final class RecordingDispatcher implements CommandDispatcher<OrderCommand> {
        final CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();

        @Override
        public void dispatch(OrderCommand command) {
            issued.add(command);
        }
    }

    private static org.occurrent.dsl.projection.Projection<Integer, OrderEvent, String> countingProjection() {
        return org.occurrent.dsl.projection.Projection.<Integer, OrderEvent, String>builder(0)
                .id(OrderEvent::orderId)
                .on(OrderPlaced.class, (state, event) -> state + 1)
                .build();
    }

    private static org.occurrent.dsl.saga.Saga<OrderEvent, OrderState, OrderCommand> shipsOnEveryPlaced() {
        return org.occurrent.dsl.saga.Saga.<OrderEvent, OrderState, OrderCommand>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, event) -> new OrderState(event.orderId()))
                .react(OrderPlaced.class, (state, event) -> List.of(SagaEffect.issue(new ShipOrder(event.orderId()))))
                .build();
    }

    // The feed, held by the parent only.
    @Configuration(proxyBeanMethods = false)
    static class ParentFixture {
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }
    }

    // What a registration looks up in its own context, so every context registering has it.
    @Configuration(proxyBeanMethods = false)
    static class RegistrationSupport {
        @Bean
        PositionOrderedReader reader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.empty();
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
        }

        @Bean
        CheckpointStorage checkpointStorage() {
            return mock(CheckpointStorage.class);
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
        }

        @Bean
        CloudEventConverter<OrderEvent> cloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(OrderEvent domainEvent) {
                    return CloudEventBuilder.v1()
                            .withId(domainEvent.eventId())
                            .withSource(URI.create("urn:test"))
                            .withType(domainEvent.getClass().getSimpleName())
                            .withSubject(domainEvent.orderId())
                            .build();
                }

                @Override
                public OrderEvent toDomainEvent(CloudEvent cloudEvent) {
                    return new OrderPlaced(cloudEvent.getId(), Objects.requireNonNull(cloudEvent.getSubject()));
                }

                @Override
                public String getCloudEventType(Class<? extends OrderEvent> type) {
                    return type.getSimpleName();
                }
            };
        }

        @Bean
        SagaInstancesRegistryImpl sagaInstancesRegistry() {
            return new SagaInstancesRegistryImpl();
        }

        @Bean
        SagaStateStore<OrderState> sagaStateStore() {
            return SagaStateStore.inMemory();
        }

        @Bean
        RecordingDispatcher commandDispatcher() {
            return new RecordingDispatcher();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class FirstProjection {
        @Bean
        FirstProjectionHolder firstProjection() {
            return new FirstProjectionHolder();
        }
    }

    static class FirstProjectionHolder {
        @Projection(id = "first", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, OrderEvent, String> first() {
            return countingProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class NoCatchupProjection {
        @Bean
        NoCatchupProjectionHolder noCatchupProjection() {
            return new NoCatchupProjectionHolder();
        }
    }

    static class NoCatchupProjectionHolder {
        @Projection(id = "live-only", source = Source.PUSH, subscriptionModelName = "pushModel", catchup = Catchup.NONE)
        org.occurrent.dsl.projection.Projection<Integer, OrderEvent, String> liveOnly() {
            return countingProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SecondProjection {
        @Bean
        SecondProjectionHolder secondProjection() {
            return new SecondProjectionHolder();
        }
    }

    static class SecondProjectionHolder {
        @Projection(id = "second", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, OrderEvent, String> second() {
            return countingProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class NoCatchupSaga {
        @Bean
        NoCatchupSagaHolder noCatchupSaga() {
            return new NoCatchupSagaHolder();
        }
    }

    static class NoCatchupSagaHolder {
        @Saga(id = "the-saga", source = Source.PUSH, subscriptionModelName = "pushModel", catchup = Catchup.NONE)
        org.occurrent.dsl.saga.Saga<OrderEvent, OrderState, OrderCommand> saga() {
            return shipsOnEveryPlaced();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CatchupSaga {
        @Bean
        CatchupSagaHolder catchupSaga() {
            return new CatchupSagaHolder();
        }
    }

    static class CatchupSagaHolder {
        @Saga(id = "catchup-saga", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.saga.Saga<OrderEvent, OrderState, OrderCommand> saga() {
            return shipsOnEveryPlaced();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SecondCatchupSaga {
        @Bean
        SecondCatchupSagaHolder secondCatchupSaga() {
            return new SecondCatchupSagaHolder();
        }
    }

    static class SecondCatchupSagaHolder {
        @Saga(id = "second-saga", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.saga.Saga<OrderEvent, OrderState, OrderCommand> saga() {
            return shipsOnEveryPlaced();
        }
    }
}
