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

package org.occurrent.springboot.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.SubscriptionMode;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.Subscribable;
import org.occurrent.subscription.push.reactor.PushSubscriptionModel;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.mock;

/**
 * A push feed declared in a parent context and used by a {@code @Projection(source = PUSH)} in a child context of it.
 * Closing the child cancels the child's subscription and leaves the parent's feed running.
 * <p>
 * The child declares a {@code Subscribable} of its own, a mock no projection subscribes to, because the starter only
 * scans for projections in a context that declares one.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ProjectionAnnotationPushFeedInParentContextTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private AnnotationConfigApplicationContext parent;

    @BeforeEach
    void start_a_parent_context_that_holds_the_feed() {
        parent = new AnnotationConfigApplicationContext(ParentFixture.class);
        feed().liveFeedReady();
    }

    @AfterEach
    void close_the_parent_context() {
        parent.close();
    }

    @ParameterizedTest
    @MethodSource("pushRegistrations")
    void closing_a_child_cancels_its_subscription_and_leaves_the_parents_feed_running(Class<?> registration, String id) {
        PushSubscriptionModel feed = feed();
        AtomicReference<RecordingCheckpointStorage> markers = new AtomicReference<>();

        childRunner(registration).run(child -> {
            start(child, id);
            markers.set(child.getBean(RecordingCheckpointStorage.class));
        });

        assertAll(
                () -> assertThat(feed.isRunning()).as("the parent's feed is running after the child closed").isTrue(),
                () -> assertThat(feed.subscriptionIds()).as("subscriptions left on the parent's feed").isEmpty(),
                () -> assertThat(markers.get().deleted).as("deleted catch-up markers").isEmpty());
    }

    @ParameterizedTest
    @MethodSource("pushRegistrations")
    void a_new_child_takes_the_same_id_on_the_parents_feed_and_is_the_only_one_to_receive_events(Class<?> registration, String id) {
        PushSubscriptionModel feed = feed();
        AtomicReference<ViewStateRepository<Integer, String>> closedViews = new AtomicReference<>();
        childRunner(registration).run(first -> {
            start(first, id);
            closedViews.set(viewsOf(first));
        });
        assertAll(
                () -> assertThat(feed.isRunning()).as("the parent's feed is running after the child closed").isTrue(),
                () -> assertThat(feed.subscriptionIds()).as("subscriptions left on the parent's feed").isEmpty());

        childRunner(registration).run(second -> {
            start(second, id);

            feed.accept(cloudEvent("e1")).block(TIMEOUT);

            assertAll(
                    () -> assertThat(viewsOf(second).findById("counter")).as("view of the new child").contains(1),
                    () -> assertThat(closedViews.get().findById("counter")).as("view of the closed child").isEmpty());
        });
    }

    @ParameterizedTest
    @MethodSource("pushRegistrations")
    void a_start_requested_after_the_child_closed_leaves_the_parents_feed_running_and_without_the_subscription(Class<?> registration, String id) {
        PushSubscriptionModel feed = feed();
        AtomicReference<ManualStartPushSources> sources = new AtomicReference<>();
        childRunner(registration).run(child -> sources.set(child.getBean(ManualStartPushSources.class)));

        sources.get().start(id).block(TIMEOUT);

        assertAll(
                () -> assertThat(feed.isRunning()).as("the parent's feed is running after the late start").isTrue(),
                () -> assertThat(feed.subscriptionIds()).as("subscriptions left on the parent's feed").isEmpty());
    }

    private static Stream<Arguments> pushRegistrations() {
        return Stream.of(
                Arguments.of(CatchupProjection.class, "catching-up"),
                Arguments.of(NoCatchupProjection.class, "live-only"));
    }

    private PushSubscriptionModel feed() {
        return parent.getBean(PushSubscriptionModel.class);
    }

    private ApplicationContextRunner childRunner(Class<?> registration) {
        OccurrentProperties properties = new OccurrentProperties();
        properties.getSubscription().setMode(SubscriptionMode.MANUAL);
        return new ApplicationContextRunner()
                .withParent(parent)
                .withBean(OccurrentReactiveAnnotationBeanPostProcessor.class, OccurrentReactiveAnnotationBeanPostProcessor::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withBean(OccurrentProperties.class, () -> properties)
                .withUserConfiguration(RegistrationSupport.class, registration);
    }

    private static void start(AssertableApplicationContext child, String id) {
        child.getBean(ManualStartPushSources.class).start(id).block(TIMEOUT);
        assertThat(child.getBean("pushModel", PushSubscriptionModel.class).isRunning(id)).as("'%s' is running on the parent's feed", id).isTrue();
    }

    @SuppressWarnings("unchecked")
    private static ViewStateRepository<Integer, String> viewsOf(AssertableApplicationContext child) {
        return child.getBean(ViewStateRepository.class);
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String eventId) {
    }

    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> countProjection() {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "counter")
                .on(TestEvent.class, (state, event) -> state + 1)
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
        Subscribable subscribable() {
            return mock(Subscribable.class);
        }

        @Bean
        PositionOrderedReader reader() {
            return new PositionOrderedReader() {
                @Override
                public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Flux.empty();
                }

                @Override
                public Mono<Long> currentPosition() {
                    return Mono.just(0L);
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
        }

        @Bean
        RecordingCheckpointStorage checkpointStorage() {
            return new RecordingCheckpointStorage();
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
        }

        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(TestEvent domainEvent) {
                    return cloudEvent(domainEvent.eventId());
                }

                @Override
                public TestEvent toDomainEvent(CloudEvent cloudEvent) {
                    return new TestEvent(cloudEvent.getId());
                }

                @Override
                public String getCloudEventType(Class<? extends TestEvent> type) {
                    return "TestEvent";
                }
            };
        }
    }

    static final class RecordingCheckpointStorage implements CheckpointStorage {
        final List<String> deleted = new CopyOnWriteArrayList<>();

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return Mono.empty();
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return Mono.just(checkpoint);
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return Mono.empty();
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return Mono.fromRunnable(() -> deleted.add(subscriptionId));
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CatchupProjection {
        @Bean
        CatchupProjectionHolder catchupProjection() {
            return new CatchupProjectionHolder();
        }
    }

    static class CatchupProjectionHolder {
        @Projection(id = "catching-up", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> catchingUp() {
            return countProjection();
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
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> liveOnly() {
            return countProjection();
        }
    }
}
