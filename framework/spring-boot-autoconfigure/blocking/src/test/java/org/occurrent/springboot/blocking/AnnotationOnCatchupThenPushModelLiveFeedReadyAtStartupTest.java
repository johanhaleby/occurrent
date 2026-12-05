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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.Capability;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Snapshot;
import org.occurrent.annotation.StartPosition;
import org.occurrent.annotation.StartupMode;
import org.occurrent.annotation.StreamSubscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.snapshot.SnapshotView;
import org.occurrent.dsl.snapshot.blocking.SnapshotStore;
import org.occurrent.dsl.subscription.blocking.StreamSubscriptions;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.EventStore;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.cloudEvent;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.countingInto;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * One annotation per kind of registration that waits for its start, each on a {@code CatchupThenPushSubscriptionModel}
 * the application declares, over a {@code PushSubscriptionModel} that nothing has called {@code liveFeedReady()} on.
 * The context start must not wait for the catch-up, which replays nothing until that call. It logs one warning that
 * names the registration, and the catch-up reads the store once {@code liveFeedReady()} has been called.
 * <p>
 * Each case drives the {@code BackgroundStartup.waitsForCatchUp} call site its own annotation reaches, which the
 * constant names. Container-free, because a counting reader and the real models are all this needs. The history is
 * not checked from what each handler did with it, since a read of the store is what tells a replay that has started
 * from one that has not.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class AnnotationOnCatchupThenPushModelLiveFeedReadyAtStartupTest {

    @ParameterizedTest
    @EnumSource(Kind.class)
    void a_waiting_registration_whose_push_model_has_not_got_liveFeedReady_lets_the_context_start_with_one_warning_and_catches_up_once_liveFeedReady_is_called(Kind kind) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, CommonConfiguration.class, kind.configuration)) {
            assertThat(warnings.messages()).singleElement().asString().contains("'" + kind.id + "'", "liveFeedReady()");
            CountingReader reader = context.getBean(CountingReader.class);
            assertThat(reader.reads()).as("reads of the event store before liveFeedReady()").isZero();

            // When
            context.getBean(PushSubscriptionModel.class).liveFeedReady();

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(reader.reads()).as("reads of the event store once liveFeedReady() was called").isPositive());
        }
    }

    enum Kind {
        // ProjectionAnnotationRegistrar.processProjectionAnnotation, the call on the StreamSubscriptions bean's model
        PROJECTION_ON_THE_EVENT_STORE_WITH_STREAM_CAPABILITY("projection-stream", StreamProjectionConfiguration.class),
        // ProjectionAnnotationRegistrar.processProjectionAnnotation, the call on the Subscriptions bean's model
        PROJECTION_ON_THE_EVENT_STORE("projection-agnostic", AgnosticProjectionConfiguration.class),
        // SnapshotAnnotationRegistrar, the call on the Subscriptions bean's model
        SNAPSHOT("snapshot-agnostic", AgnosticSnapshotConfiguration.class),
        // SnapshotAnnotationRegistrar, the call on the StreamSubscriptions bean's model
        SNAPSHOT_WITH_STREAM_CAPABILITY("snapshot-stream", StreamSnapshotConfiguration.class),
        // SubscriptionAnnotationRegistrar.resolveSubscribeAnnotation, the call on the StreamSubscriptions bean's model
        STREAM_SUBSCRIPTION("stream-subscription", StreamSubscriptionConfiguration.class);

        final String id;
        final Class<?> configuration;

        Kind(String id, Class<?> configuration) {
            this.id = id;
            this.configuration = configuration;
        }
    }

    static final class CountingReader implements PositionOrderedReader {
        private final AtomicInteger reads = new AtomicInteger();

        int reads() {
            return reads.get();
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return Stream.of(cloudEvent("history"));
        }

        @Override
        public long currentPosition() {
            reads.incrementAndGet();
            return 1;
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CommonConfiguration {

        @Bean
        CountingReader countingReader() {
            return new CountingReader();
        }

        // Stands for a source built after the refresh, so nothing calls liveFeedReady() while the context refreshes
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }

        // No marker, so it replays the history on every subscribe
        @Bean
        CatchupThenPushSubscriptionModel catchupModel(CountingReader reader, PushSubscriptionModel pushModel) {
            return new CatchupThenPushSubscriptionModel(reader, pushModel, null);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class StreamProjectionConfiguration {
        @Bean
        StreamSubscriptions<TestEvent> streamSubscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new StreamSubscriptions<>(catchupModel, converter);
        }

        @Bean
        StreamProjectionHolder streamProjectionHolder() {
            return new StreamProjectionHolder();
        }
    }

    static class StreamProjectionHolder {
        @Projection(id = "projection-stream", capability = Capability.STREAM, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class AgnosticProjectionConfiguration {
        @Bean
        Subscriptions<TestEvent> subscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new Subscriptions<>(catchupModel, converter);
        }

        @Bean
        AgnosticProjectionHolder agnosticProjectionHolder() {
            return new AgnosticProjectionHolder();
        }
    }

    static class AgnosticProjectionHolder {
        @Projection(id = "projection-agnostic", startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SnapshotSupportConfiguration {
        @SuppressWarnings("unchecked")
        @Bean
        SnapshotStore<TestState> snapshotStore() {
            return mock(SnapshotStore.class);
        }

        @Bean
        EventStore eventStore() {
            return mock(EventStore.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Import(SnapshotSupportConfiguration.class)
    static class AgnosticSnapshotConfiguration {
        @Bean
        Subscriptions<TestEvent> subscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new Subscriptions<>(catchupModel, converter);
        }

        @Bean
        AgnosticSnapshotHolder agnosticSnapshotHolder() {
            return new AgnosticSnapshotHolder();
        }

    }

    static class AgnosticSnapshotHolder {
        @Snapshot(id = "snapshot-agnostic", startAt = StartPosition.DEFAULT, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<TestState, TestEvent> snapshot() {
            return SnapshotView.<TestState, TestEvent>builder(new TestState()).on(TestEvent.class, (state, event) -> state).build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Import(SnapshotSupportConfiguration.class)
    static class StreamSnapshotConfiguration {
        @Bean
        StreamSubscriptions<TestEvent> streamSubscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new StreamSubscriptions<>(catchupModel, converter);
        }

        @Bean
        StreamSnapshotHolder streamSnapshotHolder() {
            return new StreamSnapshotHolder();
        }

    }

    static class StreamSnapshotHolder {
        @Snapshot(id = "snapshot-stream", capability = Capability.STREAM, startAt = StartPosition.DEFAULT, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<TestState, TestEvent> snapshot() {
            return SnapshotView.<TestState, TestEvent>builder(new TestState()).on(TestEvent.class, (state, event) -> state).build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class StreamSubscriptionConfiguration {
        @Bean
        StreamSubscriptions<TestEvent> streamSubscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new StreamSubscriptions<>(catchupModel, converter);
        }

        @Bean
        StreamSubscriber streamSubscriber() {
            return new StreamSubscriber();
        }
    }

    static class StreamSubscriber {
        @StreamSubscription(id = "stream-subscription", startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
        }
    }

    record TestState() {
    }
}
