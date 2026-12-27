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

package org.occurrent.springboot.mongo.reactor;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOptions;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.core.ConditionTimeoutException;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.Capability;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Snapshot;
import org.occurrent.annotation.StartPosition;
import org.occurrent.annotation.StartupMode;
import org.occurrent.annotation.StreamSubscription;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.application.service.reactor.ApplicationService;
import org.occurrent.dsl.snapshot.SnapshotView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.api.reactor.HistoryLostException;
import org.occurrent.subscription.reactor.durable.ReactorDurableSubscriptionModel;
import org.occurrent.testsupport.mongodb.ChangeStreamHistory;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.support.GenericApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A lost stored position on the reactive starter's wiring without a catch-up, which it uses for a {@code STREAM} store
 * that writes no position. Each kind gets a live checkpoint stored for its id, MongoDB loses the history that checkpoint
 * resumes from, and the annotation is then started on it.
 * <p>
 * DCB annotations are left out since they need a DCB store, which brings the catch-up back. Every
 * {@code @Snapshot} sets {@code startAt = DEFAULT}, since its own default, the beginning, is refused on a store without
 * a position.
 */
@DisplayName("A lost stored position in a reactor subscription model without a catch-up")
@DisplayNameGeneration(ReplaceUnderscores.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Testcontainers
@Timeout(900)
class ReactorStartupLostPositionWithoutCatchupMongoTest {

    @Container
    static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ChangeStreamHistory.container();

    private static final String BROKEN = "broken";
    private static final String HEALTHY = "healthy";
    private static final String CHECKPOINTS = "checkpoints";
    private static final Map<Kind, Document> STORED = new EnumMap<>(Kind.class);

    enum Kind {
        SUBSCRIPTION(SubscriptionUnset.class, SubscriptionWaiting.class, SubscriptionInBackground.class),
        STREAM_SUBSCRIPTION(StreamSubscriptionUnset.class, StreamSubscriptionWaiting.class, StreamSubscriptionInBackground.class),
        AGNOSTIC_PROJECTION(AgnosticProjectionUnset.class, AgnosticProjectionWaiting.class, AgnosticProjectionInBackground.class),
        STREAM_PROJECTION(StreamProjectionUnset.class, StreamProjectionWaiting.class, StreamProjectionInBackground.class),
        AGNOSTIC_SNAPSHOT(AgnosticSnapshotUnset.class, AgnosticSnapshotWaiting.class, AgnosticSnapshotInBackground.class),
        STREAM_SNAPSHOT(StreamSnapshotUnset.class, StreamSnapshotWaiting.class, StreamSnapshotInBackground.class);

        private final Class<? extends Broken> unset;
        private final Class<? extends Broken> waitUntilStarted;
        private final Class<? extends Broken> inBackground;

        Kind(Class<? extends Broken> unset, Class<? extends Broken> waitUntilStarted, Class<? extends Broken> inBackground) {
            this.unset = unset;
            this.waitUntilStarted = waitUntilStarted;
            this.inBackground = inBackground;
        }

        String database() {
            return "lost-reactive-" + name().toLowerCase().replace('_', '-');
        }
    }

    // Every checkpoint is stored by a plain @Subscription with the same id
    @BeforeAll
    static void store_a_live_checkpoint_for_every_kind_and_make_mongodb_lose_the_history_it_resumes_from() {
        for (Kind kind : Kind.values()) {
            try (ConfigurableApplicationContext firstBoot = boot(kind.database(), SubscriptionUnset.class, false)) {
                assertThatThereIsNoCatchup(firstBoot);
                Broken broken = firstBoot.getBean(Broken.class);
                write(firstBoot, "live-1");
                await().atMost(ofSeconds(30)).pollInterval(ofMillis(100)).untilAsserted(() -> {
                    assertThat(broken.received()).as("first boot of " + kind).contains("live-1");
                    assertThat(storedCheckpoint(kind, BROKEN)).as("the checkpoint stored for " + kind).isNotNull();
                });
            }
            STORED.put(kind, requireNonNull(storedCheckpoint(kind, BROKEN)));
        }
        String database = Kind.SUBSCRIPTION.database();
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(database));
        BsonTimestamp now;
        try (MongoClient client = MongoClients.create(connectionString)) {
            now = client.getDatabase(requireNonNull(connectionString.getDatabase())).runCommand(new Document("ping", 1)).get("operationTime", BsonTimestamp.class);
        }
        ChangeStreamHistory.dropHistoryFrom(mongoDBContainer, database, now);
    }

    @Order(1)
    @ParameterizedTest(name = "{0}")
    @EnumSource(Kind.class)
    void a_lost_position_fails_the_start_when_the_startup_mode_is_unset(Kind kind) {
        assertThatTheStartIsRefused(kind, kind.unset);
    }

    @Order(2)
    @ParameterizedTest(name = "{0}")
    @EnumSource(Kind.class)
    void a_lost_position_fails_the_start_when_the_startup_mode_is_wait_until_started(Kind kind) {
        assertThatTheStartIsRefused(kind, kind.waitUntilStarted);
    }

    @Order(3)
    @ParameterizedTest(name = "{0}")
    @EnumSource(Kind.class)
    void a_lost_position_leaves_only_that_subscription_out_and_shows_it_down_when_the_startup_mode_is_background(Kind kind) {
        restoreTheLostCheckpoint(kind);
        AtomicReference<ConfigurableApplicationContext> started = new AtomicReference<>();
        assertThat(catchThrowable(() -> started.set(boot(kind.database(), kind.inBackground, true))))
                .as("the start with startupMode BACKGROUND").isNull();
        try (ConfigurableApplicationContext context = started.get()) {
            Broken broken = context.getBean(Broken.class);
            LiveHealthy healthy = context.getBean(LiveHealthy.class);
            Logs logs = context.getBean(Logs.class);
            write(context, "background");

            await().atMost(ofSeconds(30)).pollInterval(ofMillis(100))
                    .untilAsserted(() -> assertThat(healthy.received()).as("the healthy subscription").contains("background"));
            // The refusal of a background start can arrive after the application has started. A timeout is left to the
            // assertions below, so that each of them is reported
            try {
                await().atMost(ofSeconds(15)).pollInterval(ofMillis(100))
                        .until(() -> !logs.errorsFor(BROKEN).isEmpty());
            } catch (ConditionTimeoutException ignored) {
            }

            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(logs.errorsFor(BROKEN)).as("errors logged for the broken subscription").isNotEmpty();
            softly.assertThat(logs.errorsFor(HEALTHY)).as("errors logged for the healthy subscription").isEmpty();
            softly.assertThat(broken.received()).as("what the broken subscription received").isEmpty();
            softly.assertThat(storedCheckpoint(kind, BROKEN)).as("the checkpoint stored for the broken subscription").isEqualTo(STORED.get(kind));
            softly.assertAll();
        }
    }

    @Order(4)
    @ParameterizedTest(name = "{0}")
    @EnumSource(Kind.class)
    void deleting_the_lost_checkpoint_and_booting_again_lets_the_subscription_deliver(Kind kind) {
        onCheckpoints(kind, checkpoints -> checkpoints.deleteOne(Filters.eq("_id", BROKEN)));
        try (ConfigurableApplicationContext repairedBoot = boot(kind.database(), kind.inBackground, true)) {
            Broken broken = repairedBoot.getBean(Broken.class);
            // A background start may not have subscribed yet, so write until the subscription receives one
            await().atMost(ofSeconds(30)).pollInterval(ofMillis(500)).untilAsserted(() -> {
                write(repairedBoot, "repaired");
                assertThat(broken.received()).as("the repaired subscription").contains("repaired");
            });
        }
    }

    private static void assertThatTheStartIsRefused(Kind kind, Class<? extends Broken> broken) {
        restoreTheLostCheckpoint(kind);
        Throwable failure = catchThrowable(() -> boot(kind.database(), broken, false).close());
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(failure).as("the refused start").isNotNull();
        softly.assertThat(Stream.iterate(failure, Objects::nonNull, Throwable::getCause).toList()).as("the causes of the refused start")
                .anySatisfy(cause -> assertThat(cause).isInstanceOf(HistoryLostException.class));
        softly.assertThat(storedCheckpoint(kind, BROKEN)).as("the checkpoint after the refused start").isEqualTo(STORED.get(kind));
        softly.assertAll();
    }

    private static ConfigurableApplicationContext boot(String database, Class<? extends Broken> broken, boolean healthy) {
        SpringApplication application = new SpringApplication(WithoutCatchupApplication.class);
        application.addInitializers(context -> {
            ((GenericApplicationContext) context).registerBean(broken);
            if (healthy) {
                ((GenericApplicationContext) context).registerBean(LiveHealthy.class);
            }
        });
        return application.run(
                "--spring.application.name=lost-position-without-catchup",
                "--spring.mongodb.uri=" + mongoDBContainer.getReplicaSetUrl(database),
                "--spring.main.web-application-type=none",
                "--occurrent.event-store.capabilities=stream",
                "--occurrent.event-store.stream.position=false",
                "--occurrent.subscription.mongodb.collection=" + CHECKPOINTS,
                "--occurrent.subscription.mongodb.restart-on-change-stream-history-lost=false",
                "--occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:" + database);
    }

    private static void assertThatThereIsNoCatchup(ApplicationContext context) {
        ReactorDurableSubscriptionModel model = context.getBean(ReactorDurableSubscriptionModel.class);
        assertThat(OccurrentReactiveMongoAutoConfiguration.composeCatchupLayer(model, context.getBean(OccurrentProperties.class).getEventStore(),
                context.getBeanProvider(DcbEventStore.class), context)).as("the composed catch-up layer").isSameAs(model);
    }

    @SuppressWarnings("unchecked")
    private static void write(ApplicationContext context, String name) {
        ApplicationService<TestEvent> applicationService = context.getBean(ApplicationService.class);
        applicationService.execute(java.util.UUID.randomUUID().toString(), __ -> List.of(new TestEvent(java.util.UUID.randomUUID().toString(), new Date(), name))).block();
    }

    private static <T> T onCheckpoints(Kind kind, java.util.function.Function<MongoCollection<Document>, T> action) {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(kind.database()));
        try (MongoClient client = MongoClients.create(connectionString)) {
            return action.apply(client.getDatabase(requireNonNull(connectionString.getDatabase())).getCollection(CHECKPOINTS));
        }
    }

    private static @Nullable Document storedCheckpoint(Kind kind, String subscriptionId) {
        return onCheckpoints(kind, checkpoints -> checkpoints.find(Filters.eq("_id", subscriptionId)).first());
    }

    // A case that started when it should not have can overwrite the checkpoint, which the next case must not see
    private static void restoreTheLostCheckpoint(Kind kind) {
        onCheckpoints(kind, checkpoints -> {
            checkpoints.deleteOne(Filters.eq("_id", HEALTHY));
            return checkpoints.replaceOne(Filters.eq("_id", BROKEN), STORED.get(kind), new ReplaceOptions().upsert(true));
        });
    }

    @SpringBootConfiguration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EnableOccurrentReactive
    static class WithoutCatchupApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return new JacksonCloudEventConverter.Builder<TestEvent>(new ObjectMapper(), URI.create("urn:occurrent:lost-position"))
                    .typeMapper(typeMapper)
                    .idMapper(TestEvent::eventId)
                    .timeMapper(event -> event.timestamp().toInstant().atOffset(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS))
                    .build();
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            ConcurrentHashMap<String, Integer> map = new ConcurrentHashMap<>();
            return ViewStateRepository.create(map::get, map::put);
        }

        @Bean
        Logs logs() {
            return new Logs();
        }
    }

    record TestEvent(String eventId, Date timestamp, String name) {
    }

    record Counter(int total) {
    }

    static class Logs extends AppenderBase<ILoggingEvent> implements DisposableBean {
        private final CopyOnWriteArrayList<ILoggingEvent> events = new CopyOnWriteArrayList<>();
        private final Logger root = ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);

        Logs() {
            setContext(root.getLoggerContext());
            start();
            root.addAppender(this);
        }

        @Override
        protected void append(ILoggingEvent event) {
            events.add(event);
        }

        List<String> errorsFor(String subscriptionId) {
            return events.stream()
                    .filter(event -> event.getLevel() == Level.ERROR)
                    .map(ILoggingEvent::getFormattedMessage)
                    .filter(message -> message.contains(subscriptionId))
                    .toList();
        }

        @Override
        public void destroy() {
            root.detachAppender(this);
            stop();
        }
    }

    abstract static class Broken {
        private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        void record(TestEvent event) {
            received.add(event.name());
        }

        List<String> received() {
            return List.copyOf(received);
        }

        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "all")
                    .on(TestEvent.class, (count, event) -> {
                        record(event);
                        return count + 1;
                    })
                    .build();
        }

        SnapshotView<Counter, TestEvent> snapshotView() {
            return SnapshotView.<Counter, TestEvent>builder(new Counter(0))
                    .on(TestEvent.class, (counter, event) -> {
                        record(event);
                        return new Counter(counter.total() + 1);
                    })
                    .build();
        }
    }

    static class LiveHealthy {
        private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        @Subscription(id = HEALTHY)
        Mono<Void> on(TestEvent event) {
            received.add(event.name());
            return Mono.empty();
        }

        List<String> received() {
            return List.copyOf(received);
        }
    }

    static class SubscriptionUnset extends Broken {
        @Subscription(id = BROKEN)
        Mono<Void> on(TestEvent event) {
            record(event);
            return Mono.empty();
        }
    }

    static class SubscriptionWaiting extends Broken {
        @Subscription(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        Mono<Void> on(TestEvent event) {
            record(event);
            return Mono.empty();
        }
    }

    static class SubscriptionInBackground extends Broken {
        @Subscription(id = BROKEN, startupMode = StartupMode.BACKGROUND)
        Mono<Void> on(TestEvent event) {
            record(event);
            return Mono.empty();
        }
    }

    static class StreamSubscriptionUnset extends Broken {
        @StreamSubscription(id = BROKEN)
        Mono<Void> on(TestEvent event) {
            record(event);
            return Mono.empty();
        }
    }

    static class StreamSubscriptionWaiting extends Broken {
        @StreamSubscription(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        Mono<Void> on(TestEvent event) {
            record(event);
            return Mono.empty();
        }
    }

    static class StreamSubscriptionInBackground extends Broken {
        @StreamSubscription(id = BROKEN, startupMode = StartupMode.BACKGROUND)
        Mono<Void> on(TestEvent event) {
            record(event);
            return Mono.empty();
        }
    }

    static class AgnosticProjectionUnset extends Broken {
        @Projection(id = BROKEN)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> view() {
            return projection();
        }
    }

    static class AgnosticProjectionWaiting extends Broken {
        @Projection(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> view() {
            return projection();
        }
    }

    static class AgnosticProjectionInBackground extends Broken {
        @Projection(id = BROKEN, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> view() {
            return projection();
        }
    }

    static class StreamProjectionUnset extends Broken {
        @Projection(id = BROKEN, capability = Capability.STREAM)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> view() {
            return projection();
        }
    }

    static class StreamProjectionWaiting extends Broken {
        @Projection(id = BROKEN, capability = Capability.STREAM, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> view() {
            return projection();
        }
    }

    static class StreamProjectionInBackground extends Broken {
        @Projection(id = BROKEN, capability = Capability.STREAM, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> view() {
            return projection();
        }
    }

    static class AgnosticSnapshotUnset extends Broken {
        @Snapshot(id = BROKEN, startAt = StartPosition.DEFAULT)
        SnapshotView<Counter, TestEvent> view() {
            return snapshotView();
        }
    }

    static class AgnosticSnapshotWaiting extends Broken {
        @Snapshot(id = BROKEN, startAt = StartPosition.DEFAULT, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<Counter, TestEvent> view() {
            return snapshotView();
        }
    }

    static class AgnosticSnapshotInBackground extends Broken {
        @Snapshot(id = BROKEN, startAt = StartPosition.DEFAULT, startupMode = StartupMode.BACKGROUND)
        SnapshotView<Counter, TestEvent> view() {
            return snapshotView();
        }
    }

    static class StreamSnapshotUnset extends Broken {
        @Snapshot(id = BROKEN, capability = Capability.STREAM, startAt = StartPosition.DEFAULT)
        SnapshotView<Counter, TestEvent> view() {
            return snapshotView();
        }
    }

    static class StreamSnapshotWaiting extends Broken {
        @Snapshot(id = BROKEN, capability = Capability.STREAM, startAt = StartPosition.DEFAULT, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<Counter, TestEvent> view() {
            return snapshotView();
        }
    }

    static class StreamSnapshotInBackground extends Broken {
        @Snapshot(id = BROKEN, capability = Capability.STREAM, startAt = StartPosition.DEFAULT, startupMode = StartupMode.BACKGROUND)
        SnapshotView<Counter, TestEvent> view() {
            return snapshotView();
        }
    }
}
