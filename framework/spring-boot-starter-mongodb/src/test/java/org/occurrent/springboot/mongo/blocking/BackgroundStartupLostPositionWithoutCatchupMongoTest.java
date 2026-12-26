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

package org.occurrent.springboot.mongo.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.assertj.core.api.SoftAssertions;
import org.bson.BsonTimestamp;
import org.bson.Document;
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
import org.occurrent.annotation.DcbSubscription;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Saga;
import org.occurrent.annotation.Snapshot;
import org.occurrent.annotation.StartPosition;
import org.occurrent.annotation.StartupMode;
import org.occurrent.annotation.StreamSubscription;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.dsl.projection.DcbProjection;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.snapshot.SnapshotView;
import org.occurrent.eventstore.api.blocking.EventStore;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.springboot.mongo.blocking.BackgroundStartupLostPositionMongoTest.Broken;
import org.occurrent.springboot.mongo.blocking.BackgroundStartupLostPositionMongoTest.Logs;
import org.occurrent.springboot.mongo.blocking.BackgroundStartupLostPositionMongoTest.Observed;
import org.occurrent.springboot.mongo.blocking.BackgroundStartupLostPositionMongoTest.RecordingDispatcher;
import org.occurrent.springboot.mongo.blocking.BackgroundStartupLostPositionMongoTest.TestEvent;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModel;
import org.occurrent.testsupport.mongodb.ChangeStreamHistory;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthContributor;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * What {@link BackgroundStartupLostPositionMongoTest} covers, for a subscription model without a catch-up, which the
 * starter wires when it has no event store it can replay from. A subscription that MongoDB refuses in the background is
 * given up here rather than paused. Here the capability is DCB only and there is no
 * {@link DcbEventStore} bean. Each kind gets a live checkpoint stored for its id, MongoDB loses the history that
 * checkpoint resumes from, and the annotation is then started on it.
 * <p>
 * {@code @Snapshot(capability = DCB)} is left out, since it needs a {@link DcbEventStore} bean, and that bean brings the
 * catch-up back.
 */
@DisplayName("A lost stored position in a subscription model without a catch-up")
@DisplayNameGeneration(ReplaceUnderscores.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Testcontainers
@Timeout(600)
class BackgroundStartupLostPositionWithoutCatchupMongoTest {

    @Container
    static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ChangeStreamHistory.container();

    private static final String BROKEN = "broken";
    private static final String HEALTHY = "healthy";
    private static final String DCB_TAG = "lost-position";
    private static final Map<Kind, String> STORED = new EnumMap<>(Kind.class);

    enum Kind {
        SUBSCRIPTION(BackgroundStartupLostPositionMongoTest.SubscriptionInBackground.class, BackgroundStartupLostPositionMongoTest.SubscriptionUnset.class, SubscriptionWaiting.class),
        STREAM_SUBSCRIPTION(BackgroundStartupLostPositionMongoTest.StreamSubscriptionInBackground.class, BackgroundStartupLostPositionMongoTest.StreamSubscriptionUnset.class, StreamSubscriptionWaiting.class),
        DCB_SUBSCRIPTION(BackgroundStartupLostPositionMongoTest.DcbSubscriptionInBackground.class, BackgroundStartupLostPositionMongoTest.DcbSubscriptionUnset.class, DcbSubscriptionWaiting.class),
        STREAM_PROJECTION(BackgroundStartupLostPositionMongoTest.StreamProjectionInBackground.class, BackgroundStartupLostPositionMongoTest.StreamProjectionUnset.class, StreamProjectionWaiting.class),
        AGNOSTIC_PROJECTION(BackgroundStartupLostPositionMongoTest.AgnosticProjectionInBackground.class, BackgroundStartupLostPositionMongoTest.AgnosticProjectionUnset.class, AgnosticProjectionWaiting.class),
        DCB_PROJECTION(BackgroundStartupLostPositionMongoTest.DcbProjectionInBackground.class, BackgroundStartupLostPositionMongoTest.DcbProjectionUnset.class, DcbProjectionWaiting.class),
        SAGA(BackgroundStartupLostPositionMongoTest.SagaInBackground.class, BackgroundStartupLostPositionMongoTest.SagaUnset.class, SagaWaiting.class),
        STREAM_SNAPSHOT(BackgroundStartupLostPositionMongoTest.StreamSnapshotInBackground.class, BackgroundStartupLostPositionMongoTest.StreamSnapshotUnset.class, StreamSnapshotWaiting.class),
        AGNOSTIC_SNAPSHOT(BackgroundStartupLostPositionMongoTest.AgnosticSnapshotInBackground.class, BackgroundStartupLostPositionMongoTest.AgnosticSnapshotUnset.class, AgnosticSnapshotWaiting.class),
        SUBSCRIPTION_DEFAULT(BackgroundStartupLostPositionMongoTest.SubscriptionDefaultInBackground.class, BackgroundStartupLostPositionMongoTest.SubscriptionDefaultUnset.class, SubscriptionDefaultWaiting.class),
        STREAM_SUBSCRIPTION_DEFAULT(BackgroundStartupLostPositionMongoTest.StreamSubscriptionDefaultInBackground.class, BackgroundStartupLostPositionMongoTest.StreamSubscriptionDefaultUnset.class, StreamSubscriptionDefaultWaiting.class),
        AGNOSTIC_PROJECTION_DEFAULT(BackgroundStartupLostPositionMongoTest.AgnosticProjectionDefaultInBackground.class, BackgroundStartupLostPositionMongoTest.AgnosticProjectionDefaultUnset.class, AgnosticProjectionDefaultWaiting.class),
        STREAM_PROJECTION_DEFAULT(BackgroundStartupLostPositionMongoTest.StreamProjectionDefaultInBackground.class, BackgroundStartupLostPositionMongoTest.StreamProjectionDefaultUnset.class, StreamProjectionDefaultWaiting.class),
        SAGA_DEFAULT(BackgroundStartupLostPositionMongoTest.SagaDefaultInBackground.class, BackgroundStartupLostPositionMongoTest.SagaDefaultUnset.class, SagaDefaultWaiting.class),
        AGNOSTIC_SNAPSHOT_DEFAULT(BackgroundStartupLostPositionMongoTest.AgnosticSnapshotDefaultInBackground.class, BackgroundStartupLostPositionMongoTest.AgnosticSnapshotDefaultUnset.class, AgnosticSnapshotDefaultWaiting.class);

        private final Class<? extends Broken> inBackground;
        private final Class<? extends Broken> unset;
        private final Class<? extends Broken> waitUntilStarted;

        Kind(Class<? extends Broken> inBackground, Class<? extends Broken> unset, Class<? extends Broken> waitUntilStarted) {
            this.inBackground = inBackground;
            this.unset = unset;
            this.waitUntilStarted = waitUntilStarted;
        }

        String database() {
            return "no-catchup-" + name().toLowerCase().replace('_', '-');
        }
    }

    // The checkpoint is stored by a plain @Subscription with the same id, since a start at the beginning is refused
    // by this model while nothing is stored
    @BeforeAll
    static void store_a_live_checkpoint_for_every_kind_and_make_mongodb_lose_the_history_it_resumes_from() {
        for (Kind kind : Kind.values()) {
            try (ConfigurableApplicationContext firstBoot = boot(kind.database(), BackgroundStartupLostPositionMongoTest.SubscriptionDefaultUnset.class, false, "live-1")) {
                assertThat(firstBoot.getBeanProvider(DcbEventStore.class).getIfAvailable()).as("the DcbEventStore bean").isNull();
                SubscriptionModel model = firstBoot.getBean(SubscriptionModel.class);
                while (model instanceof SubscriptionModelWrapper wrapper) {
                    assertThat(model).as("a model in the chain").isNotInstanceOf(CatchupSubscriptionModel.class);
                    model = wrapper.getWrappedSubscriptionModel();
                }
                Broken broken = firstBoot.getBean(Broken.class);
                CheckpointStorage storage = firstBoot.getBean(CheckpointStorage.class);
                await().atMost(ofSeconds(30)).pollInterval(ofMillis(100)).untilAsserted(() -> {
                    assertThat(broken.received()).as("first boot of " + kind).contains("live-1");
                    assertThat(storage.read(BROKEN)).as("the checkpoint stored for " + kind).isNotNull();
                });
            }
            STORED.put(kind, storedCheckpoint(kind.database()));
        }
        BsonTimestamp now;
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(Kind.SUBSCRIPTION.database()));
        try (MongoClient client = MongoClients.create(connectionString)) {
            now = client.getDatabase(requireNonNull(connectionString.getDatabase())).runCommand(new Document("ping", 1)).get("operationTime", BsonTimestamp.class);
        }
        ChangeStreamHistory.dropHistoryFrom(mongoDBContainer, Kind.SUBSCRIPTION.database(), now);
        for (Kind kind : Kind.values()) {
            assertThat(canResumeFrom(kind.database(), STORED.get(kind))).as("canResumeFrom the checkpoint stored for " + kind).isFalse();
        }
    }

    // Only the default start. A start at BEGINNING is not waited for under DEFAULT here, and without a catch-up it can't
    // start again from position 0, so it is out of scope
    @Order(1)
    @ParameterizedTest(name = "{0}")
    @EnumSource(value = Kind.class, names = ".*_DEFAULT", mode = EnumSource.Mode.MATCH_ALL)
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
    void a_lost_position_holds_only_that_subscription_and_shows_it_down_when_the_startup_mode_is_background(Kind kind) {
        AtomicReference<ConfigurableApplicationContext> started = new AtomicReference<>();
        assertThat(catchThrowable(() -> started.set(boot(kind.database(), kind.inBackground, true, "background"))))
                .as("the start with startupMode BACKGROUND").isNull();
        try (ConfigurableApplicationContext context = started.get()) {
            Broken broken = context.getBean(Broken.class);
            LiveHealthy healthy = context.getBean(LiveHealthy.class);
            SubscriptionModel model = context.getBean(SubscriptionModel.class);
            Logs logs = context.getBean(Logs.class);
            CompetingConsumersHealthContributor health = context.getBean(CompetingConsumersHealthContributor.class);

            await().atMost(ofSeconds(30)).pollInterval(ofMillis(100))
                    .untilAsserted(() -> assertThat(healthy.received()).as("the healthy subscription").contains("background"));
            // The refusal of a background start arrives after the application has started
            await().atMost(ofSeconds(30)).pollInterval(ofMillis(100))
                    .untilAsserted(() -> assertThat(healthOf(health, BROKEN).getStatus()).as("the health status of " + BROKEN).isEqualTo(Status.DOWN));

            SoftAssertions softly = new SoftAssertions();
            Health brokenHealth = healthOf(health, BROKEN);
            softly.assertThat(brokenHealth.getDetails().get("state")).as("the state of " + BROKEN).isEqualTo("GIVEN_UP");
            softly.assertThat(String.valueOf(brokenHealth.getDetails().get("failure"))).as("the failure of " + BROKEN)
                    .startsWith("org.occurrent.subscription.StartPositionLostException: ");
            softly.assertThat(healthOf(health, HEALTHY).getStatus()).as("the health status of " + HEALTHY).isEqualTo(Status.UP);
            softly.assertThat(model.isRunning(BROKEN)).as("the broken subscription is running").isFalse();
            softly.assertThat(broken.received()).as("what the broken subscription received").isEmpty();
            softly.assertThat(context.getBean(CheckpointStorage.class).read(BROKEN).asString()).as("the checkpoint stored for the broken subscription").isEqualTo(STORED.get(kind));
            softly.assertThat(logs.errorsFor(BROKEN)).as("errors logged for the broken subscription").isNotEmpty();
            softly.assertThat(logs.errorsFor(HEALTHY)).as("errors logged for the healthy subscription").isEmpty();
            softly.assertAll();
        }
    }

    // Only the kinds that can start with nothing stored, since this model refuses the position 0 of a BEGINNING start
    @Order(4)
    @ParameterizedTest(name = "{0}")
    @EnumSource(value = Kind.class, names = {"STREAM_SUBSCRIPTION", ".*_DEFAULT"}, mode = EnumSource.Mode.MATCH_ANY)
    void deleting_the_lost_checkpoint_and_booting_again_lets_the_subscription_deliver(Kind kind) {
        deleteStoredCheckpoint(kind.database());
        try (ConfigurableApplicationContext repairedBoot = boot(kind.database(), kind.inBackground, true, "repaired")) {
            Broken broken = repairedBoot.getBean(Broken.class);
            SubscriptionModel model = repairedBoot.getBean(SubscriptionModel.class);

            await().atMost(ofSeconds(30)).pollInterval(ofMillis(100)).untilAsserted(() -> {
                assertThat(broken.received()).as("the repaired subscription").contains("repaired");
                assertThat(model.isRunning(BROKEN)).as("the repaired subscription is running").isTrue();
            });
        }
    }

    private static Health healthOf(CompetingConsumersHealthContributor contributor, String subscriptionId) {
        HealthContributor indicator = contributor.getContributor(subscriptionId);
        assertThat(indicator).as("the health contributor of " + subscriptionId).isInstanceOf(HealthIndicator.class);
        return requireNonNull(((HealthIndicator) indicator).health());
    }

    private static void assertThatTheStartIsRefused(Kind kind, Class<? extends Broken> broken) {
        Throwable failure = failureOfTheStart(kind, broken);
        assertThat(failure).as("the refused start").isNotNull();
        List<Throwable> causes = Stream.iterate(failure, Objects::nonNull, Throwable::getCause).toList();
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(causes).as("the refused start").anySatisfy(cause -> assertThat(cause)
                .isInstanceOf(UnsupportedStartAtException.class).hasMessageStartingWith("There was not enough oplog"));
        // Named by string so that the class compiles without StartPositionLostException
        softly.assertThat(causes).as("the exception types of the refused start").extracting(cause -> cause.getClass().getName())
                .contains("org.occurrent.subscription.StartPositionLostException");
        softly.assertThat(storedCheckpoint(kind.database())).as("the checkpoint after the refused start").isEqualTo(STORED.get(kind));
        softly.assertAll();
    }

    // A start that never finishes is a failure of the test and not a hang
    private static Throwable failureOfTheStart(Kind kind, Class<? extends Broken> broken) {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<ConfigurableApplicationContext> start = executor.submit(() -> boot(kind.database(), broken, true, "refused"));
        try {
            start.get(60, SECONDS).close();
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (TimeoutException e) {
            start.cancel(true);
            return fail("Expected the start to fail, but it neither finished nor failed within 60 s");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } finally {
            executor.shutdownNow();
        }
    }

    private static String storedCheckpoint(String database) {
        return withTemplate(database, template -> new SpringMongoCheckpointStorage(template, "subscriptions").read(BROKEN).asString());
    }

    private static void deleteStoredCheckpoint(String database) {
        withTemplate(database, template -> {
            new SpringMongoCheckpointStorage(template, "subscriptions").delete(BROKEN);
            return null;
        });
    }

    private static boolean canResumeFrom(String database, String checkpoint) {
        return withTemplate(database, template -> {
            SpringMongoSubscriptionModel model = new SpringMongoSubscriptionModel(template, "events", TimeRepresentation.DATE);
            try {
                return model.canResumeFrom(new StringBasedCheckpoint(checkpoint));
            } finally {
                model.shutdown();
            }
        });
    }

    private static <T> T withTemplate(String database, Function<MongoTemplate, T> use) {
        SimpleMongoClientDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(mongoDBContainer.getReplicaSetUrl(database));
        try {
            return use.apply(new MongoTemplate(factory));
        } finally {
            try {
                factory.destroy();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private static ConfigurableApplicationContext boot(String database, Class<? extends Broken> broken, boolean healthy, String afterStart) {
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
                "--occurrent.event-store.enabled=false",
                "--occurrent.event-store.capabilities=dcb",
                "--occurrent.subscription.mongodb.restart-on-change-stream-history-lost=false",
                "--occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:" + database,
                "--test.after-start=" + afterStart);
    }

    // The starter's own event store is off, so the events come from a store that isn't a bean, as from another
    // application, and only EventStoreQueries is exposed. No DcbEventStore bean leaves the model without a catch-up.
    private static SpringMongoEventStore otherApplicationsStore(MongoTemplate template, MongoDatabaseFactory factory) {
        return new SpringMongoEventStore(template, new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(factory))
                .timeRepresentation(TimeRepresentation.DATE)
                .eventStoreCapabilities(STREAM, DCB)
                .build());
    }

    @SpringBootApplication
    @EnableOccurrent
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
        EventStoreQueries eventStoreQueries(MongoTemplate template, MongoDatabaseFactory factory) {
            return onlyAs(EventStoreQueries.class, otherApplicationsStore(template, factory));
        }

        @Bean
        EventStore eventStore(MongoTemplate template, MongoDatabaseFactory factory) {
            return onlyAs(EventStore.class, otherApplicationsStore(template, factory));
        }

        private static <T> T onlyAs(Class<T> type, SpringMongoEventStore store) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
                try {
                    return method.invoke(store, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }));
        }

        @Bean
        ApplicationRunner eventWriter(MongoTemplate template, MongoDatabaseFactory factory, CloudEventConverter<TestEvent> converter,
                                      @Value("${test.after-start}") String afterStart) {
            SpringMongoEventStore store = otherApplicationsStore(template, factory);
            return args -> {
                store.write(afterStart, converter.toCloudEvent(new TestEvent(afterStart)));
                CloudEvent dcbEvent = DcbCloudEvents.withTags(converter.toCloudEvent(new TestEvent(afterStart)), List.of(Tag.parse(DCB_TAG)));
                store.append(List.of(dcbEvent));
            };
        }

        @Bean
        Logs logs() {
            return new Logs();
        }

        @Bean
        RecordingDispatcher recordingDispatcher() {
            return new RecordingDispatcher();
        }
    }

    static class LiveHealthy {
        private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        @Subscription(id = HEALTHY)
        void on(TestEvent event) {
            received.add(event.name());
        }

        List<String> received() {
            return List.copyOf(received);
        }
    }

    record Seen(@Id String id) {
    }

    record Named(String name) {
    }

    static class SubscriptionWaiting extends Broken {
        @Subscription(id = BROKEN, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
            record(event.name());
        }
    }

    static class SubscriptionDefaultWaiting extends Broken {
        @Subscription(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
            record(event.name());
        }
    }

    static class StreamSubscriptionWaiting extends Broken {
        @StreamSubscription(id = BROKEN, startAt = StreamSubscription.StartPosition.BEGINNING_OF_TIME, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
            record(event.name());
        }
    }

    static class StreamSubscriptionDefaultWaiting extends Broken {
        @StreamSubscription(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
            record(event.name());
        }
    }

    static class DcbSubscriptionWaiting extends Broken {
        @DcbSubscription(id = BROKEN, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
            record(event.name());
        }
    }

    static class StreamProjectionWaiting extends Broken {
        @Projection(id = BROKEN, capability = Capability.STREAM, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Seen, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Seen, TestEvent, String>builder(new Seen("none"))
                    .id(TestEvent::name)
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Seen(event.name());
                    })
                    .build();
        }
    }

    static class AgnosticProjectionWaiting extends Broken {
        @Projection(id = BROKEN, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Seen, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Seen, TestEvent, String>builder(new Seen("none"))
                    .id(TestEvent::name)
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Seen(event.name());
                    })
                    .build();
        }
    }

    static class StreamProjectionDefaultWaiting extends Broken {
        @Projection(id = BROKEN, capability = Capability.STREAM, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Seen, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Seen, TestEvent, String>builder(new Seen("none"))
                    .id(TestEvent::name)
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Seen(event.name());
                    })
                    .build();
        }
    }

    static class AgnosticProjectionDefaultWaiting extends Broken {
        @Projection(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Seen, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Seen, TestEvent, String>builder(new Seen("none"))
                    .id(TestEvent::name)
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Seen(event.name());
                    })
                    .build();
        }
    }

    static class DcbProjectionWaiting extends Broken {
        @Projection(id = BROKEN, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        DcbProjection<Seen, TestEvent, String> projection() {
            var projection = org.occurrent.dsl.projection.Projection.<Seen, TestEvent, String>builder(new Seen("none"))
                    .id(TestEvent::name)
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Seen(event.name());
                    })
                    .build();
            return new DcbProjection<>(projection, DcbCriteria.tags(Tag.parse(DCB_TAG)));
        }
    }

    static class SagaWaiting extends Broken {
        @Saga(id = BROKEN, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.saga.Saga<TestEvent, Named, Observed> saga() {
            return org.occurrent.dsl.saga.Saga.<TestEvent, Named, Observed>builder(new Named("none"))
                    .correlateAll(TestEvent::name)
                    .startsOn(TestEvent.class)
                    .evolve(TestEvent.class, (state, event) -> new Named(event.name()))
                    .react(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return List.<SagaEffect<Observed>>of();
                    })
                    .build();
        }
    }

    static class SagaDefaultWaiting extends Broken {
        @Saga(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.saga.Saga<TestEvent, Named, Observed> saga() {
            return org.occurrent.dsl.saga.Saga.<TestEvent, Named, Observed>builder(new Named("none"))
                    .correlateAll(TestEvent::name)
                    .startsOn(TestEvent.class)
                    .evolve(TestEvent.class, (state, event) -> new Named(event.name()))
                    .react(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return List.<SagaEffect<Observed>>of();
                    })
                    .build();
        }
    }

    static class StreamSnapshotWaiting extends Broken {
        @Snapshot(id = BROKEN, capability = Capability.STREAM, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<Named, TestEvent> snapshot() {
            return SnapshotView.<Named, TestEvent>builder(new Named("none"))
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Named(event.name());
                    })
                    .build();
        }
    }

    static class AgnosticSnapshotWaiting extends Broken {
        @Snapshot(id = BROKEN, startAt = StartPosition.BEGINNING, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<Named, TestEvent> snapshot() {
            return SnapshotView.<Named, TestEvent>builder(new Named("none"))
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Named(event.name());
                    })
                    .build();
        }
    }

    static class AgnosticSnapshotDefaultWaiting extends Broken {
        @Snapshot(id = BROKEN, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        SnapshotView<Named, TestEvent> snapshot() {
            return SnapshotView.<Named, TestEvent>builder(new Named("none"))
                    .on(TestEvent.class, (state, event) -> {
                        record(event.name());
                        return new Named(event.name());
                    })
                    .build();
        }
    }
}
