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

package org.occurrent.springboot.mongo.blocking;

import com.mongodb.client.MongoDatabase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.application.service.blocking.ApplicationService;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoCheckpointStorage;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A DEFAULT {@code @Subscription} on an application-provided {@link CatchupThenPushSubscriptionModel}, whose catch-up marker
 * is the application's checkpoint storage, is delivered the history the first time it starts.
 * <p>
 * That model accepts only the default start and reads any checkpoint stored under the id as a finished catch-up. A start
 * position the starter pinned as the subscription's first checkpoint is such a checkpoint, so a pin the model refuses would
 * make the next start skip the history.
 * <p>
 * Each start is a fresh context over the same database, which is what a restart is. A refused first start is recorded
 * rather than thrown, so a test that fails shows what was delivered.
 */
@DisplayName("DEFAULT start position on a CatchupThenPushSubscriptionModel the application provides")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
@Timeout(240)
class DefaultStartAtOverCatchupThenPushModelMongoTest {

    @Container
    static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static final String ID = "catchup-then-push-default";
    private static final List<String> HISTORY = List.of("history-1", "history-2");

    @Test
    void history_reaches_the_subscription_by_the_second_start_over_the_starters_own_checkpoint_storage() {
        Restarts restarts = startTwiceOverHistory("spring-storage", StorageDeclaredByTheApplication.NONE);

        assertThat(restarts.afterSecondStart).as("what the handler received, first start %s", restarts.firstStartOutcome()).containsExactlyElementsOf(HISTORY);
        assertThat(restarts.firstStartRefusal).as("the first start's refusal").isNull();
        assertThat(restarts.afterFirstStart).as("the first start replays the history").containsExactlyElementsOf(HISTORY);
    }

    @Test
    void history_reaches_the_subscription_by_the_second_start_over_a_native_checkpoint_storage_the_application_declares() {
        Restarts restarts = startTwiceOverHistory("native-storage", StorageDeclaredByTheApplication.NATIVE);

        assertThat(restarts.afterSecondStart).as("what the handler received, first start %s", restarts.firstStartOutcome()).containsExactlyElementsOf(HISTORY);
        assertThat(restarts.firstStartRefusal).as("the first start's refusal").isNull();
        assertThat(restarts.afterFirstStart).as("the first start replays the history").containsExactlyElementsOf(HISTORY);
    }

    private static Restarts startTwiceOverHistory(String name, StorageDeclaredByTheApplication storage) {
        String database = "ctp-" + name;
        writeHistory(database, storage);
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        Throwable firstStartRefusal = null;
        try (ConfigurableApplicationContext ignored = start(database, storage, received)) {
            awaitHistory(received);
        } catch (Throwable refused) {
            firstStartRefusal = refused;
        }
        List<String> afterFirstStart = List.copyOf(received);

        try (ConfigurableApplicationContext ignored = start(database, storage, received)) {
            awaitHistoryOrAnotherReplay(received);
        } catch (Throwable refused) {
            // Reported through what the handler received
        }
        return new Restarts(firstStartRefusal, afterFirstStart, List.copyOf(received));
    }

    // Waits for the history, and a start that is not given it only waits out the limit
    private static void awaitHistory(List<String> received) {
        try {
            await().atMost(ofSeconds(15)).pollInterval(ofMillis(100)).until(() -> received.size() >= HISTORY.size());
        } catch (org.awaitility.core.ConditionTimeoutException history_never_arrived) {
            // The assertions report what was received
        }
    }

    // A second replay would deliver the history again, so a start that already has it is held open long enough to see one
    private static void awaitHistoryOrAnotherReplay(List<String> received) {
        if (received.size() < HISTORY.size()) {
            awaitHistory(received);
            return;
        }
        try {
            await().during(ofSeconds(3)).atMost(ofSeconds(8)).pollInterval(ofMillis(100)).until(() -> received.size() == HISTORY.size());
        } catch (org.awaitility.core.ConditionTimeoutException replayedAgain) {
            // The assertions report what was received
        }
    }

    private static void writeHistory(String database, StorageDeclaredByTheApplication storage) {
        try (ConfigurableApplicationContext writer = application(database, storage, new CopyOnWriteArrayList<>(), "--occurrent.subscription.enabled=false")) {
            @SuppressWarnings("unchecked")
            ApplicationService<TestEvent> applicationService = writer.getBean(ApplicationService.class);
            HISTORY.forEach(name -> applicationService.execute(name, __ -> List.of(new TestEvent(name))));
            HistoryBeforeThePresent.awaitedWith(writer.getBean(MongoTemplate.class));
        }
    }

    private static ConfigurableApplicationContext start(String database, StorageDeclaredByTheApplication storage, List<String> received) {
        return application(database, storage, received);
    }

    private static ConfigurableApplicationContext application(String database, StorageDeclaredByTheApplication storage, List<String> received, String... more) {
        SpringApplication application = new SpringApplication(storage.sources());
        application.addInitializers(context -> {
            ((GenericApplicationContext) context).getBeanFactory().registerSingleton("received", new Received(received));
            ((GenericApplicationContext) context).registerBean(Handler.class);
        });
        String[] args = Stream.concat(Stream.of(
                "--spring.application.name=catchup-then-push",
                "--spring.mongodb.uri=" + mongoDBContainer.getReplicaSetUrl(database),
                "--spring.main.web-application-type=none",
                "--occurrent.event-store.capabilities=stream",
                "--occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:" + database), Stream.of(more)).toArray(String[]::new);
        return application.run(args);
    }

    enum StorageDeclaredByTheApplication {
        NONE(OwnSubscriptionModelConfiguration.class, NodeApplication.class),
        NATIVE(NativeCheckpointStorageConfiguration.class, OwnSubscriptionModelConfiguration.class, NodeApplication.class);

        private final Class<?>[] sources;

        StorageDeclaredByTheApplication(Class<?>... sources) {
            this.sources = sources;
        }

        Class<?>[] sources() {
            return sources;
        }
    }

    private record Restarts(Throwable firstStartRefusal, List<String> afterFirstStart, List<String> afterSecondStart) {
        String firstStartOutcome() {
            return firstStartRefusal == null ? "did not fail" : "was refused with " + firstStartRefusal;
        }
    }

    record Received(List<String> names) {
    }

    static class Handler {
        private final Received received;

        Handler(Received received) {
            this.received = received;
        }

        @Subscription(id = ID)
        void on(TestEvent event) {
            received.names().add(event.name());
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class OwnSubscriptionModelConfiguration {
        // Only a context that subscribes has a checkpoint storage, the one that writes the history runs with subscriptions off
        @Bean(destroyMethod = "shutdown")
        @ConditionalOnProperty(name = "occurrent.subscription.enabled", havingValue = "true", matchIfMissing = true)
        CatchupThenPushSubscriptionModel catchupThenPushSubscriptionModel(SpringMongoEventStore eventStore, CheckpointStorage checkpointStorage) {
            return new CatchupThenPushSubscriptionModel(eventStore, new PushSubscriptionModel(), checkpointStorage);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class NativeCheckpointStorageConfiguration {
        @Bean
        NativeMongoCheckpointStorage nativeCheckpointStorage(MongoTemplate mongoTemplate) {
            MongoDatabase database = mongoTemplate.getDb();
            return new NativeMongoCheckpointStorage(database, "the-applications-own-native-checkpoints");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EnableOccurrent
    static class NodeApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return new JacksonCloudEventConverter.Builder<TestEvent>(new ObjectMapper(), URI.create("urn:occurrent:catchup-then-push-default"))
                    .typeMapper(typeMapper)
                    .idMapper(TestEvent::eventId)
                    .timeMapper(event -> event.timestamp().toInstant().atOffset(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS))
                    .build();
        }
    }

    record TestEvent(String eventId, Date timestamp, String name) {
        TestEvent(String name) {
            this(UUID.randomUUID().toString(), new Date(), name);
        }
    }
}
