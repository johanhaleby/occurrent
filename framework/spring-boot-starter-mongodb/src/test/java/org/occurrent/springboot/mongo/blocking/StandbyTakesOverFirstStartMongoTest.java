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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.StreamSubscription;
import org.occurrent.annotation.StreamSubscription.StartPosition;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.application.service.blocking.ApplicationService;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoLeaseCompetingConsumerStrategy;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Two nodes start a subscription together for the first time, so neither finds a checkpoint stored when it registers
 * the handler. The node that gets the lease stores checkpoints, and the other node has to continue from them when it
 * takes over, whatever was stored when it registered.
 * <p>
 * Booted with {@link SpringApplication#run} rather than {@code @SpringBootTest}, so there is no
 * {@code @ServiceConnection} and the url is passed as a boot argument.
 */
@DisplayName("A standby that registered before the first checkpoint was stored")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
@Timeout(180)
class StandbyTakesOverFirstStartMongoTest {

    private static final String ID = "first-start";

    @Container
    static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    @Test
    void continues_after_the_checkpoint_of_the_node_that_replayed_a_beginning_of_time_start() {
        String database = "standby-beginning-of-time";
        CountDownLatch standbyRegistered = new CountDownLatch(1);
        try (ConfigurableApplicationContext writer = boot(database, null, "--occurrent.subscription.enabled=false")) {
            write(writer, "historic-1");
            write(writer, "historic-2");
            Recorder onA = new Recorder(name -> awaitUninterrupted(standbyRegistered));
            Recorder onB = new Recorder(name -> {
            });
            ConfigurableApplicationContext nodeB = null;
            try (ConfigurableApplicationContext nodeA = boot(database, new FromTheBeginningOfTime(onA))) {
                try {
                    await().atMost(ofSeconds(30)).pollInterval(ofMillis(50)).untilAsserted(() -> assertThat(onA.offered()).contains("historic-1"));
                    nodeB = boot(database, new FromTheBeginningOfTime(onB));
                    assertThat(nodeA.getBean(CheckpointStorage.class).exists(ID)).as("a checkpoint was stored before the standby registered").isFalse();
                } finally {
                    standbyRegistered.countDown();
                }
                await().atMost(ofSeconds(30)).pollInterval(ofMillis(50)).untilAsserted(() -> {
                    assertThat(onA.handled()).containsExactly("historic-1", "historic-2");
                    Checkpoint stored = nodeA.getBean(CheckpointStorage.class).read(ID);
                    assertThat(stored).as("the checkpoint stored once node A is live").isNotNull();
                    assertThat(stored.asString()).doesNotStartWith("position:");
                });
                assertThat(onB.handled()).as("what the standby handled while node A holds the lease").isEmpty();
            } finally {
                closeUnlessNull(nodeB, () -> {
                    write(writer, "after-takeover");
                    await().atMost(ofSeconds(60)).pollInterval(ofMillis(100)).untilAsserted(() -> assertThat(onB.handled()).contains("after-takeover"));
                    assertThat(onB.handled()).as("what the standby handled once it took over").containsExactly("after-takeover");
                });
            }
        }
    }

    // The event node A never gets through is still to be handled from the checkpoint it stored, and a start at the
    // present on the standby would skip it
    @Test
    void continues_after_the_checkpoint_of_the_node_that_started_a_now_start() {
        String database = "standby-now";
        try (ConfigurableApplicationContext writer = boot(database, null, "--occurrent.subscription.enabled=false")) {
            Recorder onA = new Recorder(name -> {
                if (name.equals("failing-on-a")) {
                    throw new IllegalStateException("Node A can't handle " + name);
                }
            });
            Recorder onB = new Recorder(name -> {
            });
            ConfigurableApplicationContext nodeB = null;
            try (ConfigurableApplicationContext nodeA = boot(database, new FromNow(onA))) {
                nodeB = boot(database, new FromNow(onB));
                write(writer, "live-1");
                await().atMost(ofSeconds(30)).pollInterval(ofMillis(50)).untilAsserted(() -> assertThat(onA.handled()).containsExactly("live-1"));
                write(writer, "failing-on-a");
                await().atMost(ofSeconds(30)).pollInterval(ofMillis(50)).untilAsserted(() -> assertThat(onA.offered()).contains("failing-on-a"));
                assertThat(nodeA.isActive()).isTrue();
            } finally {
                closeUnlessNull(nodeB, () ->
                        await().atMost(ofSeconds(60)).pollInterval(ofMillis(100)).untilAsserted(() -> assertThat(onB.handled()).containsExactly("failing-on-a")));
            }
        }
    }

    private static void closeUnlessNull(ConfigurableApplicationContext nodeB, Runnable onceNodeAClosed) {
        if (nodeB != null) {
            try (nodeB) {
                onceNodeAClosed.run();
            }
        }
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void write(ConfigurableApplicationContext context, String name) {
        @SuppressWarnings("unchecked")
        ApplicationService<TestEvent> applicationService = context.getBean(ApplicationService.class);
        applicationService.execute(UUID.randomUUID().toString(), __ -> List.of(new TestEvent(name)));
    }

    private static ConfigurableApplicationContext boot(String database, Object subscriber, String... more) {
        SpringApplication application = new SpringApplication(StandbyApplication.class);
        if (subscriber != null) {
            application.addInitializers(context -> registerSubscriber((GenericApplicationContext) context, subscriber));
        }
        List<String> args = new ArrayList<>(List.of(
                "--spring.mongodb.uri=" + mongoDBContainer.getReplicaSetUrl(database),
                "--spring.main.web-application-type=none",
                "--occurrent.event-store.capabilities=stream",
                "--occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:" + database));
        args.addAll(List.of(more));
        return application.run(args.toArray(String[]::new));
    }

    @SuppressWarnings("unchecked")
    private static <T> void registerSubscriber(GenericApplicationContext context, T subscriber) {
        context.registerBean((Class<T>) subscriber.getClass(), () -> subscriber);
    }

    @SpringBootApplication
    @EnableOccurrent
    static class StandbyApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return new JacksonCloudEventConverter.Builder<TestEvent>(new ObjectMapper(), URI.create("urn:occurrent:standby-first-start"))
                    .typeMapper(typeMapper)
                    .idMapper(TestEvent::eventId)
                    .timeMapper(event -> event.timestamp().toInstant().atOffset(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS))
                    .build();
        }

        @Bean
        SpringMongoLeaseCompetingConsumerStrategy shortLeaseCompetingConsumerStrategy(MongoTemplate mongoTemplate) {
            return new SpringMongoLeaseCompetingConsumerStrategy.Builder(mongoTemplate).leaseTime(ofSeconds(2)).build();
        }
    }

    static class FromTheBeginningOfTime {
        private final Recorder recorder;

        FromTheBeginningOfTime(Recorder recorder) {
            this.recorder = recorder;
        }

        @StreamSubscription(id = ID, startAt = StartPosition.BEGINNING_OF_TIME)
        void on(TestEvent event) {
            recorder.handle(event);
        }
    }

    static class FromNow {
        private final Recorder recorder;

        FromNow(Recorder recorder) {
            this.recorder = recorder;
        }

        @StreamSubscription(id = ID, startAt = StartPosition.NOW)
        void on(TestEvent event) {
            recorder.handle(event);
        }
    }

    static class Recorder {
        private final List<String> offered = new CopyOnWriteArrayList<>();
        private final List<String> handled = new CopyOnWriteArrayList<>();
        private final Consumer<String> handler;

        Recorder(Consumer<String> handler) {
            this.handler = handler;
        }

        void handle(TestEvent event) {
            offered.add(event.name());
            handler.accept(event.name());
            handled.add(event.name());
        }

        List<String> offered() {
            return offered;
        }

        List<String> handled() {
            return handled;
        }
    }

    record TestEvent(String eventId, Date timestamp, String name) {
        TestEvent(String name) {
            this(UUID.randomUUID().toString(), new Date(), name);
        }
    }
}
