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

package org.occurrent.springboot.mongo.reactor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.application.service.reactor.ApplicationService;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.TestEvent;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.push.reactor.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.reactor.PushSubscriptionModel;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.GenericApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The reactive twin of the blocking {@code DefaultStartAtOverCatchupThenPushModelMongoTest}. A DEFAULT
 * {@code @Subscription} on an application-provided reactor {@link CatchupThenPushSubscriptionModel}, whose catch-up
 * marker is the application's checkpoint storage, is delivered the history the first time it starts.
 * <p>
 * That model accepts only the default start and reads any checkpoint stored under the id as a resume position. A start
 * position the starter pinned as the subscription's first checkpoint is such a checkpoint, so a pin the model refuses
 * or never took would make the first start fail or the next one skip the history.
 * <p>
 * Each start is a fresh context over the same database, which is what a restart is. A refused first start is recorded
 * rather than thrown, so a test that fails shows what was delivered.
 */
@DisplayName("Reactive DEFAULT start position on a CatchupThenPushSubscriptionModel the application provides")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
@Timeout(240)
class ReactiveDefaultStartAtOverCatchupThenPushModelMongoTest {

    @Container
    static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static final String ID = "reactive-catchup-then-push-default";
    private static final String DATABASE = "reactive-catchup-then-push-default";
    private static final List<String> HISTORY = List.of("history-1", "history-2");

    @Test
    void history_reaches_the_subscription_on_the_first_start_and_is_not_delivered_again_by_the_second() {
        writeHistory();
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        Throwable firstStartRefusal = null;
        try (ConfigurableApplicationContext ignored = application(received)) {
            awaitHistory(received);
        } catch (Throwable refused) {
            firstStartRefusal = refused;
        }
        List<String> afterFirstStart = List.copyOf(received);

        try (ConfigurableApplicationContext ignored = application(received)) {
            awaitHistoryOrAnotherReplay(received);
        } catch (Throwable refused) {
            // Reported through what the handler received
        }
        List<String> afterSecondStart = List.copyOf(received);

        String firstStartOutcome = firstStartRefusal == null ? "did not fail" : "was refused with " + firstStartRefusal;
        assertThat(firstStartRefusal).as("the first start's refusal").isNull();
        assertThat(afterFirstStart).as("what the handler received after the first start, which %s", firstStartOutcome).containsExactlyElementsOf(HISTORY);
        assertThat(afterSecondStart).as("what the handler received after the second start, first start %s", firstStartOutcome).containsExactlyElementsOf(HISTORY);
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

    private static void writeHistory() {
        try (ConfigurableApplicationContext writer = application(new CopyOnWriteArrayList<>(), "--occurrent.subscription.enabled=false")) {
            @SuppressWarnings("unchecked")
            ApplicationService<TestEvent> applicationService = writer.getBean(ApplicationService.class);
            HISTORY.forEach(name -> applicationService.execute("stream-" + name, __ -> List.of(new TestEvent(name))).block());
        }
    }

    private static ConfigurableApplicationContext application(List<String> received, String... more) {
        SpringApplication application = new SpringApplication(OwnSubscriptionModelConfiguration.class, NodeApplication.class);
        application.addInitializers(context -> {
            ((GenericApplicationContext) context).getBeanFactory().registerSingleton("received", new Received(received));
            ((GenericApplicationContext) context).registerBean(Handler.class);
        });
        String[] args = Stream.concat(Stream.of(
                "--spring.mongodb.uri=" + mongoDBContainer.getReplicaSetUrl(DATABASE),
                "--spring.main.web-application-type=none",
                "--occurrent.event-store.capabilities=stream",
                "--occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:" + DATABASE), Stream.of(more)).toArray(String[]::new);
        return application.run(args);
    }

    record Received(List<String> names) {
    }

    static class Handler {
        private final Received received;

        Handler(Received received) {
            this.received = received;
        }

        @Subscription(id = ID)
        Mono<Void> on(TestEvent event) {
            received.names().add(event.name());
            return Mono.empty();
        }
    }

    // Declared ahead of the starter's configuration, which steps aside for a subscription model that is already defined
    @Configuration(proxyBeanMethods = false)
    static class OwnSubscriptionModelConfiguration {
        // Only a context that subscribes has a checkpoint storage, the one that writes the history runs with subscriptions off
        @Bean(destroyMethod = "shutdown")
        @ConditionalOnProperty(name = "occurrent.subscription.enabled", havingValue = "true", matchIfMissing = true)
        CatchupThenPushSubscriptionModel catchupThenPushSubscriptionModel(ReactorMongoEventStore eventStore, CheckpointStorage checkpointStorage) {
            return new CatchupThenPushSubscriptionModel(eventStore, new PushSubscriptionModel(), checkpointStorage);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EnableOccurrentReactive
    static class NodeApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return ApplicationRestart.converter(typeMapper, "urn:occurrent:" + DATABASE);
        }
    }
}
