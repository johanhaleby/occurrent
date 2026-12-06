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

package org.occurrent.springboot.broker.rabbitmq.blocking;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSink;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A source the starter's factory builds in a Spring bean accepts its {@code liveFeedReady()} when the bean is created,
 * so it has to be created before a catch-up on the same model reads the store. Two non-lazy source beans both are, and
 * a lazy one that is first asked for after the catch-up read is refused, with the source named in the failure.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class RabbitMqSourceBeanBuildOrderIntegrationTest {

    @Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion()).withReuse(true);

    private Connection connection;
    private String exchange;
    private final String queueA = "test-queue-a-" + UUID.randomUUID();
    private final String queueB = "test-queue-b-" + UUID.randomUUID();
    private final List<PushSubscriptionModel> models = new ArrayList<>();

    @BeforeEach
    void openConnectionAndScratchExchange() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connection = connectionFactory.newConnection();
        exchange = "test-exchange-" + UUID.randomUUID();
        try (Channel channel = connection.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, true, null);
        }
    }

    @AfterEach
    void closeConnection() throws Exception {
        models.forEach(PushSubscriptionModel::shutdown);
        connection.close();
    }

    @Test
    void two_sources_built_in_non_lazy_bean_methods_on_one_model_are_both_ready_before_the_catch_up_reads_so_none_is_refused_and_both_queues_feed_the_model() {
        runner(SourceAConfiguration.class, EagerSourceBConfiguration.class).run(context -> {
            // Given
            assertThat(context).hasNotFailed();
            assertThat(context.getBeansOfType(RabbitMqCloudEventSource.class)).as("sources built").containsOnlyKeys("sourceA", "sourceB");
            HandledEvents recording = catchUpOn(context.getBean(PushSubscriptionModel.class));

            // When
            context.getBean(RabbitMqCloudEventSink.class).publish(event("live"));

            // Then
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(recording.handled).as("events the handler received").contains("historical", "live"));
        });
    }

    @Test
    void a_lazy_source_bean_asked_for_after_the_catch_up_read_fails_with_the_refusal_naming_the_source_while_the_source_built_before_it_still_delivers() {
        runner(SourceAConfiguration.class, LazySourceBConfiguration.class).run(context -> {
            // Given
            assertThat(context).hasNotFailed();
            HandledEvents recording = catchUpOn(context.getBean(PushSubscriptionModel.class));

            // When
            Throwable failure = catchThrowable(() -> context.getBean("sourceB"));
            context.getBean(RabbitMqCloudEventSink.class).publish(event("live"));

            // Then
            assertThat(causeChainOf(failure)).as("what creating the lazy source threw, and its causes").anySatisfy(cause -> assertThat(cause)
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessageStartingWith("RabbitMqCloudEventSource on queue \"" + queueB + "\"")
                    .hasMessageContaining("liveFeedReady()"));
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(recording.handled).as("events the handler received").contains("historical", "live"));
        });
    }

    // The catch-up has passed the fence once the reader was asked, which is before the subscription is started
    private HandledEvents catchUpOn(PushSubscriptionModel liveFeed) throws InterruptedException {
        models.add(liveFeed);
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("stream", List.of(event("historical")));
        FirstReadLatchReader reader = new FirstReadLatchReader(store);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, null);
        HandledEvents recording = new HandledEvents();
        model.subscribe("test-subscription", null, StartAt.subscriptionModelDefault(), event -> recording.handled.add(event.getId())).waitUntilStarted();
        assertThat(reader.firstRead.await(10, TimeUnit.SECONDS)).as("catch-up read the store").isTrue();
        return recording;
    }

    private ApplicationContextRunner runner(Class<?>... sourceConfigurations) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OccurrentRabbitMqAutoConfiguration.class))
                .withUserConfiguration(EnabledConfiguration.class)
                .withUserConfiguration(sourceConfigurations)
                // The connection is this test's own, closed in closeConnection()
                .withBean(Connection.class, () -> connection, bd -> bd.setDestroyMethodName(""))
                .withBean(CloudEventTypeMapper.class, ReflectionCloudEventTypeMapper::qualified)
                .withPropertyValues(
                        "occurrent.broker.rabbitmq.exchange=" + exchange,
                        "occurrent.broker.rabbitmq.source.poll-interval=100ms",
                        "test.queue-a=" + queueA,
                        "test.queue-b=" + queueB);
    }

    private static List<Throwable> causeChainOf(Throwable failure) {
        List<Throwable> chain = new ArrayList<>();
        for (Throwable cause = failure; cause != null && !chain.contains(cause); cause = cause.getCause()) {
            chain.add(cause);
        }
        return chain;
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                // A resolvable class name, since the type mapper loads it on every publish
                .withType(TestEvent.class.getName())
                .build();
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }

    private static final class HandledEvents {
        final List<String> handled = new CopyOnWriteArrayList<>();
    }

    // Counts down on its first read, which is after the catch-up passed the fence
    private static final class FirstReadLatchReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        final CountDownLatch firstRead = new CountDownLatch(1);

        FirstReadLatchReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            firstRead.countDown();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            firstRead.countDown();
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }

    private record TestEvent() {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableOccurrentRabbitMqBroker
    static class EnabledConfiguration {
    }

    @Configuration(proxyBeanMethods = false)
    static class SourceAConfiguration {
        @Bean
        PushSubscriptionModel liveFeed() {
            return new PushSubscriptionModel(DataFieldReader.refusing());
        }

        @Bean
        RabbitMqCloudEventSource sourceA(RabbitMqCloudEventSourceFactory factory, PushSubscriptionModel liveFeed, @Value("${test.queue-a}") String queue) {
            return factory.forQueue(queue, liveFeed).build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class EagerSourceBConfiguration {
        @Bean
        RabbitMqCloudEventSource sourceB(RabbitMqCloudEventSourceFactory factory, PushSubscriptionModel liveFeed, @Value("${test.queue-b}") String queue) {
            return factory.forQueue(queue, liveFeed).build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LazySourceBConfiguration {
        @Bean
        @Lazy
        RabbitMqCloudEventSource sourceB(RabbitMqCloudEventSourceFactory factory, PushSubscriptionModel liveFeed, @Value("${test.queue-b}") String queue) {
            return factory.forQueue(queue, liveFeed).build();
        }
    }
}
