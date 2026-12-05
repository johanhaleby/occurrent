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

package org.occurrent.springboot.broker.kafka.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.broker.kafka.blocking.KafkaCloudEventSource;
import org.occurrent.broker.kafka.blocking.KafkaCloudEventSink;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.GenericApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Kafka twin of {@code CatchupThenPushReadinessAmbiguousIdTest} on the RabbitMQ starter: two
 * {@code CatchupThenPushSubscriptionModel} beans subscribed under the same id ("orders", ADR 102 permits exactly
 * this), the first with a permanently failed catch-up, the second healthy, and no identity registry bean published
 * for either. A readiness lookup that picked a wrapper by id alone across the whole context could answer for the
 * healthy source with the failing wrapper's own permanent {@code false}, starving it forever even though its own
 * model has nothing wrong with it. {@link DefaultKafkaCloudEventSourceFactory#forGroup} correlates by identity
 * instead ({@link CatchupThenPushReadiness#memoized(org.springframework.context.ApplicationContext, PushSubscriptionModel)}),
 * and answers ready when it finds no registry entry for a given liveFeed rather than guessing by id, so the healthy
 * model's own source, built with no manual {@code readinessSource(...)} call, must still consume.
 */
@Testcontainers
class CatchupThenPushReadinessAmbiguousIdTest {

    // Retries a start that fails before the broker is up, which would otherwise fail every test in this class.
    @Container
    private static final KafkaContainer kafkaContainer = new KafkaContainer("apache/kafka:" + kafkaVersion())
            .withStartupAttempts(3)
            .withReuse(true);

    @Test
    void a_healthy_models_source_still_consumes_even_though_a_different_models_wrapper_sharing_its_subscription_id_has_permanently_failed() throws Exception {
        // The failing model: its catch-up fold throws, permanently failing its handover, so
        // isReadyForLiveDelivery("orders") answers false forever from this point on.
        PushSubscriptionModel failingLiveFeed = new PushSubscriptionModel(DataFieldReader.refusing());
        failingLiveFeed.liveFeedReady();
        InMemoryEventStore failingStore = new InMemoryEventStore();
        failingStore.write("s1", List.of(CloudEventBuilder.v1()
                .withId("historical")
                .withSource(URI.create("urn:occurrent:test"))
                .withType(TestEvent.class.getName())
                .build()));
        CatchupThenPushSubscriptionModel failingWrapper = new CatchupThenPushSubscriptionModel(failingStore, failingLiveFeed, null);
        Subscription failingSubscription = failingWrapper.subscribe("orders", null, StartAt.subscriptionModelDefault(), ce -> {
            throw new RuntimeException("simulated permanent catch-up failure for the OTHER model sharing this id");
        });
        assertThatThrownBy(() -> failingSubscription.waitUntilStarted(Duration.ofSeconds(5)))
                .as("the failing model's catch-up must have actually failed and propagated")
                .hasMessageContaining("simulated permanent catch-up failure");
        assertThat(failingWrapper.isReadyForLiveDelivery("orders")).isFalse();

        // The healthy model has nothing to replay and reaches live immediately once it subscribes, which it does after
        // its source is built, since the source's build() makes the liveFeedReady() call and a call made after the
        // catch-up read the store is refused.
        BlockingQueue<CloudEvent> healthyReceived = new LinkedBlockingQueue<>();
        PushSubscriptionModel healthyLiveFeed = new PushSubscriptionModel(DataFieldReader.refusing());
        CatchupThenPushSubscriptionModel healthyWrapper = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), healthyLiveFeed, null);

        String topic = "test-topic-" + UUID.randomUUID();
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OccurrentKafkaAutoConfiguration.class))
                .withUserConfiguration(EnabledConfiguration.class)
                .withBean(CloudEventTypeMapper.class, ReflectionCloudEventTypeMapper::qualified)
                .withPropertyValues(
                        "occurrent.broker.kafka.bootstrap-servers=" + kafkaContainer.getBootstrapServers(),
                        "occurrent.broker.kafka.topic=" + topic,
                        "occurrent.broker.kafka.source.poll-timeout=100ms"
                )
                .run(context -> {
                    GenericApplicationContext springContext = (GenericApplicationContext) context.getSourceApplicationContext();
                    // Bean names are irrelevant and neither wrapper is published through the framework registrar,
                    // so no occurrentCatchupThenPushSubscriptionModelsByLiveFeed bean exists in this context at
                    // all. CatchupThenPushReadiness answers ready for both models under that condition, rather
                    // than guessing between them by the subscription id they happen to share.
                    springContext.getBeanFactory().registerSingleton("failingWrapper", failingWrapper);
                    springContext.getBeanFactory().registerSingleton("healthyWrapper", healthyWrapper);

                    KafkaCloudEventSink sink = context.getBean(KafkaCloudEventSink.class);
                    KafkaCloudEventSourceFactory sourceFactory = context.getBean(KafkaCloudEventSourceFactory.class);

                    // No manual readinessSource(...) call: the zero-config path, exactly what
                    // DefaultKafkaCloudEventSourceFactory.forGroup pre-seeds for every source. Fed with the healthy
                    // model's own live feed, ADR 133 decision 1's "a source feeds the live model, never the
                    // wrapper" shape, the same as every other source test in this module.
                    KafkaCloudEventSource healthySource = sourceFactory.forGroup("test-group-" + UUID.randomUUID(), healthyLiveFeed).build();
                    try {
                        healthyWrapper.subscribe("orders", null, StartAt.subscriptionModelDefault(), healthyReceived::add)
                                .waitUntilStarted(Duration.ofSeconds(5));
                        assertThat(healthyWrapper.isReadyForLiveDelivery("orders")).isTrue();

                        CloudEvent event = CloudEventBuilder.v1()
                                .withId(UUID.randomUUID().toString())
                                .withSource(URI.create("urn:occurrent:test"))
                                .withType(TestEvent.class.getName())
                                .build();
                        sink.publish(event);

                        CloudEvent delivered = healthyReceived.poll(15, TimeUnit.SECONDS);
                        assertThat(delivered)
                                .as("the healthy model's own source must still consume, even though an unrelated " +
                                        "model's wrapper sharing its subscription id has permanently failed")
                                .isNotNull();
                    } finally {
                        healthySource.close();
                        healthyLiveFeed.shutdown();
                    }
                });
    }

    private static String kafkaVersion() {
        String version = System.getProperty("test.kafka.version");
        return version == null || version.isBlank() ? "4.1.0" : version.trim();
    }

    /** Its fully qualified name is the event type published above. */
    private record TestEvent() {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableOccurrentKafkaBroker
    static class EnabledConfiguration {
    }
}
