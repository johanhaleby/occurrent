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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.push.reactor.PushSubscriptionModel;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A recording projection fed by a push feed with {@code catchup = NONE} has no catch-up, but a live delivery whose
 * record write fails still has to be written once the store is back, with no delivery to do it. Only the recording
 * poll can, so such a projection must get one. Container-free, like
 * {@link ProjectionAnnotationPushWithoutCatchupTest}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class RecordingProjectionPushWithoutCatchupPollTest {

    private static final String PROJECTION_ID = "push-none-recording";

    @Test
    void a_recording_projection_with_catchup_none_has_the_append_of_a_live_delivery_whose_write_failed_written_by_the_poll_with_no_further_delivery() {
        new ApplicationContextRunner()
                .withBean(OccurrentReactiveAnnotationBeanPostProcessor.class, OccurrentReactiveAnnotationBeanPostProcessor::new)
                .withUserConfiguration(WiringConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    PushSubscriptionModel feed = context.getBean(PushSubscriptionModel.class);
                    DownableStore store = context.getBean(DownableStore.class);
                    AppendId appendId = AppendId.mint();
                    store.down.set(true);

                    // The write fails and the delivery still completes, since the view has applied the event
                    feed.accept(cloudEvent("1", appendId)).block();
                    boolean recordedWhileTheStoreWasDown = store.hasApplied(PROJECTION_ID, appendId);
                    store.down.set(false);

                    assertThat(recordedWhileTheStoreWasDown).as("whether the append was recorded while the store was down").isFalse();
                    assertThat(awaitTrue(() -> store.hasApplied(PROJECTION_ID, appendId)))
                            .as("whether the recording poll wrote the append once the store was back, though nothing was delivered after it").isTrue();
                });
    }

    private static boolean awaitTrue(BooleanSupplier condition) throws InterruptedException {
        // No Awaitility dependency in this module, a manual poll matches the idiom its other async tests use
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        return condition.getAsBoolean();
    }

    private static CloudEvent cloudEvent(String id, AppendId appendId) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent")
                .withExtension(OccurrentCloudEventExtension.APPEND_ID, appendId.toString()).build();
    }

    record TestEvent(String eventId) {
    }

    static final class DownableStore implements AppliedAppendStore {
        private final AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        final AtomicBoolean down = new AtomicBoolean();

        @Override
        public void recordApplied(String projectionId, AppendId appendId) {
            if (down.get()) {
                throw new IllegalStateException("the store is down");
            }
            delegate.recordApplied(projectionId, appendId);
        }

        @Override
        public boolean hasApplied(String projectionId, AppendId appendId) {
            return delegate.hasApplied(projectionId, appendId);
        }

        @Override
        public void clear(String projectionId) {
            delegate.clear(projectionId);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class WiringConfiguration {
        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(TestEvent domainEvent) {
                    return CloudEventBuilder.v1().withId(domainEvent.eventId()).withSource(URI.create("urn:test")).withType("TestEvent").build();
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

        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }

        @Bean
        DownableStore appliedAppendStore() {
            return new DownableStore();
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> repo = new ConcurrentHashMap<>();
            return ViewStateRepository.create(repo::get, (id, value) -> repo.put(id, value));
        }

        @Bean
        PushNoneRecordingProjection pushNoneRecordingProjection() {
            return new PushNoneRecordingProjection();
        }
    }

    static class PushNoneRecordingProjection {
        @Projection(id = PROJECTION_ID, source = Source.PUSH, catchup = Catchup.NONE, recordAppliedAppends = true)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "counter")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
