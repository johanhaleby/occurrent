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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.ReadCountingReader;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.TestEvent;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.PushCatchupStatus.Live;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A manual {@code start(id)} of a catching-up {@code @Projection} on a domain event feed records the projection as live
 * only when its own catch-up was admitted and took the feed live. The application can take the feed live first, and
 * {@code close()} can withdraw the registration after the starter's closing check and before the feed's own ask. The
 * catch-up is then refused and returns at once, while the feed stays live, and the starter must not record live for it.
 * Its {@code liveFeedReady()} has been called, so the default startup mode runs the catch-up on the thread of {@code start(id)}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedCatchUpRefusedByWithdrawalIsNotRecordedAsLiveTest {

    private static final String ID = "domainEventFeedCatchUpRefusedByWithdrawalIsNotRecordedAsLiveTest";

    @Test
    void a_catch_up_refused_by_the_withdrawal_of_the_registration_is_not_recorded_as_live_although_the_application_had_taken_the_feed_live() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(CatchingUpConfiguration.class)
                .run(context -> {
                    // Given
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    feed.liveFeedReady();

                    // When the application takes the feed live and the registration is withdrawn before the start asks for it
                    ApplicationTakesFeedLiveThenRegistrationIsWithdrawn.during(feed, ID, () -> sources.start(ID));

                    // Then
                    assertThat(status.of(ID)).as("status of a projection whose catch-up was refused by the withdrawal").isNotInstanceOf(Live.class);
                });
    }

    @Test
    void a_catch_up_that_nothing_withdraws_is_recorded_as_live() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(CatchingUpConfiguration.class)
                .run(context -> {
                    // Given
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    feed.liveFeedReady();

                    // When nothing withdraws the registration
                    sources.start(ID);

                    // Then
                    assertThat(status.of(ID)).as("status of a projection whose catch-up was admitted").isEqualTo(new Live(ID));
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class CatchingUpConfiguration {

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
                    return v1().withId(domainEvent.id()).withSource(URI.create("urn:test")).withType("TestEvent").build();
                }

                @Override
                public TestEvent toDomainEvent(CloudEvent cloudEvent) {
                    return new TestEvent(cloudEvent.getId());
                }

                @Override
                public String getCloudEventType(Class<? extends TestEvent> type) {
                    return type.getSimpleName();
                }
            };
        }

        @Bean
        ReadCountingReader reader() {
            return new ReadCountingReader();
        }

        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        CatchingUpProjection projection() {
            return new CatchingUpProjection();
        }
    }

    static class CatchingUpProjection {
        @Projection(id = ID, source = Source.PUSH, catchup = Catchup.FROM_EVENT_STORE)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
