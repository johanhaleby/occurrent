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
import org.occurrent.dsl.projection.blocking.Projections;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.ReadCountingReader;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.TestEvent;
import org.occurrent.springboot.common.OccurrentProperties;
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
 * {@code close()} withdraws a feed from every catch-up only when the registrar registered a projection on it. A
 * {@code DomainEventFeed} the application keeps past the context is the application's own, so a context that never
 * put a projection on it must leave it replaying.
 * <p>
 * Three ways the registrar ends up without having registered on the feed. Under {@code occurrent.subscription.mode=manual}
 * the registration runs only inside {@code start(id)}, which nothing calls here. A feed that already has the
 * application's own projection refuses the registrar's, which fails the context's startup. And the same happens when
 * the application registered the very {@code MaterializedView} object the registrar resolves as its store. After the
 * context has closed, the application's projection on the feed applies the replayed history in all three.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedNotRegisteredByTheStarterIsNotWithdrawnOnCloseTest {

    @Test
    void a_feed_whose_manual_start_was_never_called_still_replays_for_the_application_after_the_context_closed() {
        // Given
        ReadCountingReader reader = new ReadCountingReader();
        DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter(), TestEvent::id);
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withBean(FeedHolder.class, () -> new FeedHolder(feed))
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(KeptFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(feed.hasProjection()).as("a projection registered on the feed by the starter before start(id)").isFalse();
                });
        assertThat(reader.reads.get()).as("reads of the event store while the context ran").isZero();
        Map<String, Integer> applicationView = new ConcurrentHashMap<>();

        // When the application puts its own projection on the feed after the context closed
        feed.register("application-projection", countingProjection(), ViewStateRepository.create(applicationView::get, applicationView::put));
        feed.liveFeedReady();
        feed.catchUpAll();

        // Then
        assertThat(applicationView).as("view of the application's projection after catchUpAll() on a feed the closed context never registered on")
                .containsEntry("k", 2);
    }

    @Test
    void a_feed_that_refused_the_registrars_projection_at_startup_still_replays_for_the_application_after_the_failed_context_closed() {
        // Given
        ReadCountingReader reader = new ReadCountingReader();
        DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter(), TestEvent::id);
        Map<String, Integer> applicationView = new ConcurrentHashMap<>();
        feed.register("application-projection", countingProjection(), ViewStateRepository.create(applicationView::get, applicationView::put));

        // When the registrar's registration is refused by the feed's own projection, which fails the startup
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(FeedHolder.class, () -> new FeedHolder(feed))
                .withUserConfiguration(KeptFeedConfiguration.class)
                .run(context -> assertThat(context).as("context whose registrar's projection the feed already refused").hasFailed());
        feed.liveFeedReady();
        feed.catchUpAll();

        // Then
        assertThat(applicationView).as("view of the application's own projection after catchUpAll() on a feed the failed context could not register on")
                .containsEntry("k", 2);
    }

    @Test
    void a_feed_that_refused_the_registrar_because_the_application_registered_the_same_view_still_replays_for_the_application_after_the_failed_context_closed() {
        // Given
        ReadCountingReader reader = new ReadCountingReader();
        DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter(), TestEvent::id);
        Map<String, Integer> applicationView = new ConcurrentHashMap<>();
        MaterializedView<TestEvent> view = Projections.materializedView(countingProjection(),
                ViewStateRepository.create(applicationView::get, applicationView::put), "application-projection");
        feed.register("application-projection", view, Filter.type("TestEvent"));

        // When the context resolves that same view as the registrar's store, so the feed refuses the registration
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(FeedHolder.class, () -> new FeedHolder(feed))
                .withBean(ViewHolder.class, () -> new ViewHolder(view))
                .withUserConfiguration(KeptFeedAndViewConfiguration.class)
                .run(context -> {
                    assertThat(context).as("context whose registrar's store is the view the application already registered").hasFailed();
                    assertThat(context.getStartupFailure()).as("startup failure of the context")
                            .hasStackTraceContaining("already feeds projection 'application-projection', so 'registrar-projection' was refused");
                });
        feed.liveFeedReady();
        feed.catchUpAll();

        // Then
        assertThat(applicationView).as("view of the application's own registration of the same view after catchUpAll() on a feed the failed context could not register on")
                .containsEntry("k", 2);
    }

    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> countingProjection() {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "k")
                .on(TestEvent.class, (state, event) -> state + 1)
                .build();
    }

    private static CloudEventConverter<TestEvent> converter() {
        return new CloudEventConverter<>() {
            @Override
            public CloudEvent toCloudEvent(TestEvent domainEvent) {
                return cloudEvent(domainEvent.id());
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

    private static CloudEvent cloudEvent(String id) {
        return v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record FeedHolder(DomainEventFeed<TestEvent> feed) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class KeptFeedConfiguration {

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
        }

        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return converter();
        }

        // The application owns the feed and keeps it past the context, so the context must not destroy it
        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> keptFeed(FeedHolder holder) {
            return holder.feed();
        }

        @Bean
        RegistrarProjection registrarProjection() {
            return new RegistrarProjection();
        }
    }

    record ViewHolder(MaterializedView<TestEvent> view) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class KeptFeedAndViewConfiguration {

        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return converter();
        }

        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> keptFeed(FeedHolder holder) {
            return holder.feed();
        }

        // The application registered this view on the feed itself, and it is the unique MaterializedView the registrar resolves
        @Bean(destroyMethod = "")
        MaterializedView<TestEvent> keptView(ViewHolder holder) {
            return holder.view();
        }

        @Bean
        RegistrarProjection registrarProjection() {
            return new RegistrarProjection();
        }
    }

    static class RegistrarProjection {
        @Projection(id = "registrar-projection", source = Source.PUSH, catchup = Catchup.FROM_EVENT_STORE)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingProjection();
        }
    }
}
