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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.StartupMode;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.SourceStartupFixture.Application;
import org.occurrent.springboot.blocking.SourceStartupFixture.Feed;
import org.occurrent.springboot.blocking.SourceStartupFixture.RecordingSupportConfiguration;
import org.occurrent.springboot.blocking.SourceStartupFixture.StandInSource;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.blocking.SourceStartupFixture.TIMEOUT;
import static org.occurrent.springboot.blocking.SourceStartupFixture.reader;
import static org.occurrent.springboot.blocking.SourceStartupFixture.views;

/**
 * What the registrar does with a push projection when no source has accepted its ready by the time the start runs, on a
 * {@code PushSubscriptionModel} and on a {@code DomainEventFeed}. The catch-up replays nothing before the ready is
 * accepted, so a start that waits for it would wait for a source nothing has built yet.
 * <p>
 * The sources are stand-ins that accept their ready the way the RabbitMQ and Kafka sources do, see
 * {@link SourceStartupFixture}. Container-free.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class ProjectionStartBeforeAnySourceIsBuiltTest {

    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_waiting_start_falls_back_to_the_background_with_one_warning_when_the_only_source_is_built_by_an_ApplicationRunner_and_the_catch_up_completes_after_the_runner(Feed feed) throws Exception {
        CountDownLatch runnerStarted = new CountDownLatch(1);
        CountDownLatch warningRead = new CountDownLatch(1);
        try (StartupWarnings warnings = StartupWarnings.capture();
             Application application = new Application(List.of(RecordingSupportConfiguration.class, feed.configuration), context -> {
                 context.registerBean(feed.projection(StartupMode.DEFAULT));
                 context.registerBean("sourceRunner", ApplicationRunner.class, () -> args -> {
                     runnerStarted.countDown();
                     assertThat(warningRead.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the test read the warning").isTrue();
                     new StandInSource("A", feed.liveFeedReady(context));
                 });
             })) {
            Future<ConfigurableApplicationContext> run = application.start();
            try {
                // The runner runs once the context is refreshed, which is after the registrar decided how to start
                assertThat(runnerStarted.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the runner started").isTrue();

                assertThat(warnings.messages()).singleElement().asString().contains("'" + feed.projectionId + "'", "liveFeedReady()");
                assertThat(reader(application.context()).reads).as("reads of the store before any source was built").hasValue(0);
                assertThat(views(application.context()).findById("k")).as("state before the runner built its source").isEmpty();
            } finally {
                warningRead.countDown();
            }

            // When
            ConfigurableApplicationContext context = run.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(views(context).findById("k")).as("state after the runner built its source").contains(1));
            assertThat(warnings.messages()).as("warnings once the catch-up completed").hasSize(1);
        }
    }

    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_background_projection_with_no_source_ready_starts_without_the_registrars_warning_and_catches_up_once_a_ready_is_accepted(Feed feed) throws Exception {
        try (StartupWarnings warnings = StartupWarnings.capture();
             Application application = new Application(List.of(RecordingSupportConfiguration.class, feed.configuration), context -> context.registerBean(feed.projection(StartupMode.BACKGROUND)))) {
            ConfigurableApplicationContext context = application.start().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // The registrar has decided how to start once the context has started
            assertThat(warnings.messages()).as("warnings once the context has started").isEmpty();
            assertThat(reader(context).reads).as("reads of the store before any source was built").hasValue(0);
            assertThat(views(context).findById("k")).as("state before any source was built").isEmpty();

            // When
            new StandInSource("A", feed.liveFeedReady(context));

            // Then
            assertThat(reader(context).firstRead.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("catch-up read the store").isTrue();
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(views(context).findById("k")).as("state after the ready").contains(1));
        }
    }
}
