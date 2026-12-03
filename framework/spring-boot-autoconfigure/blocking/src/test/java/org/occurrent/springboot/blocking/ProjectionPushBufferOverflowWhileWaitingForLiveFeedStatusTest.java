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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.cloudEvent;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.countingInto;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * A push projection whose catch-up runs in the background behind a push model nothing has called {@code liveFeedReady()}
 * on, and whose live buffer then fills up while the catch-up waits. The catch-up fails without having replayed anything,
 * so the status the registrar's watcher reports has to be {@code Failed}, never {@code CatchingUp} or {@code Live}.
 * <p>
 * The registrar builds the catch-up with the default buffer cap, so the buffer is filled to that cap.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class ProjectionPushBufferOverflowWhileWaitingForLiveFeedStatusTest {

    private static final String ID = "push-overflowing";

    @Test
    void a_background_catch_up_whose_live_buffer_fills_up_while_it_waits_for_the_live_feed_is_reported_as_failed() {
        try (ConfigurableApplicationContext context = started(SupportConfiguration.class, UnreadyPushModelConfiguration.class, StatusConfiguration.class, ProjectionConfiguration.class)) {
            PushSubscriptionModel pushModel = context.getBean(PushSubscriptionModel.class);
            PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
            assertThat(status.of(ID)).as("status before anything was buffered").isNotInstanceOf(PushCatchupStatus.Failed.class).isNotInstanceOf(PushCatchupStatus.Live.class);

            // When
            Throwable overflow = null;
            for (int i = 0; i <= CatchupThenLiveOptions.DEFAULT_MAX_BUFFERED_EVENTS && overflow == null; i++) {
                int number = i;
                overflow = catchThrowable(() -> pushModel.accept(cloudEvent("live-" + number)));
            }

            // Then
            assertThat(overflow).as("what accept(..) threw for the event that found the buffer full").isNotNull().hasMessageContaining("buffer overflowed");
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(status.of(ID)).as("status after the buffer overflowed").isInstanceOf(PushCatchupStatus.Failed.class));
            assertThat(status.isCaughtUp(ID)).as("caught up").isFalse();
            @SuppressWarnings("unchecked")
            ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
            assertThat(views.findById("k")).as("state, which nothing was replayed into").isEmpty();
        }
    }

    // Stands for a source built after the refresh, so nothing calls liveFeedReady() while the context refreshes
    @Configuration(proxyBeanMethods = false)
    static class UnreadyPushModelConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class StatusConfiguration {
        @Bean
        PushCatchupStatusImpl pushCatchupStatus() {
            return new PushCatchupStatusImpl();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ProjectionConfiguration {
        @Bean
        OverflowingProjection overflowingProjection() {
            return new OverflowingProjection();
        }
    }

    static class OverflowingProjection {
        @Projection(id = ID, source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }
}
