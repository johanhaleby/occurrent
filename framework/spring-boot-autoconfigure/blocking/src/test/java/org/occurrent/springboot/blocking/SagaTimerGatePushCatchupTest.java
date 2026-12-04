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
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The saga timer gate over a {@code CatchupThenPushSubscriptionModel}. A catch-up whose replay failed keeps its
 * registration on the live feed to refuse every live event, so it reports running and no longer catching up, yet the
 * saga never applied the history.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class SagaTimerGatePushCatchupTest {

    private static final String SUBSCRIPTION_ID = "saga";

    @Test
    void timers_are_held_for_a_push_catch_up_whose_replay_failed() {
        // Given
        CatchupThenPushSubscriptionModel model = catchUpOverOneEvent();
        try {
            Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), failingHandler());

            // When
            assertThatThrownBy(() -> subscription.waitUntilStarted(Duration.ofSeconds(10))).as("the failed catch-up").isInstanceOf(RuntimeException.class);

            // Then
            assertThat(model.isRunning(SUBSCRIPTION_ID)).as("running, since the registration stays to refuse live events").isTrue();
            assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up").isFalse();
            assertThat(SagaAnnotationRegistrar.timersEnabledFor(model, SUBSCRIPTION_ID).getAsBoolean()).as("timers enabled").isFalse();
        } finally {
            model.shutdown();
        }
    }

    @Test
    void timers_are_enabled_for_a_push_catch_up_that_went_live() {
        // Given
        CatchupThenPushSubscriptionModel model = catchUpOverOneEvent();
        try {
            Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> {
            });

            // When
            assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).as("the catch-up went live").isTrue();

            // Then
            assertThat(SagaAnnotationRegistrar.timersEnabledFor(model, SUBSCRIPTION_ID).getAsBoolean()).as("timers enabled").isTrue();
        } finally {
            model.shutdown();
        }
    }

    private static CatchupThenPushSubscriptionModel catchUpOverOneEvent() {
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        return new CatchupThenPushSubscriptionModel(readerOf(event("1")), liveFeed, null);
    }

    private static Consumer<CloudEvent> failingHandler() {
        return e -> {
            throw new IllegalStateException("handler failed on " + e.getId());
        };
    }

    private static PositionOrderedReader readerOf(CloudEvent event) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.of(event);
            }

            @Override
            public long currentPosition() {
                return 1L;
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
