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

package org.occurrent.subscription.inmemory;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.StartWithoutResumingSubscriptions;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class InMemorySubscriptionModelStartWithoutResumingTest {

    private final InMemorySubscriptionModel model = new InMemorySubscriptionModel();

    @AfterEach
    void shut_down() {
        model.shutdown();
    }

    @Test
    void start_false_starts_a_stopped_model_and_leaves_a_paused_subscription_paused() {
        // Given a paused subscription and a running one, in a stopped model
        model.subscribe("paused", null, StartAt.now(), event -> {
        });
        model.pauseSubscription("paused");
        model.subscribe("running", null, StartAt.now(), event -> {
        });
        model.stop();

        // When the model is started with start(false)
        StartWithoutResumingSubscriptions withoutResuming = StartWithoutResumingSubscriptions.findIn(model).orElseThrow();
        model.start(false);

        // Then the model runs, and both subscriptions stay paused
        assertThat(withoutResuming.isRunning()).as("whether the model runs after start(false)").isTrue();
        assertThat(model.isPaused("paused")).as("whether the subscription paused before the stop stays paused").isTrue();
        assertThat(model.isPaused("running")).as("whether the subscription the stop paused stays paused").isTrue();
    }
}
