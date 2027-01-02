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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A live model that throws each time it is asked whether one subscription is paused keeps no other subscription from
 * being resumed by {@code start(true)}, which throws that failure once it has resumed the others.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleStartWhenTheStatusOfOneSubscriptionFailsTest {

    private static final List<String> HEALTHY = List.of("a", "b", "y", "z");
    private static final List<String> FAULTY = List.of("faulty-1", "faulty-2");

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"));
    private final Map<String, List<String>> delivered = new ConcurrentHashMap<>();
    private SubscriptionModel model;

    @AfterEach
    void shut_down() {
        live.beforeIsPaused = id -> {
        };
        model.shutdown();
    }

    @ParameterizedTest(name = "composite={0}")
    @ValueSource(booleans = {true, false})
    void a_start_resumes_every_other_paused_subscription_and_then_throws_what_the_status_of_the_faulty_ones_threw(boolean composite) {
        // Given paused subscriptions in a stopped model, and a live model that fails to say whether two of them are paused
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100);
        model = composite ? new CatchupSubscriptionModel(live, history, config) : new StreamCatchupSubscriptionModel(live, history, config);
        Stream.concat(HEALTHY.stream(), FAULTY.stream()).forEach(id -> {
            List<String> ids = new CopyOnWriteArrayList<>();
            delivered.put(id, ids);
            model.subscribe(id, StartAt.now(), event -> ids.add(event.getId()));
        });
        model.stop();
        live.beforeIsPaused = id -> {
            if (FAULTY.contains(id)) {
                throw new IllegalStateException(id);
            }
        };

        // When
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then
        live.publish(cloudEvent("live"));
        assertAll(
                () -> assertThat(live.isRunning()).as("whether the live model runs").isTrue(),
                () -> assertThat(HEALTHY).as("the other subscriptions").allSatisfy(id -> {
                    assertThat(live.isRunning(id)).as("whether " + id + " runs").isTrue();
                    assertThat(delivered.get(id)).as("what " + id + " was delivered").containsExactly("live");
                }),
                () -> assertThat(FAULTY).as("the faulty subscriptions").allSatisfy(id -> assertThat(live.isRunning(id)).as("whether " + id + " runs").isFalse()),
                () -> assertThat(thrown).as("what the start threw").isInstanceOf(IllegalStateException.class),
                () -> assertThat(Stream.concat(Stream.of(thrown), Stream.of(thrown.getSuppressed())).map(Throwable::getMessage)).as("the failures the start reported").containsExactlyInAnyOrderElementsOf(FAULTY));

        // And a later start resumes the faulty ones once the live model answers for them
        live.beforeIsPaused = id -> {
        };
        model.start(true);
        assertThat(FAULTY).allSatisfy(id -> assertThat(model.isRunning(id)).as("whether " + id + " runs").isTrue());
    }
}
