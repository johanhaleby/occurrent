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

package org.occurrent.subscription.blocking.durable.catchup;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A subscription of a {@link CatchupSubscriptionModel} stays running and not paused while the wrapped model's
 * {@code subscribe(..)} has not yet registered it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class CatchupSubscriptionModelRunsWhileItHandsOverTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch mayReturn = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemory;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_whose_wrapped_subscribe_of_x_is_held() {
        inMemory = new InMemorySubscriptionModel();
        HookedSubscriptionModel live = new HookedSubscriptionModel(inMemory);
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
        live.beforeSubscribe = id -> {
            if (X.equals(id)) {
                entered.countDown();
                HookedSubscriptionModel.awaitLatch(mayReturn);
            }
        };
    }

    @AfterEach
    void shut_down() throws Exception {
        mayReturn.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_subscribe_is_running_and_not_paused_while_the_wrapped_model_has_not_registered_it() throws Exception {
        // When a subscribe's handover is held inside the wrapped subscribe
        Subscription subscription = model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
        });
        assertThat(entered.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("whether the handover entered the wrapped subscribe").isTrue();

        // Then it is running and not paused, both during the handover and after it
        assertThat(model.isRunning(X)).as("isRunning(x) while the wrapped subscribe is held").isTrue();
        assertThat(model.isPaused(X)).as("isPaused(x) while the wrapped subscribe is held").isFalse();

        mayReturn.countDown();
        assertThat(subscription.waitUntilStarted(WAIT)).as("whether x started once the wrapped subscribe was released").isTrue();

        assertThat(model.isRunning(X)).as("isRunning(x) after the handover").isTrue();
        assertThat(model.isPaused(X)).as("isPaused(x) after the handover").isFalse();
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
