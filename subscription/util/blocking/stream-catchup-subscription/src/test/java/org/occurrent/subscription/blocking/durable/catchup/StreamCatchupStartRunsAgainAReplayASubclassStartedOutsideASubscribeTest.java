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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A replay a subclass starts through the protected {@code startCatchupAsync(..)} outside a subscribe has no subscription
 * record. Parked by a stopped model, it is run again by a {@code start(true)}, as a parked replay of a subscribed one is,
 * and delivers the events it was to replay.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStartRunsAgainAReplayASubclassStartedOutsideASubscribeTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 10;
    private static final List<String> HISTORY = List.of("history-1", "history-2");

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final HookedSubscriptionModel wrapped = new HookedSubscriptionModel(inMemory);
    private final ModelWithAReplayOfItsOwn model = new ModelWithAReplayOfItsOwn(wrapped, new InMemoryEventStore(inMemory).withoutStreamPosition());
    private final List<String> delivered = new CopyOnWriteArrayList<>();

    @AfterEach
    void shut_down() throws Exception {
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_start_true_runs_again_a_replay_a_subclass_started_outside_a_subscribe_that_a_stopped_model_parked() throws Exception {
        // Given the model is stopped, and a subclass starts a replay of x outside a subscribe, which the stopped model parks
        model.stop();
        Future<Subscription> replay = model.replayOutsideASubscribe(X, delivered);
        assertThat(model.hasParkedReplay(X)).as("whether the stopped model parked the replay of x").isTrue();
        assertThat(delivered).as("the events the parked replay delivered").isEmpty();

        // When the model is started with its subscriptions resumed
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);

        // Then the replay has run again by the time the start returns, and delivered the events it was to replay
        assertThat(delivered).as("the events the replay delivered once the start that ran it again returned").containsExactlyElementsOf(HISTORY);
        assertThat(model.hasParkedReplay(X)).as("whether the replay of x is still parked once the start ran it again").isFalse();
        assertThat(replay).as("the replay the subclass started, run again by the start").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
    }

    // Starts a replay of its own through the protected startCatchupAsync, outside a subscribe, as a subclass may
    private static final class ModelWithAReplayOfItsOwn extends StreamCatchupSubscriptionModel {
        ModelWithAReplayOfItsOwn(HookedSubscriptionModel wrapped, InMemoryEventStore eventStore) {
            super(wrapped, eventStore, new CatchupSubscriptionModelConfig(100));
        }

        Future<Subscription> replayOutsideASubscribe(String subscriptionId, List<String> delivered) {
            return startCatchupAsync(subscriptionId, lastStored -> {
                delivered.addAll(HISTORY);
                return getWrappedSubscriptionModel().subscribe(subscriptionId, null, StartAt.now(), event -> delivered.add(event.getId()));
            }, false);
        }
    }
}
