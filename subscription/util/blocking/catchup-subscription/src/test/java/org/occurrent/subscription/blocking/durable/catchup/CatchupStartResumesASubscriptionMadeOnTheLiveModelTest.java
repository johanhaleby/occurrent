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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A subscription made on the live model itself, which the catch-up model never made and keeps no record of, and which
 * is paused there when the catch-up model is stopped. A {@code start(true)} of the catch-up model resumes it in the
 * live model, once, whether that start has no replay to run, so the live model's own {@code start(true)} resumes it, or
 * has one to run for a subscription made through the catch-up, so the start resumes each subscription the live model
 * holds paused itself. After it the subscription runs and gets each event written afterwards once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupStartResumesASubscriptionMadeOnTheLiveModelTest {

    private static final String DIRECT = "direct";
    private static final String CATCHUP = "catchup";
    private static final long BOUND_SECONDS = 20;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final HookedSubscriptionModel live = new ListingAndRepositionableHookedSubscriptionModel(inMemory);
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final List<String> deliveredToDirect = new CopyOnWriteArrayList<>();
    private SubscriptionModel model;

    @AfterEach
    void shut_down() throws Exception {
        CompletableFuture.runAsync(() -> {
            if (model != null) {
                model.shutdown();
            }
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_with_no_replay_to_run_resumes_a_subscription_made_on_the_live_model_through_the_live_models_own_start(String kind) {
        // Given a subscription made on the live model itself, paused there by a stop of the catch-up model, and no subscription made through the catch-up model
        createTheModel(kind);
        live.subscribe(DIRECT, null, StartAt.now(), event -> deliveredToDirect.add(event.getId()));
        model.stop();
        assertThat(live.isPaused(DIRECT)).as("whether the direct subscription is paused in the live model once the catch-up model is stopped").isTrue();
        int startsBefore = live.starts.get();

        // When the catch-up model is started with start(true)
        model.start(true);

        // Then the live model was started once, which resumed the subscription, so it was asked to resume it no other way, and the subscription gets what is written next once
        assertThat(live.starts.get() - startsBefore).as("the starts of the live model the start of the catch-up model made").isEqualTo(1);
        assertThat(live.resumed).as("the resumes the live model was asked for").isEmpty();
        assertThat(live.isRunning(DIRECT)).as("whether the direct subscription runs in the live model after the start").isTrue();
        assertThatTheDirectSubscriptionGetsWhatIsWrittenNextOnce();
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_with_a_replay_to_run_resumes_a_subscription_made_on_the_live_model_in_the_live_model_once(String kind) {
        // Given a subscription made through the catch-up model, with a catch-up position stored for it, and one made on the live model itself, both paused in the live model by a stop of the catch-up model
        createTheModel(kind);
        model.subscribe(CATCHUP, StartAtTime.beginningOfTime(), event -> {
        });
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(CATCHUP)).as("whether the catch-up subscription runs in the live model").isTrue());
        live.subscribe(DIRECT, null, StartAt.now(), event -> deliveredToDirect.add(event.getId()));
        model.stop();
        storage.save(CATCHUP, TimeBasedCheckpoint.beginningOfTime(), CheckpointWriteCondition.any());
        assertThat(live.isPaused(CATCHUP)).as("whether the catch-up subscription is paused in the live model once the catch-up model is stopped").isTrue();
        assertThat(live.isPaused(DIRECT)).as("whether the direct subscription is paused in the live model once the catch-up model is stopped").isTrue();

        // When the catch-up model is started with start(true)
        model.start(true);

        // Then the live model was asked to resume each subscription once, the replay's handover for the one made through the catch-up model, and the subscription made on the live model runs and gets what is written next once
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(CATCHUP)).as("whether the catch-up subscription runs in the live model after the start").isTrue());
        assertThat(live.resumed.stream().filter(CATCHUP::equals)).as("the resumes of the catch-up subscription the live model was asked for").hasSize(1);
        assertThat(live.resumed.stream().filter(DIRECT::equals)).as("the resumes of the direct subscription the live model was asked for").hasSize(1);
        assertThat(live.isRunning(DIRECT)).as("whether the direct subscription runs in the live model after the start").isTrue();
        assertThatTheDirectSubscriptionGetsWhatIsWrittenNextOnce();
    }

    private void assertThatTheDirectSubscriptionGetsWhatIsWrittenNextOnce() {
        String written = writeEvent();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToDirect).as("the events the direct subscription got").contains(written));
        assertThat(deliveredToDirect.stream().filter(written::equals)).as("the deliveries to the direct subscription of the event written after the start").hasSize(1);
    }

    private void createTheModel(String kind) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        model = kind.equals("stream") ? new StreamCatchupSubscriptionModel(live, eventStore, config) : new CatchupSubscriptionModel(live, eventStore, config);
    }

    private String writeEvent() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    // The catch-up model finds the subscriptions its live model holds paused when that lists them, and a replay that hands over opens its subscription through a repositioned resume
    private static final class ListingAndRepositionableHookedSubscriptionModel extends HookedSubscriptionModel implements IntrospectableSubscriptions, RepositionableSubscriptions {
        private final InMemorySubscriptionModel inMemory;

        ListingAndRepositionableHookedSubscriptionModel(InMemorySubscriptionModel inMemory) {
            super(inMemory);
            this.inMemory = inMemory;
        }

        @Override
        public Set<String> subscriptionIds() {
            return inMemory.subscriptionIds();
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
