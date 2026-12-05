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
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code stop()} made while the {@link CatchupListener} of x runs lists no replay of x, and the replay owes that
 * stop's park. A {@code relaunchParkedReplays()} made while the model is still stopped runs nothing again, so it must
 * not end that park either, and a {@code start(false)} after it leaves the replay of x parked until a resume of x.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupRelaunchWhileStoppedKeepsAReplayAStopMissedParkedTest {

    private static final String X = "x";
    private static final Duration LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER = Duration.ofSeconds(2);

    private final CountDownLatch inTheListener = new CountDownLatch(1);
    private final CountDownLatch releaseTheListener = new CountDownLatch(1);
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_listener_for_x_holds_the_replay_of_x_as_it_starts() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));

        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                inTheListener.countDown();
                awaitLatch(releaseTheListener);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheListener.countDown();
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model"));
        try {
            shutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs is left on its daemon thread, the assertions of the test have already reported it
        }
    }

    @Test
    void start_false_does_not_run_a_replay_a_stop_missed_when_parked_replays_were_relaunched_while_the_model_was_stopped() throws Exception {
        // Given a history for x, and a replay of x held in its listener
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<Void> subscribe = subscribeXWithTheListenerHolding();

        // When a stop returns while the listener is held, the parked replays are relaunched on the stopped model,
        // start(false) follows, and the listener returns
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(onAnotherThread("relaunch-on-the-stopped-model", model::relaunchParkedReplays)).as("the relaunch made while the model was stopped").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(onAnotherThread("start-false-of-the-model", () -> model.start(false))).as("the start(false) made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay of x stays parked and delivers nothing
        assertThatXStaysParkedAndDeliversNothing();

        // And a resume of x delivers the whole history
        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its own resume").containsExactlyElementsOf(idsOf(history)));
    }

    private CompletableFuture<Void> subscribeXWithTheListenerHolding() throws InterruptedException {
        CompletableFuture<Void> subscribe = onAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId())));
        assertThat(inTheListener.await(10, TimeUnit.SECONDS)).as("whether the listener of x was told that the replay starts and holds it").isTrue();
        return subscribe;
    }

    // A replay that parks stays put, and one that was let through delivers within the time given, so either is seen
    private void assertThatXStaysParkedAndDeliversNothing() {
        eventually(10, () -> assertThat(model.hasParkedReplay(X) || !idsDeliveredToX.isEmpty()).as("whether the replay of x parked or ran").isTrue());
        try {
            await().during(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(idsDeliveredToX).as("the events x delivered though no start(true), resume or relaunch on a started model ran its replay").isEmpty();
                assertThat(model.hasParkedReplay(X)).as("whether the replay of x is parked").isTrue();
            });
        } catch (ConditionTimeoutException e) {
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private List<CloudEvent> writeEvents(int count) {
        List<CloudEvent> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            events.add(event);
        }
        return events;
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static void eventually(long seconds, Runnable assertion) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).untilAsserted(assertion::run);
        } catch (ConditionTimeoutException e) {
            // Awaitility wraps the last failed assertion, which is the one to report
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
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
