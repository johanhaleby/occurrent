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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A {@code start(true)} on a stopped model lists what the live delegate holds paused, starts the live delegate with start(false)
 * and resumes what it owes after its turn. A subscribe on another thread doesn't wait for the turn, so it can reach the
 * stopped live delegate between the listing and the live start, and the in-memory model holds it paused, so the start must
 * resume it all the same. A {@code stopReplay()} leaves the live delegate running, so a later start that throws, from
 * its listing or from its live start that ran before and still runs after, must leave the replay stop as it was and a
 * historical subscription made after it must replay nothing.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupSubscriptionModelStartRaceAndFailedStartTest {

    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel wrapped;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;
    private final List<String> deliveredToTheNewSubscription = new CopyOnWriteArrayList<>();
    private final List<String> deliveredToTheLateSubscription = new CopyOnWriteArrayList<>();
    private final List<String> deliveredToTheParkedSubscription = new CopyOnWriteArrayList<>();
    private final List<String> deliveredToTheHeldSubscription = new CopyOnWriteArrayList<>();

    @BeforeEach
    void create_a_model_over_a_wrapped_model() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(wrapped, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    // Set when threads of a test are left deadlocked, whose model lock a shutdown would wait for forever
    private volatile boolean leftDeadlocked;

    @AfterEach
    void shut_down() {
        try {
            if (!leftDeadlocked) {
                model.shutdown();
            }
        } finally {
            inMemory.shutdown();
        }
    }

    @Test
    @Timeout(40)
    void a_live_subscribe_on_another_thread_that_reaches_the_stopped_wrapped_model_between_the_listing_and_the_live_start_gets_the_events_written_once_the_start_returns() throws Exception {
        // Given
        model.stop();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped before the start").containsOnly(true);
        CountDownLatch subscribeMayRun = new CountDownLatch(1);
        CountDownLatch subscribeReturned = new CountDownLatch(1);
        AtomicReference<@Nullable Throwable> subscribeThrew = new AtomicReference<>();
        Thread subscriber = new Thread(() -> {
            try {
                HookedSubscriptionModel.awaitLatch(subscribeMayRun);
                model.subscribe("new", null, StartAt.now(), event -> deliveredToTheNewSubscription.add(event.getId()));
            } catch (Throwable e) {
                subscribeThrew.set(e);
            } finally {
                subscribeReturned.countDown();
            }
        }, "subscribe-during-a-start");
        subscriber.setDaemon(true);
        subscriber.start();
        // The live delegate is started after the start listed what is held paused, so the subscribe falls between the two
        wrapped.beforeStart = () -> {
            subscribeMayRun.countDown();
            HookedSubscriptionModel.awaitLatch(subscribeReturned);
        };

        // When
        model.start(true);

        // Then
        assertThat(subscribeThrew.get()).as("what the subscribe made while the start was between its listing and its live start threw").isNull();
        assertThat(subscribeReturned.getCount()).as("whether the subscribe returned before the start did").isZero();
        String written = write();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToTheNewSubscription).as("the events the subscription made during the start got once the start returned").containsExactly(written));
    }

    @Test
    @Timeout(40)
    void a_start_whose_listing_of_the_paused_subscriptions_throws_after_a_stop_replay_leaves_the_replay_stopped_so_a_historical_subscription_replays_nothing() {
        // Given
        model.subscribe("existing", null, StartAt.now(), event -> {
        });
        write();
        stopTheReplayOfEachChild();
        wrapped.beforeIsPaused = id -> {
            throw new IllegalStateException("isPaused refused");
        };

        // When
        assertThatThrownBy(() -> model.start(true)).as("what the start threw when its listing of the paused subscriptions threw").hasMessageContaining("isPaused refused");

        // Then
        wrapped.beforeIsPaused = id -> {
        };
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> deliveredToTheLateSubscription.add(event.getId()));
        assertThatTheHistoricalSubscriptionGetsNothing();
    }

    @Test
    @Timeout(40)
    void a_start_whose_live_start_throws_while_it_ran_before_and_still_runs_after_a_stop_replay_leaves_the_replay_stopped_so_a_historical_subscription_replays_nothing() {
        // Given
        model.subscribe("existing", null, StartAt.now(), event -> {
        });
        write();
        stopTheReplayOfEachChild();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs before the start, which a stopReplay() leaves running").isTrue();
        wrapped.beforeStart = () -> {
            throw new IllegalStateException("live start refused");
        };

        // When
        assertThatThrownBy(() -> model.start(true)).as("what the start threw when its live start threw").hasMessageContaining("live start refused");

        // Then
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start threw").isTrue();
        wrapped.beforeStart = () -> {
        };
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> deliveredToTheLateSubscription.add(event.getId()));
        assertThatTheHistoricalSubscriptionGetsNothing();
    }

    @Test
    @Timeout(40)
    void a_dynamic_start_at_of_a_subscribe_made_on_the_wrapped_model_that_stops_the_replay_while_a_start_waits_for_the_live_start_lets_both_return() throws Exception {
        // Given
        CountDownLatch startAtAsked = new CountDownLatch(1);
        CountDownLatch liveStartEntered = new CountDownLatch(1);
        CountDownLatch bothReturned = new CountDownLatch(2);
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        wrapped.beforeStart = liveStartEntered::countDown;
        runOnADaemonThread("subscribe-on-the-wrapped-model", thrown, bothReturned, () -> inMemory.subscribe("direct", null, StartAt.dynamic(() -> {
            startAtAsked.countDown();
            HookedSubscriptionModel.awaitLatch(liveStartEntered);
            stopTheReplayOfEachChild();
            return StartAt.now();
        }), event -> {
        }));
        HookedSubscriptionModel.awaitLatch(startAtAsked);

        // When
        runOnADaemonThread("start-while-the-start-at-is-asked", thrown, bothReturned, () -> model.start(false));

        // Then
        boolean returned = bothReturned.await(10, TimeUnit.SECONDS);
        leftDeadlocked = !returned;
        assertThat(returned).as("whether the subscribe and the start both returned").isTrue();
        assertThat(thrown).as("what the subscribe and the start threw").isEmpty();
    }

    @Test
    @Timeout(40)
    void a_start_whose_live_start_throws_after_a_stop_replay_while_a_resume_of_the_wrapped_model_returns_leaves_the_replay_stopped_so_a_historical_subscription_replays_nothing() {
        // Given
        model.subscribe("existing", null, StartAt.now(), event -> {
        });
        write();
        stopTheReplayOfEachChild();
        CountDownLatch resumeInTheWrappedModel = new CountDownLatch(1);
        CountDownLatch resumeMayGoOn = new CountDownLatch(1);
        CountDownLatch resumeReturned = new CountDownLatch(1);
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        wrapped.beforeResume = () -> {
            resumeInTheWrappedModel.countDown();
            HookedSubscriptionModel.awaitLatch(resumeMayGoOn);
            // Paused only now, so the resume of the wrapped model returns and counts as one
            inMemory.pauseSubscription("existing");
        };
        runOnADaemonThread("resume-during-the-start", thrown, resumeReturned, () -> model.resumeSubscription("existing"));
        HookedSubscriptionModel.awaitLatch(resumeInTheWrappedModel);
        // The resume returns after the start began and before the start undoes it
        wrapped.beforeStart = () -> {
            resumeMayGoOn.countDown();
            HookedSubscriptionModel.awaitLatch(resumeReturned);
            throw new IllegalStateException("live start refused");
        };

        // When
        assertThatThrownBy(() -> model.start(true)).as("what the start threw when its live start threw").hasMessageContaining("live start refused");

        // Then
        assertThat(thrown).as("what the resume made during the start threw").isEmpty();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start threw").isTrue();
        wrapped.beforeStart = () -> {
        };
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> deliveredToTheLateSubscription.add(event.getId()));
        assertThatTheHistoricalSubscriptionGetsNothing();
    }

    @Test
    @Timeout(40)
    void a_start_whose_live_start_throws_after_a_resume_made_directly_on_the_wrapped_model_leaves_a_stop_as_it_was_so_nothing_is_replayed_or_resumed() throws Exception {
        assertThatAFailedLiveStartDuringADirectResumeChangesNothing(model::stop);
    }

    @Test
    @Timeout(40)
    void a_start_whose_live_start_throws_after_a_resume_made_directly_on_the_wrapped_model_leaves_a_stop_replay_as_it_was_so_nothing_is_replayed_or_resumed() throws Exception {
        // The wrapped model is stopped directly, since a stopReplay() leaves it running and the resume would not change what the start reads
        assertThatAFailedLiveStartDuringADirectResumeChangesNothing(() -> {
            inMemory.stop();
            stopTheReplayOfEachChild();
        });
    }

    private static void runOnADaemonThread(String name, List<Throwable> thrown, CountDownLatch returned, Runnable call) {
        Thread thread = new Thread(() -> {
            try {
                call.run();
            } catch (Throwable e) {
                thrown.add(e);
            } finally {
                returned.countDown();
            }
        }, name);
        thread.setDaemon(true);
        thread.start();
    }

    // A resume made directly on the wrapped model while its start waits makes it read as running, though the start then throws
    private void assertThatAFailedLiveStartDuringADirectResumeChangesNothing(Runnable stopTheModel) throws Exception {
        // Given
        write();
        model.subscribe("held", null, StartAt.now(), event -> deliveredToTheHeldSubscription.add(event.getId()));
        wrapped.subscribe("direct", null, StartAt.now(), event -> {
        });
        stopTheModel.run();
        model.subscribe("parked", null, StartAtTime.beginningOfTime(), event -> deliveredToTheParkedSubscription.add(event.getId()));
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs before the start").isFalse();
        assertThat(wrapped.isPaused("direct")).as("whether the subscription made directly on the wrapped model is paused before the start").isTrue();
        assertThat(model.isPaused("held")).as("whether the subscription held paused is paused before the start").isTrue();
        CountDownLatch liveStartEntered = new CountDownLatch(1);
        CountDownLatch liveStartMayFail = new CountDownLatch(1);
        CountDownLatch startReturned = new CountDownLatch(1);
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        wrapped.beforeStart = () -> {
            liveStartEntered.countDown();
            HookedSubscriptionModel.awaitLatch(liveStartMayFail);
            throw new IllegalStateException("live start refused");
        };
        runOnADaemonThread("start-whose-live-start-throws", thrown, startReturned, () -> model.start(true));
        HookedSubscriptionModel.awaitLatch(liveStartEntered);

        // When
        wrapped.resumeSubscription("direct");
        liveStartMayFail.countDown();

        // Then
        boolean returned = startReturned.await(10, TimeUnit.SECONDS);
        leftDeadlocked = !returned;
        assertThat(returned).as("whether the start returned").isTrue();
        assertThat(thrown).as("what the start threw when its live start threw").singleElement().satisfies(e -> assertThat(e).isInstanceOf(IllegalStateException.class).hasMessageContaining("live start refused"));
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs because of the direct resume once the start threw").isTrue();
        wrapped.beforeStart = () -> {
        };
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> deliveredToTheLateSubscription.add(event.getId()));
        write();
        await().during(Duration.ofSeconds(1)).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(deliveredToTheParkedSubscription).as("the events the subscription whose replay was parked got once the start threw").isEmpty();
            assertThat(deliveredToTheLateSubscription).as("the events the historical subscription made after the start threw got").isEmpty();
            assertThat(deliveredToTheHeldSubscription).as("the events the subscription held paused got once the start threw").isEmpty();
            assertThat(model.isPaused("held")).as("whether the subscription held paused is still paused once the start threw").isTrue();
        });
    }

    private void assertThatTheHistoricalSubscriptionGetsNothing() {
        await().during(Duration.ofSeconds(1)).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToTheLateSubscription).as("the events the historical subscription got while the replay is stopped").isEmpty());
    }

    // The children are private, and a stopReplay() is made on each, as the dispatcher's stop() does without stopping the live delegate
    private void stopTheReplayOfEachChild() {
        children().forEach(AbstractCatchupSubscriptionModel::stopReplay);
    }

    private List<Boolean> stoppedOfEachChild() {
        return children().map(child -> child.stopped).toList();
    }

    private Stream<AbstractCatchupSubscriptionModel> children() {
        return Stream.of("streamCatchupSubscriptionModel", "agnosticCatchupSubscriptionModel").map(name -> {
            try {
                Field field = CatchupSubscriptionModel.class.getDeclaredField(name);
                field.setAccessible(true);
                return (AbstractCatchupSubscriptionModel) field.get(model);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }
}
