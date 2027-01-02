package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * {@code start(true)} reads the registrations and the stored checkpoints before its turn. When another thread cancels
 * an id, subscribes it again and stops the model while the start reads, the start comes last and runs the new
 * subscription.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleSubscribeWhileAStartReadsTest {

    private static final String B = "b";
    private static final String READ_HELD = "z";
    private static final String CANCEL_FAILED = "The cancel failed on purpose";
    private static final Duration BOUND = Duration.ofSeconds(5);

    /** What the start finds under the id b as it reads */
    enum Read {
        /** Nothing but a cancel under way */
        A_CANCEL_OF_AN_UNKNOWN_ID,
        A_PARKED_REPLAY,
        PAUSED_IN_THE_LIVE_MODEL
    }

    /** What state the new subscription of b is in after the stop */
    enum Stopped {
        WITH_A_PARKED_REPLAY,
        PAUSED_IN_THE_LIVE_MODEL
    }

    /** How a caller resumes the subscription that was made paused under the id b while the start reads */
    enum Resumed {
        BY_ID,
        AT_A_POSITION,
        BY_ID_AFTER_A_CANCEL_THAT_THREW
    }

    private final StorageThatHoldsARead storage = new StorageThatHoldsARead();
    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"));
    private final CountDownLatch cancelEntered = new CountDownLatch(1);
    private final CountDownLatch cancelReleased = new CountDownLatch(1);
    private @Nullable SubscriptionModel model;

    static Stream<Arguments> reads() {
        return Stream.of(true, false).flatMap(composite -> Arrays.stream(Read.values())
                .flatMap(read -> Arrays.stream(Stopped.values()).map(stopped -> Arguments.of(composite, read, stopped))));
    }

    static Stream<Arguments> resumes() {
        // A replay that never went live isn't resumed at a position, and a cancel that throws drops it
        return Stream.of(true, false).flatMap(composite -> Stream.concat(Stream.of(Arguments.of(composite, true, Resumed.BY_ID)),
                Arrays.stream(Resumed.values()).map(resumed -> Arguments.of(composite, false, resumed))));
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        cancelReleased.countDown();
        storage.released.countDown();
        if (model != null) {
            async("shutdown-of-the-model", model::shutdown).get(30, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest(name = "composite={0}, the start reads {1}, and b is stopped {2}")
    @MethodSource("reads")
    void a_subscription_made_and_stopped_while_a_start_reads_runs_once_the_start_returned(boolean composite, Read read, Stopped stopped) throws Exception {
        // Given a start that waits for the checkpoint of a paused subscription, so it has read the registrations and not had its turn
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        SubscriptionModel model = composite ? new CatchupSubscriptionModel(live, history, config) : new StreamCatchupSubscriptionModel(live, history, config);
        this.model = model;
        model.subscribe(READ_HELD, StartAt.now(), event -> {
        });
        model.pauseSubscription(READ_HELD);
        CompletableFuture<Void> cancel = givenTheStartReads(model, read);
        CompletableFuture<Void> start = async("start-of-the-model", () -> model.start(true));
        assertThat(storage.entered.await(BOUND.toSeconds(), TimeUnit.SECONDS)).as("whether the start read the checkpoint of " + READ_HELD).isTrue();

        // When b is cancelled and subscribed and the model is stopped before the start gets its turn
        cancelReleased.countDown();
        if (cancel == null) {
            model.cancelSubscription(B);
        } else {
            cancel.get(BOUND.toSeconds(), TimeUnit.SECONDS);
        }
        List<String> delivered = new CopyOnWriteArrayList<>();
        if (stopped == Stopped.WITH_A_PARKED_REPLAY) {
            model.stop();
            model.subscribe(B, StartAtTime.beginningOfTime(), event -> delivered.add(event.getId()));
        } else {
            if (!model.isRunning()) {
                model.start(false);
            }
            model.subscribe(B, StartAt.now(), event -> delivered.add(event.getId()));
            model.stop();
        }
        assertThat(model.isPaused(B)).as("whether b is paused before the start gets its turn").isTrue();
        assertThat(start.isDone()).as("whether the start returned before its read answered").isFalse();
        storage.released.countDown();
        start.get(BOUND.toSeconds(), TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(model.isRunning()).as("whether the model runs once the start returned").isTrue(),
                () -> assertThat(model.isPaused(B)).as("whether b is paused once the start returned").isFalse(),
                () -> await().atMost(BOUND).untilAsserted(() -> assertThat(model.isRunning(B)).as("whether b runs once the start returned").isTrue()));
        live.publish(cloudEvent("live"));
        assertThat(delivered).as("what b was delivered").containsExactlyElementsOf(stopped == Stopped.WITH_A_PARKED_REPLAY ? List.of("1", "live") : List.of("live"));
    }

    @ParameterizedTest(name = "composite={0}, b needs a catch-up={1}, and b is resumed {2}")
    @MethodSource("resumes")
    void a_subscription_made_paused_and_resumed_and_stopped_while_a_start_reads_runs_once_the_start_returned(boolean composite, boolean needsACatchup, Resumed resumed) throws Exception {
        // Given a start that has read the registrations and not had its turn
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        SubscriptionModel model = composite ? new CatchupSubscriptionModel(live, history, config) : new StreamCatchupSubscriptionModel(live, history, config);
        this.model = model;
        model.subscribe(READ_HELD, StartAt.now(), event -> {
        });
        model.pauseSubscription(READ_HELD);
        CompletableFuture<Void> start = async("start-of-the-model", () -> model.start(true));
        assertThat(storage.entered.await(BOUND.toSeconds(), TimeUnit.SECONDS)).as("whether the start read the checkpoint of " + READ_HELD).isTrue();

        // When b is made paused and resumed, and the model is stopped, before the start gets its turn
        List<String> delivered = new CopyOnWriteArrayList<>();
        model.subscribePaused(B, null, needsACatchup ? StartAtTime.beginningOfTime() : StartAt.now(), event -> delivered.add(event.getId()));
        switch (resumed) {
            case BY_ID -> model.resumeSubscription(B);
            case AT_A_POSITION -> ((RepositionableSubscriptions) model).resumeSubscription(B, StartAt.now());
            case BY_ID_AFTER_A_CANCEL_THAT_THREW -> {
                live.beforeCancel = id -> {
                    throw new IllegalStateException(CANCEL_FAILED);
                };
                assertThatThrownBy(() -> model.cancelSubscription(B)).as("what the cancel of b threw").hasMessage(CANCEL_FAILED);
                live.beforeCancel = id -> {
                };
                model.resumeSubscription(B);
            }
        }
        await().atMost(BOUND).untilAsserted(() -> assertThat(live.isRunning(B)).as("whether the live model runs b once it was resumed").isTrue());
        model.stop();
        assertThat(model.isPaused(B)).as("whether b is paused before the start gets its turn").isTrue();
        assertThat(start.isDone()).as("whether the start returned before its read answered").isFalse();
        storage.released.countDown();
        start.get(BOUND.toSeconds(), TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(model.isRunning()).as("whether the model runs once the start returned").isTrue(),
                () -> assertThat(model.isPaused(B)).as("whether b is paused once the start returned").isFalse(),
                () -> await().atMost(BOUND).untilAsserted(() -> assertThat(model.isRunning(B)).as("whether b runs once the start returned").isTrue()));
        live.publish(cloudEvent("live"));
        assertThat(delivered).as("what b was delivered").endsWith("live").doesNotHaveDuplicates();
    }

    // Returns the cancel still under way, or null when none is
    private @Nullable CompletableFuture<Void> givenTheStartReads(SubscriptionModel model, Read read) throws Exception {
        switch (read) {
            case A_CANCEL_OF_AN_UNKNOWN_ID -> {
                live.beforeCancel = id -> {
                    cancelEntered.countDown();
                    awaitLatch(cancelReleased);
                };
                CompletableFuture<Void> cancel = async("cancel-of-b", () -> model.cancelSubscription(B));
                assertThat(cancelEntered.await(BOUND.toSeconds(), TimeUnit.SECONDS)).as("whether the cancel of b reached the live model").isTrue();
                return cancel;
            }
            case A_PARKED_REPLAY -> {
                model.stop();
                model.subscribe(B, StartAtTime.beginningOfTime(), event -> {
                });
            }
            case PAUSED_IN_THE_LIVE_MODEL -> {
                model.subscribe(B, StartAt.now(), event -> {
                });
                model.pauseSubscription(B);
            }
        }
        return null;
    }

    private static CompletableFuture<Void> async(String name, Runnable call) {
        Executor daemon = runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
        return CompletableFuture.runAsync(call, daemon);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(BOUND.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class StorageThatHoldsARead extends InMemoryCheckpointStorage {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (subscriptionId.equals(READ_HELD)) {
                entered.countDown();
                awaitLatch(released);
            }
            return super.read(subscriptionId);
        }
    }
}
