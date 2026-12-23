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

package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.scheduler.VirtualTimeScheduler;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.InstanceOfAssertFactories.THROWABLE;
import static org.awaitility.Awaitility.await;

/**
 * A running {@link InMemoryEventStore} whose write path feeds {@link PushSubscriptionModel#accept(Iterable)}, with a
 * live buffer of one event. A write the buffer has no room for is kept by the store and nobody offers it again, so the
 * subscription has to stop delivering and leave no catch-up marker behind, which makes a replacement replay it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelBufferOverflowTest {

    private static final String ID = "proj";
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Runnable NOTHING = () -> {
    };

    private final PushSubscriptionModel feed = new PushSubscriptionModel();
    private final InMemoryEventStore store = new InMemoryEventStore(events -> feed.accept(events).block());
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    // Writes that wait for their delivery run here, so the test thread can write while they wait
    private final ExecutorService writers = Executors.newFixedThreadPool(2);

    @AfterEach
    void stop_the_writers() {
        writers.shutdownNow();
    }

    @Test
    void a_live_write_the_buffer_has_no_room_for_stops_the_subscription_from_delivering_later_writes() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        overflowWhileLive(delivered);

        Throwable later = catchThrowable(() -> write("later"));

        assertThat(later).as("a write after the refused one").isInstanceOf(IllegalStateException.class);
        assertThat(delivered).as("events the subscription delivered").containsExactly("h1", "slow");
    }

    @Test
    void a_live_write_the_buffer_has_no_room_for_deletes_the_catch_up_marker_so_a_new_subscription_replays_it() {
        CatchupThenPushSubscriptionModel model = overflowWhileLive(new CopyOnWriteArrayList<>());

        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker before any cancel").isNull());

        model.cancelSubscription(ID);
        List<String> replayed = new CopyOnWriteArrayList<>();
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(replayed)).waitUntilStarted().block(WAIT);
        assertThat(replayed).as("events the new subscription delivered").containsExactly("h1", "slow", "refused");
    }

    @Test
    void a_write_the_buffer_has_no_room_for_during_the_replay_stops_the_subscription_from_delivering_later_writes() {
        a_write_the_buffer_has_no_room_for_before_live_stops_later_writes(Hold.HISTORY_REPLAY);
    }

    @Test
    void a_write_the_buffer_has_no_room_for_during_the_replay_leaves_no_catch_up_marker_so_a_new_subscription_replays_it() {
        a_write_the_buffer_has_no_room_for_before_live_leaves_no_marker(Hold.HISTORY_REPLAY);
    }

    @Test
    void the_write_taken_in_before_the_one_the_buffer_has_no_room_for_during_the_replay_returns_with_the_overflow_as_its_error() {
        the_write_taken_in_before_the_refused_one_returns_with_the_overflow_as_its_error(Hold.HISTORY_REPLAY);
    }

    @Test
    void the_write_taken_in_before_the_one_the_buffer_has_no_room_for_before_the_head_is_read_returns_with_the_overflow_as_its_error() {
        the_write_taken_in_before_the_refused_one_returns_with_the_overflow_as_its_error(Hold.HEAD_READ);
    }

    // The catch-up it waited for ends without going live, so it is refused rather than left waiting
    private void the_write_taken_in_before_the_refused_one_returns_with_the_overflow_as_its_error(Hold hold) {
        CompletableFuture<Void> admitted = overflowBeforeLive(hold, new CopyOnWriteArrayList<>()).admitted();

        assertThat(admitted).as("the write taken in before the refused one").failsWithin(WAIT)
                .withThrowableThat().withStackTraceContaining("buffer overflowed");
    }

    @Test
    void a_write_the_buffer_has_no_room_for_before_the_head_is_read_stops_the_subscription_from_delivering_later_writes() {
        a_write_the_buffer_has_no_room_for_before_live_stops_later_writes(Hold.HEAD_READ);
    }

    @Test
    void a_write_the_buffer_has_no_room_for_before_the_head_is_read_leaves_no_catch_up_marker_so_a_new_subscription_replays_it() {
        a_write_the_buffer_has_no_room_for_before_live_leaves_no_marker(Hold.HEAD_READ);
    }

    @Test
    void a_write_from_the_handler_the_live_buffer_has_no_room_for_stops_the_subscription_from_delivering_later_writes() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<Throwable> fedFailures = new CopyOnWriteArrayList<>();
        write("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store, NOTHING, NOTHING), feed, marker, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), event -> Mono.fromRunnable(() -> {
            delivered.add(event.getId());
            if (event.getId().equals("trigger")) {
                // Swallowed, so only the refusal of the fed write can stop the subscription
                Throwable fed = catchThrowable(() -> write("fed"));
                if (fed != null) {
                    fedFailures.add(fed);
                }
            }
        })).waitUntilStarted().block(WAIT);
        catchThrowable(() -> write("trigger"));
        assertThat(fedFailures).as("refusal of the write the handler made").singleElement()
                .asInstanceOf(THROWABLE).hasMessageContaining("buffer overflowed");
        assertThat(idsInStore()).as("events the store kept").contains("fed");

        Throwable later = catchThrowable(() -> write("later"));

        assertThat(later).as("a write after the refused one").isInstanceOf(IllegalStateException.class);
        assertThat(delivered).as("events the subscription delivered").containsExactly("h1", "trigger");
    }

    // The broker path can redeliver, so a full buffer refuses only that event
    @Test
    void accept_or_defer_the_live_buffer_has_no_room_for_leaves_the_subscription_delivering_and_its_marker_stored() {
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store, NOTHING, NOTHING), feed, marker, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), holdingOn("slow", slowEntered, releaseSlow, delivered)).waitUntilStarted().block(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).isNotNull());
        CompletableFuture<RoutingOutcome> slow = CompletableFuture.supplyAsync(() -> feed.acceptOrDefer(cloudEvent("slow")).block(WAIT), writers);
        awaitLatch(slowEntered);
        assertThat(feed.acceptOrDefer(cloudEvent("overflow")).block(WAIT)).isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        releaseSlow.countDown();
        assertThat(slow.join()).isEqualTo(RoutingOutcome.DELIVERED);

        RoutingOutcome later = feed.acceptOrDefer(cloudEvent("later")).block(WAIT);

        assertThat(later).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(delivered).containsExactly("slow", "later");
        assertThat(marker.read(ID).block()).as("catch-up marker").isNotNull();
    }

    /** Retrying a failed delete keeps the catch-up marker that a new subscription stored under the same id. */
    @Test
    void a_retry_of_a_failed_marker_delete_leaves_the_marker_a_new_subscription_stored_under_the_same_id() {
        // The retry is delayed on the parallel scheduler, so this clock holds it until the new subscription has its marker
        VirtualTimeScheduler retryClock = VirtualTimeScheduler.create();
        Schedulers.setFactory(new Schedulers.Factory() {
            @Override
            public Scheduler newParallel(int parallelism, ThreadFactory threadFactory) {
                return retryClock;
            }
        });
        try {
            MarkerWhoseFirstDeleteFails storage = new MarkerWhoseFirstDeleteFails(marker);
            CatchupThenPushSubscriptionModel model = overflowWhileLive(storage, new CopyOnWriteArrayList<>());
            await().atMost(WAIT).untilAsserted(() -> assertThat(storage.deletes).as("deletes of the catch-up marker").hasValue(1));
            model.cancelSubscription(ID);
            model.subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(new CopyOnWriteArrayList<>())).waitUntilStarted().block(WAIT);
            Checkpoint newMarker = marker.read(ID).block();
            assertThat(newMarker).as("catch-up marker of the new subscription").isNotNull();

            retryClock.advanceTimeBy(Duration.ofSeconds(1));

            assertThat(marker.read(ID).block()).as("catch-up marker of the new subscription after the retry").isEqualTo(newMarker);
        } finally {
            Schedulers.resetFactory();
        }
    }

    /** A new subscription whose marker save is stored and then fails deletes that marker, after two failed marker deletes. */
    @Test
    void a_failed_new_subscription_deletes_the_marker_its_failing_save_stored_after_two_failed_marker_deletes() {
        MarkerWhoseFirstTwoDeletesFail storage = new MarkerWhoseFirstTwoDeletesFail(marker);
        write("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store, NOTHING, NOTHING), feed, storage, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(new CopyOnWriteArrayList<>())).waitUntilStarted().block(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker of the first subscription").isNotNull());
        assertThat(catchThrowable(() -> model.cancelSubscription(ID).block(WAIT))).as("the cancel whose marker delete fails").hasStackTraceContaining("The marker store is unavailable");
        storage.savesFailAfterStoring = true;

        Subscription replacement = model.subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(new CopyOnWriteArrayList<>()));
        Throwable failure = catchThrowable(() -> replacement.waitUntilStarted().block(WAIT));

        assertThat(failure).as("start of the new subscription").hasStackTraceContaining("The marker was stored but the save failed");
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker after the new subscription failed").isNull());
    }

    private void a_write_the_buffer_has_no_room_for_before_live_stops_later_writes(Hold hold) {
        List<String> delivered = new CopyOnWriteArrayList<>();
        String refused = overflowBeforeLive(hold, delivered).refused();

        Throwable later = catchThrowable(() -> write("later"));

        assertThat(later).as("a write after the refused one").isInstanceOf(IllegalStateException.class);
        assertThat(delivered).as("events the subscription delivered").doesNotContain(refused, "later");
    }

    private void a_write_the_buffer_has_no_room_for_before_live_leaves_no_marker(Hold hold) {
        BeforeLive overflow = overflowBeforeLive(hold, new CopyOnWriteArrayList<>());

        assertThat(marker.read(ID).block()).as("catch-up marker once the catch-up has ended").isNull();

        overflow.model().cancelSubscription(ID);
        List<String> replayed = new CopyOnWriteArrayList<>();
        overflow.model().subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(replayed)).waitUntilStarted().block(WAIT);
        assertThat(replayed).as("events the new subscription delivered").contains(overflow.refused()).containsExactlyElementsOf(idsInStore());
    }

    // Live with h1 delivered and the marker written, then "refused" is written while the handler holds "slow", the one
    // event the buffer has room for. Returns once "slow" is delivered.
    private CatchupThenPushSubscriptionModel overflowWhileLive(List<String> delivered) {
        return overflowWhileLive(marker, delivered);
    }

    private CatchupThenPushSubscriptionModel overflowWhileLive(CheckpointStorage markerStorage, List<String> delivered) {
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        write("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store, NOTHING, NOTHING), feed, markerStorage, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), holdingOn("slow", slowEntered, releaseSlow, delivered)).waitUntilStarted().block(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker once live").isNotNull());
        CompletableFuture<Void> slow = writeAsync("slow");
        awaitLatch(slowEntered);

        Throwable overflow = catchThrowable(() -> write("refused"));

        assertThat(overflow).as("the write the buffer has no room for").isInstanceOf(IllegalStateException.class).hasMessageContaining("buffer overflowed");
        assertThat(idsInStore()).as("events the store kept").contains("refused");
        releaseSlow.countDown();
        await().atMost(WAIT).until(slow::isDone);
        return model;
    }

    // h1 is in the store, and the catch-up is held at the given point while two writes race for the one place in the
    // buffer. Either may win, the other is refused. Returns once the catch-up has ended, without waiting for the write
    // that won.
    private BeforeLive overflowBeforeLive(Hold hold, List<String> delivered) {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Runnable holdHere = () -> {
            held.countDown();
            awaitLatch(release);
        };
        write("h1");
        PositionOrderedReader reader = hold == Hold.HEAD_READ ? readerOf(store, holdHere, NOTHING) : readerOf(store, NOTHING, NOTHING);
        Function<CloudEvent, Mono<Void>> action = hold == Hold.HEAD_READ ? recordInto(delivered) : holdingOn("h1", held, release, delivered);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, marker, bufferOfOne());
        Subscription subscription = model.subscribe(ID, null, StartAt.subscriptionModelDefault(), action);
        awaitLatch(held);
        CompletableFuture<Void> w1 = writeAsync("w1");
        CompletableFuture<Void> w2 = writeAsync("w2");
        // The write that won can be refused too once the catch-up ends, with the overflow as the cause of its refusal,
        // so the one refused for the overflow itself is preferred and either will do when both name it only as a cause
        await().atMost(WAIT).until(() -> overflowIn(w1) || overflowIn(w2));
        boolean firstRefused = refusedForOverflow(w1) || !refusedForOverflow(w2) && overflowIn(w1);
        CompletableFuture<Void> admitted = firstRefused ? w2 : w1;

        Throwable overflow = catchThrowable((firstRefused ? w1 : w2)::join);

        assertThat(overflow).as("the write the buffer has no room for").hasCauseInstanceOf(IllegalStateException.class).hasStackTraceContaining("buffer overflowed");
        release.countDown();
        catchThrowable(() -> subscription.waitUntilStarted().block(WAIT));
        return new BeforeLive(model, firstRefused ? "w1" : "w2", admitted);
    }

    private record BeforeLive(CatchupThenPushSubscriptionModel model, String refused, CompletableFuture<Void> admitted) {
    }

    // HEAD_READ holds the reader before it reads the head, HISTORY_REPLAY holds the handler on h1 once the history is read
    private enum Hold {HEAD_READ, HISTORY_REPLAY}

    private static CatchupThenLiveOptions bufferOfOne() {
        return new CatchupThenLiveOptions(CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE, 1);
    }

    private void write(String id) {
        store.write("stream", List.of(cloudEvent(id)));
    }

    private static boolean refusedForOverflow(CompletableFuture<Void> write) {
        if (!write.isCompletedExceptionally()) {
            return false;
        }
        Throwable refusal = catchThrowable(write::join).getCause();
        return refusal != null && String.valueOf(refusal.getMessage()).contains("buffer overflowed");
    }

    private static boolean overflowIn(CompletableFuture<Void> write) {
        if (!write.isCompletedExceptionally()) {
            return false;
        }
        for (Throwable cause = catchThrowable(write::join); cause != null; cause = cause.getCause()) {
            if (String.valueOf(cause.getMessage()).contains("buffer overflowed")) {
                return true;
            }
        }
        return false;
    }

    private CompletableFuture<Void> writeAsync(String id) {
        return CompletableFuture.runAsync(() -> write(id), writers);
    }

    private List<String> idsInStore() {
        return store.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()).map(CloudEvent::getId).toList();
    }

    // Reads the store itself, running beforeHead before the head is read and beforeReplay before the history is
    private static PositionOrderedReader readerOf(InMemoryEventStore store, Runnable beforeHead, Runnable beforeReplay) {
        return new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Flux.defer(() -> {
                    beforeReplay.run();
                    return Flux.fromStream(store.readInPositionOrder(filter, range));
                });
            }

            @Override
            public Mono<Long> currentPosition() {
                return Mono.fromCallable(() -> {
                    beforeHead.run();
                    return store.currentPosition();
                });
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    private static Function<CloudEvent, Mono<Void>> holdingOn(String heldId, CountDownLatch entered, CountDownLatch release, List<String> delivered) {
        return event -> Mono.fromRunnable(() -> {
            if (event.getId().equals(heldId)) {
                entered.countDown();
                awaitLatch(release);
            }
            delivered.add(event.getId());
        });
    }

    private static Function<CloudEvent, Mono<Void>> recordInto(List<String> delivered) {
        return event -> Mono.fromRunnable(() -> delivered.add(event.getId()));
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Happened")
                .build();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Timed out waiting for the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the latch", e);
        }
    }

    private static final class MarkerWhoseFirstDeleteFails implements CheckpointStorage {
        private final CheckpointStorage backing;
        private final AtomicInteger deletes = new AtomicInteger();

        private MarkerWhoseFirstDeleteFails(CheckpointStorage backing) {
            this.backing = backing;
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return backing.read(subscriptionId);
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
            return backing.save(subscriptionId, checkpoint, writeCondition);
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return backing.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return Mono.defer(() -> deletes.incrementAndGet() == 1
                    ? Mono.error(new RuntimeException("The marker store is unavailable"))
                    : backing.delete(subscriptionId));
        }
    }

    // The first two deletes fail, and once savesFailAfterStoring is set a save stores the marker and then errors
    private static final class MarkerWhoseFirstTwoDeletesFail implements CheckpointStorage {
        private final CheckpointStorage backing;
        private final AtomicInteger deletes = new AtomicInteger();
        private volatile boolean savesFailAfterStoring;

        private MarkerWhoseFirstTwoDeletesFail(CheckpointStorage backing) {
            this.backing = backing;
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return backing.read(subscriptionId);
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
            Mono<Checkpoint> saved = backing.save(subscriptionId, checkpoint, writeCondition);
            return savesFailAfterStoring
                    ? saved.then(Mono.error(new RuntimeException("The marker was stored but the save failed")))
                    : saved;
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return backing.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return Mono.defer(() -> deletes.incrementAndGet() <= 2
                    ? Mono.error(new RuntimeException("The marker store is unavailable"))
                    : backing.delete(subscriptionId));
        }
    }
}
