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
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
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
 * {@link PushSubscriptionModel} with a live buffer of one event, fed in two ways. An {@link InMemoryEventStore} listener
 * that blocks on {@link PushSubscriptionModel#accept(Iterable)} is called for one commit at a time, so in these scenarios
 * it cannot fill the buffer. A source whose deliveries overlap, as several consumers of a broker do, can. An event the
 * buffer has no room for is kept by the store and nobody offers it again, so the subscription has to stop delivering and
 * leave no catch-up marker behind, which makes a replacement replay it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelBufferOverflowTest {

    private static final String ID = "proj";
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Runnable NOTHING = () -> {
    };

    private final PushSubscriptionModel feed = ReadyFeeds.pushModel();
    // Has no listener, the test feeds the model itself
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    // Calls that wait for their delivery run here, so the test thread can go on while they wait
    private final ExecutorService writers = Executors.newFixedThreadPool(2);
    private final Map<String, Thread> writerThreads = new ConcurrentHashMap<>();
    private final Map<String, Thread> listenerThreads = new ConcurrentHashMap<>();
    private final List<String> listenerCalls = new CopyOnWriteArrayList<>();
    private final InMemoryEventStore listenedStore = new InMemoryEventStore(this::feedFromTheStoreListener);

    @AfterEach
    void stop_the_writers() {
        writers.shutdownNow();
    }

    @Test
    void a_live_event_fed_that_the_buffer_has_no_room_for_stops_the_subscription_from_delivering_later_events() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        overflowWhileLive(delivered);

        Throwable later = catchThrowable(() -> feedAsAnOverlappingConsumer("later"));

        assertThat(later).as("a write after the refused one").isInstanceOf(IllegalStateException.class);
        assertThat(delivered).as("events the subscription delivered").containsExactly("h1", "slow");
    }

    @Test
    void a_live_event_fed_that_the_buffer_has_no_room_for_deletes_the_catch_up_marker_so_a_new_subscription_replays_it() {
        CatchupThenPushSubscriptionModel model = overflowWhileLive(new CopyOnWriteArrayList<>());

        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker before any cancel").isNull());

        model.cancelSubscription(ID);
        List<String> replayed = new CopyOnWriteArrayList<>();
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(replayed)).waitUntilStarted().block(WAIT);
        assertThat(replayed).as("events the new subscription delivered").containsExactly("h1", "slow", "refused");
    }

    @Test
    void an_event_fed_during_the_replay_that_the_buffer_has_no_room_for_stops_the_subscription_from_delivering_later_events() {
        an_event_the_buffer_has_no_room_for_before_live_stops_later_events(Hold.HISTORY_REPLAY);
    }

    @Test
    void an_event_fed_during_the_replay_that_the_buffer_has_no_room_for_leaves_no_catch_up_marker_so_a_new_subscription_replays_it() {
        an_event_the_buffer_has_no_room_for_before_live_leaves_no_marker(Hold.HISTORY_REPLAY);
    }

    @Test
    void the_feed_taken_in_before_the_one_the_buffer_has_no_room_for_during_the_replay_returns_with_the_overflow_as_its_error() {
        the_feed_taken_in_before_the_refused_one_returns_with_the_overflow_as_its_error(Hold.HISTORY_REPLAY);
    }

    @Test
    void the_feed_taken_in_before_the_one_the_buffer_has_no_room_for_before_the_head_is_read_returns_with_the_overflow_as_its_error() {
        the_feed_taken_in_before_the_refused_one_returns_with_the_overflow_as_its_error(Hold.HEAD_READ);
    }

    // The catch-up it waited for ends without going live, so it is refused rather than left waiting
    private void the_feed_taken_in_before_the_refused_one_returns_with_the_overflow_as_its_error(Hold hold) {
        CompletableFuture<Void> admitted = overflowBeforeLive(hold, new CopyOnWriteArrayList<>()).admitted();

        assertThat(admitted).as("the write taken in before the refused one").failsWithin(WAIT)
                .withThrowableThat().withStackTraceContaining("buffer overflowed");
    }

    @Test
    void an_event_fed_before_the_head_is_read_that_the_buffer_has_no_room_for_stops_the_subscription_from_delivering_later_events() {
        an_event_the_buffer_has_no_room_for_before_live_stops_later_events(Hold.HEAD_READ);
    }

    @Test
    void an_event_fed_before_the_head_is_read_that_the_buffer_has_no_room_for_leaves_no_catch_up_marker_so_a_new_subscription_replays_it() {
        an_event_the_buffer_has_no_room_for_before_live_leaves_no_marker(Hold.HEAD_READ);
    }

    @Test
    void an_event_fed_from_the_handler_that_the_live_buffer_has_no_room_for_stops_the_subscription_from_delivering_later_events() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<Throwable> fedFailures = new CopyOnWriteArrayList<>();
        feedAsAnOverlappingConsumer("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store, NOTHING, NOTHING), feed, marker, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), event -> Mono.fromRunnable(() -> {
            delivered.add(event.getId());
            if (event.getId().equals("trigger")) {
                // Swallowed, so only the refusal of the fed event can stop the subscription
                Throwable fed = catchThrowable(() -> feedAsAnOverlappingConsumer("fed"));
                if (fed != null) {
                    fedFailures.add(fed);
                }
            }
        })).waitUntilStarted().block(WAIT);
        catchThrowable(() -> feedAsAnOverlappingConsumer("trigger"));
        assertThat(fedFailures).as("refusal of the write the handler made").singleElement()
                .asInstanceOf(THROWABLE).hasMessageContaining("buffer overflowed");
        assertThat(idsInStore()).as("events the store kept").contains("fed");

        Throwable later = catchThrowable(() -> feedAsAnOverlappingConsumer("later"));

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
        feedAsAnOverlappingConsumer("h1");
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

    @Test
    void a_write_while_the_handler_holds_a_live_event_is_delivered_after_it_on_the_first_writers_thread_when_the_store_listener_feeds_the_model() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        writeThroughTheStoreListener("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(listenedStore, NOTHING, NOTHING), feed, marker, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), holdingOn("slow", slowEntered, releaseSlow, delivered)).waitUntilStarted().block(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker once live").isNotNull());
        CompletableFuture<Void> slow = writeThroughTheStoreListenerAsync("slow");
        awaitLatch(slowEntered);

        Throwable refusal = catchThrowable(() -> writeThroughTheStoreListener("refused"));

        assertThat(refusal).as("a write while the handler holds \"slow\"").isNull();
        assertThat(listenerThreads).as("listener calls made while the call for \"slow\" is running").doesNotContainKey("refused");
        releaseSlow.countDown();
        assertThat(slow).as("the write of \"slow\"").succeedsWithin(WAIT);
        assertThat(writerThreads.get("refused")).as("thread that wrote \"refused\"").isNotSameAs(writerThreads.get("slow"));
        assertThat(listenerThreads.get("refused")).as("thread of the listener call for \"refused\"").isSameAs(writerThreads.get("slow"));
        assertThat(delivered).as("events the subscription delivered").containsExactly("h1", "slow", "refused");
        writeThroughTheStoreListener("later");
        assertThat(delivered).as("events the subscription delivered").containsExactly("h1", "slow", "refused", "later");
        assertThat(marker.read(ID).block()).as("catch-up marker").isNotNull();
    }

    @Test
    void concurrent_writes_before_the_head_is_read_are_fed_one_at_a_time_and_both_delivered_when_the_store_listener_feeds_the_model() {
        concurrent_writes_before_live_are_fed_one_at_a_time_and_both_delivered(Hold.HEAD_READ);
    }

    @Test
    void concurrent_writes_during_the_replay_are_fed_one_at_a_time_and_both_delivered_when_the_store_listener_feeds_the_model() {
        concurrent_writes_before_live_are_fed_one_at_a_time_and_both_delivered(Hold.HISTORY_REPLAY);
    }

    @Test
    void a_write_from_the_handler_is_fed_after_the_triggering_event_and_delivered_when_the_store_listener_feeds_the_model() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<Throwable> fedFailures = new CopyOnWriteArrayList<>();
        writeThroughTheStoreListener("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(listenedStore, NOTHING, NOTHING), feed, marker, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), event -> Mono.fromRunnable(() -> {
            delivered.add(event.getId());
            if (event.getId().equals("trigger")) {
                Throwable fed = catchThrowable(() -> writeThroughTheStoreListener("fed"));
                if (fed != null) {
                    fedFailures.add(fed);
                }
            }
        })).waitUntilStarted().block(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker once live").isNotNull());

        writeThroughTheStoreListener("trigger");

        assertThat(fedFailures).as("failures of the write the handler made").isEmpty();
        assertThat(listenerCalls).as("listener calls in order")
                .containsExactly("called h1", "returned h1", "called trigger", "returned trigger", "called fed", "returned fed");
        assertThat(listenerThreads.get("fed")).as("thread of the listener call for \"fed\"").isSameAs(writerThreads.get("trigger"));
        assertThat(delivered).as("events the subscription delivered").containsExactly("h1", "trigger", "fed");
        assertThat(marker.read(ID).block()).as("catch-up marker").isNotNull();
    }

    // The store calls its listener one commit at a time, so the writer that finds a call running returns at once and the
    // other writer's thread makes both calls
    private void concurrent_writes_before_live_are_fed_one_at_a_time_and_both_delivered(Hold hold) {
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Runnable holdHere = () -> {
            held.countDown();
            awaitLatch(release);
        };
        writeThroughTheStoreListener("h1");
        PositionOrderedReader reader = hold == Hold.HEAD_READ ? readerOf(listenedStore, holdHere, NOTHING) : readerOf(listenedStore, NOTHING, NOTHING);
        Function<CloudEvent, Mono<Void>> action = hold == Hold.HEAD_READ ? recordInto(delivered) : holdingOn("h1", held, release, delivered);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, marker, bufferOfOne());
        Subscription subscription = model.subscribe(ID, null, StartAt.subscriptionModelDefault(), action);
        awaitLatch(held);
        CompletableFuture<Void> w1 = writeThroughTheStoreListenerAsync("w1");
        CompletableFuture<Void> w2 = writeThroughTheStoreListenerAsync("w2");

        await().atMost(WAIT).until(() -> w1.isDone() || w2.isDone());
        boolean w1Returned = w1.isDone();
        CompletableFuture<Void> returned = w1Returned ? w1 : w2;
        CompletableFuture<Void> feeding = w1Returned ? w2 : w1;
        String returnedId = w1Returned ? "w1" : "w2";
        String feedingId = w1Returned ? "w2" : "w1";

        assertThat(returned).as("the write that found a listener call running").isCompletedWithValue(null);
        assertThat(feeding).as("the write making the listener calls, while the catch-up is held").isNotDone();
        release.countDown();
        subscription.waitUntilStarted().block(WAIT);
        assertThat(feeding).as("the write making the listener calls").succeedsWithin(WAIT);
        assertThat(writerThreads.get(returnedId)).as("thread of the write that returned").isNotSameAs(writerThreads.get(feedingId));
        assertThat(listenerThreads.get(returnedId)).as("thread of the listener call for the write that returned").isSameAs(writerThreads.get(feedingId));
        assertThat(listenerThreads.get(feedingId)).as("thread of the listener call for the other write").isSameAs(writerThreads.get(feedingId));
        await().atMost(WAIT).untilAsserted(() -> assertThat(delivered).as("events the subscription delivered").containsExactlyElementsOf(idsIn(listenedStore)));
        assertThat(idsIn(listenedStore)).as("events the store kept").containsExactlyInAnyOrder("h1", "w1", "w2");
    }

    private void an_event_the_buffer_has_no_room_for_before_live_stops_later_events(Hold hold) {
        List<String> delivered = new CopyOnWriteArrayList<>();
        String refused = overflowBeforeLive(hold, delivered).refused();

        Throwable later = catchThrowable(() -> feedAsAnOverlappingConsumer("later"));

        assertThat(later).as("a write after the refused one").isInstanceOf(IllegalStateException.class);
        assertThat(delivered).as("events the subscription delivered").doesNotContain(refused, "later");
    }

    private void an_event_the_buffer_has_no_room_for_before_live_leaves_no_marker(Hold hold) {
        BeforeLive overflow = overflowBeforeLive(hold, new CopyOnWriteArrayList<>());

        assertThat(marker.read(ID).block()).as("catch-up marker once the catch-up has ended").isNull();

        overflow.model().cancelSubscription(ID);
        List<String> replayed = new CopyOnWriteArrayList<>();
        overflow.model().subscribe(ID, null, StartAt.subscriptionModelDefault(), recordInto(replayed)).waitUntilStarted().block(WAIT);
        assertThat(replayed).as("events the new subscription delivered").contains(overflow.refused()).containsExactlyElementsOf(idsInStore());
    }

    // Live with h1 delivered and the marker written, then "refused" is fed while the handler holds "slow", the one
    // event the buffer has room for. Returns once "slow" is delivered.
    private CatchupThenPushSubscriptionModel overflowWhileLive(List<String> delivered) {
        return overflowWhileLive(marker, delivered);
    }

    private CatchupThenPushSubscriptionModel overflowWhileLive(CheckpointStorage markerStorage, List<String> delivered) {
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        feedAsAnOverlappingConsumer("h1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store, NOTHING, NOTHING), feed, markerStorage, bufferOfOne());
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), holdingOn("slow", slowEntered, releaseSlow, delivered)).waitUntilStarted().block(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(marker.read(ID).block()).as("catch-up marker once live").isNotNull());
        CompletableFuture<Void> slow = feedAsAnOverlappingConsumerAsync("slow");
        awaitLatch(slowEntered);

        Throwable overflow = catchThrowable(() -> feedAsAnOverlappingConsumer("refused"));

        assertThat(overflow).as("the write the buffer has no room for").isInstanceOf(IllegalStateException.class).hasMessageContaining("buffer overflowed");
        assertThat(idsInStore()).as("events the store kept").contains("refused");
        releaseSlow.countDown();
        await().atMost(WAIT).until(slow::isDone);
        return model;
    }

    // h1 is in the store, and the catch-up is held at the given point while two consumers race for the one place in the
    // buffer. Either may win, the other is refused. Returns once the catch-up has ended, without waiting for the feed
    // that won.
    private BeforeLive overflowBeforeLive(Hold hold, List<String> delivered) {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Runnable holdHere = () -> {
            held.countDown();
            awaitLatch(release);
        };
        feedAsAnOverlappingConsumer("h1");
        PositionOrderedReader reader = hold == Hold.HEAD_READ ? readerOf(store, holdHere, NOTHING) : readerOf(store, NOTHING, NOTHING);
        Function<CloudEvent, Mono<Void>> action = hold == Hold.HEAD_READ ? recordInto(delivered) : holdingOn("h1", held, release, delivered);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, marker, bufferOfOne());
        Subscription subscription = model.subscribe(ID, null, StartAt.subscriptionModelDefault(), action);
        awaitLatch(held);
        CompletableFuture<Void> w1 = feedAsAnOverlappingConsumerAsync("w1");
        CompletableFuture<Void> w2 = feedAsAnOverlappingConsumerAsync("w2");
        // The feed that won can be refused too once the catch-up ends, with the overflow as the cause of its refusal,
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

    // Stores the event, then feeds it on the caller's own thread, so two callers feed the model at once
    private void feedAsAnOverlappingConsumer(String id) {
        store.write("stream", List.of(cloudEvent(id)));
        CloudEvent stored = store.readInPositionOrder(Filter.id(id), PositionRange.fromBeginning()).findFirst().orElseThrow();
        feed.accept(List.of(stored)).block();
    }

    private void writeThroughTheStoreListener(String id) {
        writerThreads.put(id, Thread.currentThread());
        listenedStore.write("stream", List.of(cloudEvent(id)));
    }

    private CompletableFuture<Void> writeThroughTheStoreListenerAsync(String id) {
        return CompletableFuture.runAsync(() -> writeThroughTheStoreListener(id), writers);
    }

    private void feedFromTheStoreListener(List<CloudEvent> events) {
        events.forEach(event -> {
            listenerThreads.put(event.getId(), Thread.currentThread());
            listenerCalls.add("called " + event.getId());
        });
        try {
            feed.accept(events).block();
        } finally {
            events.forEach(event -> listenerCalls.add("returned " + event.getId()));
        }
    }

    private static List<String> idsIn(InMemoryEventStore eventStore) {
        return eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()).map(CloudEvent::getId).toList();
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

    private CompletableFuture<Void> feedAsAnOverlappingConsumerAsync(String id) {
        return CompletableFuture.runAsync(() -> feedAsAnOverlappingConsumer(id), writers);
    }

    private List<String> idsInStore() {
        return idsIn(store);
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
