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
package org.occurrent.dsl.projection.blocking;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.HandoverMessages;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class CrossFeedActivationTest {
    private static final Duration WAIT = Duration.ofSeconds(3);

    record Event(String id) {}

    private final CloudEventConverter<Event> converter = new JacksonCloudEventConverter.Builder<Event>(
            new ObjectMapper(), URI.create("urn:occurrent:test")).idMapper(Event::id).build();
    private final ExecutorService executor = Executors.newCachedThreadPool(
            Thread.ofPlatform().daemon().name("cross-feed-test-", 0).factory());

    @AfterEach
    void stopWorkers() {
        executor.shutdownNow();
    }

    @Test
    void two_live_folds_can_catch_up_each_others_feed() {
        CountDownLatch folding = new CountDownLatch(2);
        CountDownLatch requestsReturned = new CountDownLatch(2);
        CountDownLatch finishFolds = new CountDownLatch(1);
        Marker markerA = new Marker();
        Marker markerB = new Marker();
        List<String> appliedA = new CopyOnWriteArrayList<>();
        List<String> appliedB = new CopyOnWriteArrayList<>();
        AtomicReference<CatchupProjectionFeed<Event>> feedB = new AtomicReference<>();
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> {
            appliedA.add(event.id());
            if (event.id().equals("live-a")) {
                requestDuringFold(feedB.get()::catchUp, folding, requestsReturned, finishFolds);
            }
        }, markerA, Event::id);
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> {
            appliedB.add(event.id());
            if (event.id().equals("live-b")) {
                requestDuringFold(a::catchUp, folding, requestsReturned, finishFolds);
            }
        }, markerB, Event::id);
        feedB.set(b);
        a.goLive();
        b.goLive();

        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("live-a")));
        Future<?> liveB = executor.submit(() -> b.acceptAndWait(new Event("live-b")));
        try {
            reached(requestsReturned, "both catchUp calls returned inside live folds");
            assertThat(markerA.lookups).hasValue(0);
            assertThat(markerB.lookups).hasValue(0);
            assertThat(a.isReadyForLiveDelivery()).isTrue();
            assertThat(b.isReadyForLiveDelivery()).isTrue();
        } finally {
            finishFolds.countDown();
        }

        assertThat(liveA).succeedsWithin(WAIT);
        assertThat(liveB).succeedsWithin(WAIT);
        await().atMost(WAIT).untilAsserted(() -> {
            assertThat(markerA.read("a")).isNotNull();
            assertThat(markerB.read("b")).isNotNull();
            assertThat(appliedA).containsExactly("live-a", "history-a");
            assertThat(appliedB).containsExactly("live-b", "history-b");
        });
    }

    @Test
    void two_replay_folds_can_take_each_others_feed_live() {
        CountDownLatch folding = new CountDownLatch(2);
        CountDownLatch requestsReturned = new CountDownLatch(2);
        CountDownLatch finishFolds = new CountDownLatch(1);
        Marker markerA = new Marker();
        Marker markerB = new Marker();
        AtomicReference<CatchupProjectionFeed<Event>> feedB = new AtomicReference<>();
        CatchupProjectionFeed<Event> a = feed("a", "history-a",
                event -> requestDuringFold(feedB.get()::goLive, folding, requestsReturned, finishFolds),
                markerA, Event::id);
        CatchupProjectionFeed<Event> b = feed("b", "history-b",
                event -> requestDuringFold(a::goLive, folding, requestsReturned, finishFolds),
                markerB, Event::id);
        feedB.set(b);

        Future<?> replayA = executor.submit(() -> a.catchUp());
        Future<?> replayB = executor.submit(() -> b.catchUp());
        try {
            reached(requestsReturned, "both goLive calls returned inside replay folds");
            assertThat(a.isReadyForLiveDelivery()).isFalse();
            assertThat(b.isReadyForLiveDelivery()).isFalse();
            // Stop the original replays so that only the queued requests can make the feeds live.
            a.stopCatchUp();
            b.stopCatchUp();
        } finally {
            finishFolds.countDown();
        }

        assertThat(replayA).succeedsWithin(WAIT);
        assertThat(replayB).succeedsWithin(WAIT);
        await().atMost(WAIT).until(() -> a.isReadyForLiveDelivery() && b.isReadyForLiveDelivery());
        assertThat(markerA.read("a")).isNull();
        assertThat(markerB.read("b")).isNull();
    }

    @Test
    void a_nested_fold_does_not_run_its_own_catch_up_inside_the_outer_fold() {
        CountDownLatch aHoldingDelivery = new CountDownLatch(1);
        CountDownLatch bFinishingFold = new CountDownLatch(1);
        CountDownLatch nestedDeliveryReturned = new CountDownLatch(1);
        CountDownLatch finishBFold = new CountDownLatch(1);
        Marker markerA = new Marker();
        AtomicReference<CatchupProjectionFeed<Event>> feedA = new AtomicReference<>();
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> {
            switch (event.id()) {
                case "held-live" -> {
                    aHoldingDelivery.countDown();
                    heldUntil(bFinishingFold);
                }
                case "nested-live" -> feedA.get().catchUp();
            }
        }, markerA, Event::id);
        feedA.set(a);
        CatchupProjectionFeed<Event> b = feed("b", "unused", event -> {
            try {
                a.acceptAndWait(new Event("nested-live"));
                nestedDeliveryReturned.countDown();
                heldUntil(finishBFold);
            } finally {
                bFinishingFold.countDown();
            }
        }, new Marker(), Event::id);
        a.goLive();
        b.goLive();

        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("held-live")));
        reached(aHoldingDelivery, "A's second live delivery entered its fold");
        Future<?> liveB = executor.submit(() -> b.acceptAndWait(new Event("live-b")));
        try {
            reached(nestedDeliveryReturned, "A's nested delivery returned to B's fold");
            assertThat(markerA.lookups).hasValue(0);
            assertThat(a.isReadyForLiveDelivery()).isTrue();
        } finally {
            finishBFold.countDown();
            bFinishingFold.countDown();
        }

        assertThat(liveA).succeedsWithin(WAIT);
        assertThat(liveB).succeedsWithin(WAIT);
        await().atMost(WAIT).until(() -> markerA.read("a") != null && a.isReadyForLiveDelivery());
    }

    @ParameterizedTest(name = "{0} while holding the lock needed by the target replay")
    @ValueSource(strings = {"goLive", "catchUp"})
    void a_callback_can_take_a_feed_live_while_its_replay_waits_for_the_callers_lock(String activation) {
        boolean markerHit = activation.equals("catchUp");
        ReentrantLock lock = new ReentrantLock();
        CountDownLatch callerHoldsLock = new CountDownLatch(1);
        CountDownLatch targetFolding = new CountDownLatch(1);
        CountDownLatch callTarget = new CountDownLatch(1);
        CountDownLatch requestReturned = new CountDownLatch(1);
        CountDownLatch finishCallerFold = new CountDownLatch(1);
        Marker marker = new Marker();
        CatchupProjectionFeed<Event> target = feed("target", "history", event -> {
            targetFolding.countDown();
            lock.lock();
            lock.unlock();
        }, marker, Event::id);
        CatchupProjectionFeed<Event> caller = feed("caller", "unused", event -> {
            lock.lock();
            try {
                callerHoldsLock.countDown();
                heldUntil(callTarget);
                if (markerHit) {
                    target.catchUp();
                } else {
                    target.goLive();
                }
                requestReturned.countDown();
                heldUntil(finishCallerFold);
            } finally {
                lock.unlock();
            }
        }, new Marker(), Event::id);
        caller.goLive();

        Future<?> live = executor.submit(() -> caller.acceptAndWait(new Event("live")));
        reached(callerHoldsLock, "caller's fold acquired the lock");
        Future<?> replay = executor.submit(() -> target.catchUp());
        int lookupsBeforeRequest;
        try {
            reached(targetFolding, "target folding after its initial marker lookup");
            lookupsBeforeRequest = marker.lookups.get();
            if (markerHit) {
                marker.save("target", GlobalCheckpoint.of(1));
            }
            callTarget.countDown();
            reached(requestReturned, activation + " returned inside the callback holding the lock");
            assertThat(marker.lookups).hasValue(lookupsBeforeRequest);
            assertThat(target.isReadyForLiveDelivery()).isFalse();
            if (!markerHit) {
                target.stopCatchUp();
            }
        } finally {
            callTarget.countDown();
            finishCallerFold.countDown();
            if (requestReturned.getCount() != 0) {
                live.cancel(true);
            }
        }

        assertThat(live).succeedsWithin(WAIT);
        assertThat(replay).succeedsWithin(WAIT);
        await().atMost(WAIT).untilAsserted(() -> {
            assertThat(marker.lookups).hasValue(lookupsBeforeRequest + (markerHit ? 1 : 0));
            assertThat(target.isReadyForLiveDelivery()).isTrue();
        });
    }

    @Test
    void a_nested_fold_can_request_catch_up_while_the_targets_extractor_is_running() {
        CountDownLatch outerFolding = new CountDownLatch(1);
        CountDownLatch readingKey = new CountDownLatch(1);
        CountDownLatch releaseKey = new CountDownLatch(1);
        CountDownLatch innerFoldReturned = new CountDownLatch(1);
        CountDownLatch finishOuterFold = new CountDownLatch(1);
        Marker marker = new Marker();
        AtomicReference<CatchupProjectionFeed<Event>> target = new AtomicReference<>();
        CatchupProjectionFeed<Event> inner = feed("inner", "unused", event -> target.get().catchUp(), new Marker(), Event::id);
        CatchupProjectionFeed<Event> outer = feed("outer", "history", event -> {
            if (event.id().equals("outer-live")) {
                outerFolding.countDown();
                reached(readingKey, "target deduplication function running");
                inner.acceptAndWait(event);
                innerFoldReturned.countDown();
                heldUntil(finishOuterFold);
            }
        }, marker, event -> {
            if (event.id().equals("held-key")) {
                readingKey.countDown();
                heldUntil(releaseKey);
            }
            return event.id();
        });
        target.set(outer);
        inner.goLive();
        outer.goLive();

        Future<?> outerDelivery = executor.submit(() -> outer.acceptAndWait(new Event("outer-live")));
        reached(outerFolding, "outer fold started before the other delivery reads its key");
        Future<?> targetDelivery = executor.submit(() -> outer.acceptAndWait(new Event("held-key")));
        try {
            reached(innerFoldReturned, "inner fold returned while the target's extractor was running");
            releaseKey.countDown();
            assertThat(targetDelivery).succeedsWithin(WAIT);
            assertThat(marker.lookups).hasValue(0);
            assertThat(outer.isReadyForLiveDelivery()).isTrue();
        } finally {
            releaseKey.countDown();
            finishOuterFold.countDown();
        }

        assertThat(outerDelivery).succeedsWithin(WAIT);
        await().atMost(WAIT).until(() -> marker.read("outer") != null && outer.isReadyForLiveDelivery());
    }

    @Test
    void requests_on_one_target_run_in_order_while_other_targets_run_independently() {
        CountDownLatch slowReadsMarker = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        CountDownLatch nextHistoryRead = new CountDownLatch(1);
        CountDownLatch releaseReader = new CountDownLatch(1);
        AtomicBoolean slowWasLive = new AtomicBoolean();
        AtomicReference<CatchupProjectionFeed<Event>> slowFeed = new AtomicReference<>();
        Marker slowMarker = new Marker(() -> {
            slowWasLive.set(slowFeed.get().isReadyForLiveDelivery());
            slowReadsMarker.countDown();
            heldUntil(releaseSlow);
        });
        CatchupProjectionFeed<Event> slow = feed("slow", "slow-history", event -> {}, slowMarker, Event::id);
        slowFeed.set(slow);
        Marker fastMarker = new Marker();
        CatchupProjectionFeed<Event> fast = feed("fast", "fast-history", event -> {}, fastMarker, Event::id);
        InMemoryEventStore callerStore = new InMemoryEventStore() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.concat(super.readInPositionOrder(filter, range), Stream.of(0).flatMap(ignored -> {
                    nextHistoryRead.countDown();
                    heldUntil(releaseReader);
                    return Stream.empty();
                }));
            }
        };
        CatchupProjectionFeed<Event> caller = feed("caller", "caller-history", event -> {
            slow.goLive();
            slow.catchUp();
            fast.catchUp();
        }, new Marker(), Event::id, callerStore);

        Future<?> replay = executor.submit(() -> caller.catchUp());
        try {
            reached(nextHistoryRead, "calling replay advanced past its fold");
            reached(slowReadsMarker, "slow catch-up began after the requesting fold");
            assertThat(slowWasLive).as("slow was live when its catch-up read the marker").isTrue();
            await().atMost(WAIT).until(() -> fastMarker.read("fast") != null);
            assertThat(slowMarker.read("slow")).isNull();
            assertThat(replay).isNotDone();
        } finally {
            releaseSlow.countDown();
            releaseReader.countDown();
        }

        assertThat(replay).succeedsWithin(WAIT);
        await().atMost(WAIT).until(() -> slowMarker.read("slow") != null);
    }

    @Test
    void a_fold_can_take_an_idle_feed_live_and_join_a_delivery_to_it() {
        List<String> appliedB = new CopyOnWriteArrayList<>();
        AtomicReference<Throwable> joinFailure = new AtomicReference<>();
        AtomicReference<Future<?>> joined = new AtomicReference<>();
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), new Marker(), Event::id);
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> {
            b.goLive();
            Future<?> delivery = executor.submit(() -> b.acceptAndWait(new Event("to-b")));
            joined.set(delivery);
            try {
                delivery.get(WAIT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                joinFailure.set(e);
            } catch (Exception e) {
                joinFailure.set(e);
            }
        }, new Marker(), Event::id);
        a.goLive();

        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("to-a")));
        try {
            assertThat(liveA).succeedsWithin(WAIT.multipliedBy(3));
            assertThat(joinFailure.get()).as("joining a delivery to the feed the fold took live").isNull();
            await().atMost(WAIT).untilAsserted(() -> assertThat(appliedB).containsExactly("to-b"));
            assertThat(b.isReadyForLiveDelivery()).isTrue();
        } finally {
            liveA.cancel(true);
            Future<?> delivery = joined.get();
            if (delivery != null) {
                delivery.cancel(true);
            }
        }
    }

    @Test
    void repeated_go_live_requests_for_a_feed_whose_drain_stalls_stay_bounded() throws Exception {
        CountDownLatch stallEntered = new CountDownLatch(1);
        CountDownLatch releaseStall = new CountDownLatch(1);
        List<String> appliedB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Event> b = feed("b", "unused", event -> {
            appliedB.add(event.id());
            if (event.id().equals("stall")) {
                stallEntered.countDown();
                heldUntil(releaseStall);
            }
        }, new Marker(), Event::id);
        CatchupProjectionFeed<Event> a = feed("a", "unused", event -> b.goLive(), new Marker(), Event::id);
        a.goLive();
        Future<?> buffered = bufferedBehindTheDrain(b, new Event("stall"));
        Future<?> drain = executor.submit(() -> b.goLive());
        try {
            reached(stallEntered, "B's drain entered the stalled fold");

            for (int i = 0; i < 200; i++) {
                a.acceptAndWait(new Event("a-" + i));
            }

            assertThat(queuedRequestsFor(b)).as("go-live requests queued for the feed with the stalled drain").isLessThanOrEqualTo(1);
        } finally {
            releaseStall.countDown();
        }

        assertThat(drain).succeedsWithin(WAIT);
        assertThat(buffered).succeedsWithin(WAIT);
        await().atMost(WAIT).untilAsserted(() -> {
            assertThat(b.isReadyForLiveDelivery()).isTrue();
            assertThat(appliedB).containsExactly("stall");
        });
    }

    @Test
    void a_feed_refuses_requests_past_the_queue_bound_instead_of_growing() {
        CountDownLatch stallEntered = new CountDownLatch(1);
        CountDownLatch releaseStall = new CountDownLatch(1);
        AtomicInteger accepted = new AtomicInteger();
        AtomicReference<IllegalStateException> refusal = new AtomicReference<>();
        List<String> appliedB = new CopyOnWriteArrayList<>();
        Marker markerB = new Marker();
        markerB.save("b", GlobalCheckpoint.of(1));
        CatchupProjectionFeed<Event> b = feed("b", "unused", event -> {
            appliedB.add(event.id());
            if (event.id().equals("stall")) {
                stallEntered.countDown();
                heldUntil(releaseStall);
            }
        }, markerB, Event::id);
        CatchupProjectionFeed<Event> a = feed("a", "unused", event -> {
            for (int i = 0; i < 5_000; i++) {
                try {
                    if (i % 2 == 0) {
                        b.catchUp();
                    } else {
                        b.goLive();
                    }
                } catch (IllegalStateException e) {
                    refusal.set(e);
                    return;
                }
                accepted.incrementAndGet();
            }
        }, new Marker(), Event::id);
        a.goLive();
        Future<?> buffered = bufferedBehindTheDrain(b, new Event("stall"));
        Future<?> drain = executor.submit(() -> b.goLive());
        try {
            reached(stallEntered, "B's drain entered the stalled fold");

            a.acceptAndWait(new Event("burst"));

            assertThat(refusal.get()).as("a request past the queue bound").isNotNull();
            assertThat(accepted.get()).as("requests accepted before the refusal").isLessThanOrEqualTo(1_000);
        } finally {
            releaseStall.countDown();
        }

        assertThat(drain).succeedsWithin(WAIT);
        assertThat(buffered).succeedsWithin(WAIT);
        await().atMost(WAIT).untilAsserted(() -> {
            assertThat(b.isReadyForLiveDelivery()).isTrue();
            assertThat(appliedB).containsExactly("stall");
        });
    }

    // A go-live that goes live on the calling thread must not run ahead of a catch-up queued before it
    @Test
    void an_inline_go_live_does_not_overtake_a_catch_up_queued_before_it() {
        AtomicReference<CatchupProjectionFeed<Event>> feedB = new AtomicReference<>();
        AtomicBoolean liveAtLookup = new AtomicBoolean(true);
        List<String> appliedB = new CopyOnWriteArrayList<>();
        Marker markerB = new Marker(() -> liveAtLookup.set(feedB.get().isReadyForLiveDelivery()));
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), markerB, Event::id);
        feedB.set(b);
        CatchupProjectionFeed<Event> a = feed("a", "unused", event -> {
            b.catchUp();
            b.goLive();
        }, new Marker(), Event::id);
        a.goLive();

        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("to-a")));
        try {
            assertThat(liveA).succeedsWithin(WAIT);
            await().atMost(WAIT).untilAsserted(() -> {
                assertThat(markerB.read("b")).isNotNull();
                assertThat(b.isReadyForLiveDelivery()).isTrue();
                assertThat(appliedB).containsExactly("history-b");
            });
            assertThat(liveAtLookup).as("B was live when its catch-up read the marker").isFalse();
        } finally {
            liveA.cancel(true);
        }
    }

    @Test
    void waiting_on_a_feed_is_refused_when_the_extractor_has_queued_its_go_live() throws Exception {
        List<String> appliedB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), new Marker(), Event::id);
        Future<?> buffered = bufferedBehindTheDrain(b, new Event("held"));

        Future<?> liveA = deliveryWhoseExtractorRuns(() -> {
            b.goLive();
            b.acceptAndWait(new Event("to-b"));
        });

        assertRefusedFromAnotherHandover(liveA);
        assertThat(buffered).succeedsWithin(WAIT);
        await().atMost(WAIT).until(b::isReadyForLiveDelivery);
        assertThat(appliedB).containsExactly("held");
    }

    @Test
    void waiting_on_a_feed_is_refused_when_the_extractor_has_queued_its_catch_up() {
        List<String> appliedB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), new Marker(), Event::id);

        Future<?> liveA = deliveryWhoseExtractorRuns(() -> {
            b.catchUp();
            b.acceptAndWait(new Event("to-b"));
        });

        assertRefusedFromAnotherHandover(liveA);
        await().atMost(WAIT).untilAsserted(() -> {
            assertThat(b.isReadyForLiveDelivery()).isTrue();
            assertThat(appliedB).containsExactly("history-b");
        });
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"goLive", "catchUp"})
    void waiting_on_a_domain_feed_is_refused_when_the_extractor_has_queued_its_activation_under_it(String activation) {
        List<String> appliedB = new CopyOnWriteArrayList<>();
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("b", converter.toCloudEvents(List.of(new Event("history-b"))));
        DomainEventFeed<Event> b = new DomainEventFeed<>(store, converter, Event::id, new Marker());
        b.register("b", event -> appliedB.add(event.id()), Filter.all());
        b.liveFeedReady();
        AtomicBoolean queued = new AtomicBoolean();

        Future<?> liveA = deliveryWhoseExtractorRuns(() -> {
            queued.set(BlockingHandover.deferActivation(b, () -> {
                if (activation.equals("goLive")) {
                    b.goLive("b");
                } else {
                    b.catchUp("b");
                }
            }));
            b.acceptAndWait(new Event("to-b"));
        });

        assertRefusedFromAnotherHandover(liveA);
        assertThat(queued).isTrue();
        // Delivered only once the queued activation has run
        await().atMost(WAIT).until(() -> b.acceptOrDefer(new Event("after")) == RoutingOutcome.DELIVERED);
        assertThat(appliedB).containsExactlyElementsOf(activation.equals("goLive")
                ? List.of("after") : List.of("history-b", "after"));
    }

    // B goes live only after its replay, which feeds A while A's extractor waits on B
    @Test
    void an_extractor_is_refused_when_it_waits_on_a_feed_whose_replay_feeds_the_extractors_feed() {
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch extracting = new CountDownLatch(1);
        List<String> appliedA = new CopyOnWriteArrayList<>();
        List<String> appliedB = new CopyOnWriteArrayList<>();
        AtomicReference<CatchupProjectionFeed<Event>> feedB = new AtomicReference<>();
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> appliedA.add(event.id()), new Marker(), event -> {
            if (event.id().equals("to-a")) {
                extracting.countDown();
                feedB.get().acceptAndWait(new Event("to-b"));
            }
            return event.id();
        });
        a.goLive();
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> {
            if (event.id().equals("history-b")) {
                replaying.countDown();
                heldUntil(extracting);
                a.acceptAndWait(new Event("from-b-replay"));
            }
            appliedB.add(event.id());
        }, new Marker(), Event::id);
        feedB.set(b);

        Future<?> replay = executor.submit(() -> b.catchUp());
        reached(replaying, "b replaying");
        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("to-a")));

        assertRefusedFromAnotherHandover(liveA);
        assertThat(replay).succeedsWithin(WAIT);
        assertThat(b.isReadyForLiveDelivery()).isTrue();
        assertThat(appliedA).containsExactly("from-b-replay");
        assertThat(executor.submit(() -> b.acceptAndWait(new Event("to-b")))).succeedsWithin(WAIT);
        assertThat(appliedB).containsExactly("history-b", "to-b");
    }

    @Test
    void an_extractor_is_refused_when_it_waits_on_a_draining_feed() throws Exception {
        CountDownLatch draining = new CountDownLatch(1);
        CountDownLatch finishDrain = new CountDownLatch(1);
        List<String> appliedB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> {
            if (event.id().equals("held")) {
                draining.countDown();
                heldUntil(finishDrain);
            }
            appliedB.add(event.id());
        }, new Marker(), Event::id);
        Future<?> buffered = bufferedBehindTheDrain(b, new Event("held"));
        Future<?> goLive = executor.submit(() -> b.goLive());
        try {
            reached(draining, "b draining");

            Future<?> liveA = deliveryWhoseExtractorRuns(() -> b.acceptAndWait(new Event("to-b")));

            assertRefusedFromAnotherHandover(liveA);
            assertThat(goLive).isNotDone();
        } finally {
            finishDrain.countDown();
        }

        assertThat(goLive).succeedsWithin(WAIT);
        assertThat(buffered).succeedsWithin(WAIT);
        assertThat(executor.submit(() -> b.acceptAndWait(new Event("to-b")))).succeedsWithin(WAIT);
        assertThat(appliedB).containsExactly("held", "to-b");
    }

    @Test
    void a_live_offer_and_a_drain_whose_extractors_wait_on_each_others_feed_do_not_hang() {
        CountDownLatch extractingA = new CountDownLatch(1);
        CountDownLatch extractingB = new CountDownLatch(1);
        CountDownLatch aDoneWithB = new CountDownLatch(1);
        List<String> appliedA = new CopyOnWriteArrayList<>();
        List<String> appliedB = new CopyOnWriteArrayList<>();
        AtomicReference<CatchupProjectionFeed<Event>> feedA = new AtomicReference<>();
        AtomicReference<CatchupProjectionFeed<Event>> feedB = new AtomicReference<>();
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> appliedA.add(event.id()), new Marker(), event -> {
            if (event.id().equals("to-a")) {
                extractingA.countDown();
                reached(extractingB, "b's extractor running");
                try {
                    feedB.get().acceptAndWait(new Event("to-b"));
                } finally {
                    aDoneWithB.countDown();
                }
            }
            return event.id();
        });
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), new Marker(), event -> {
            if (event.id().equals("held")) {
                extractingB.countDown();
                reached(extractingA, "a's extractor running");
                feedA.get().acceptAndWait(new Event("from-b"));
                // Keeps b draining until a's call into it has ended
                reached(aDoneWithB, "a's call into b ended");
            }
            return event.id();
        });
        feedA.set(a);
        feedB.set(b);
        a.goLive();
        Future<?> buffered = bufferedBehindTheDrain(b, new Event("held"));

        Future<?> goLive = executor.submit(() -> b.goLive());
        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("to-a")));

        assertRefusedFromAnotherHandover(liveA);
        assertThat(goLive).succeedsWithin(WAIT);
        assertThat(buffered).succeedsWithin(WAIT);
        assertThat(appliedA).containsExactly("from-b");
        assertThat(appliedB).containsExactly("held");
    }

    @Test
    void two_live_offers_whose_extractors_wait_on_each_others_feed_do_not_hang() {
        CountDownLatch extractingA = new CountDownLatch(1);
        CountDownLatch extractingB = new CountDownLatch(1);
        List<String> appliedA = new CopyOnWriteArrayList<>();
        List<String> appliedB = new CopyOnWriteArrayList<>();
        AtomicReference<CatchupProjectionFeed<Event>> feedA = new AtomicReference<>();
        AtomicReference<CatchupProjectionFeed<Event>> feedB = new AtomicReference<>();
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> appliedA.add(event.id()), new Marker(), event -> {
            if (event.id().equals("to-a")) {
                extractingA.countDown();
                reached(extractingB, "b's extractor running");
                feedB.get().acceptAndWait(new Event("from-a"));
            }
            return event.id();
        });
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), new Marker(), event -> {
            if (event.id().equals("to-b")) {
                extractingB.countDown();
                reached(extractingA, "a's extractor running");
                feedA.get().acceptAndWait(new Event("from-b"));
            }
            return event.id();
        });
        feedA.set(a);
        feedB.set(b);
        a.goLive();
        b.goLive();

        Future<?> liveA = executor.submit(() -> a.acceptAndWait(new Event("to-a")));
        Future<?> liveB = executor.submit(() -> b.acceptAndWait(new Event("to-b")));

        assertThat(liveA).succeedsWithin(WAIT);
        assertThat(liveB).succeedsWithin(WAIT);
        assertThat(appliedA).containsExactlyInAnyOrder("to-a", "from-b");
        assertThat(appliedB).containsExactlyInAnyOrder("to-b", "from-a");
    }

    @Test
    void an_extractor_can_wait_on_a_live_feed_whose_catch_up_it_has_queued() {
        List<String> appliedB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Event> b = feed("b", "history-b", event -> appliedB.add(event.id()), new Marker(), Event::id);
        b.goLive();

        Future<?> liveA = deliveryWhoseExtractorRuns(() -> {
            b.catchUp();
            b.acceptAndWait(new Event("to-b"));
        });

        assertThat(liveA).succeedsWithin(WAIT);
        await().atMost(WAIT).untilAsserted(() -> assertThat(appliedB).containsExactly("to-b", "history-b"));
    }

    // Feeds a live feed whose event id extractor runs the action
    private Future<?> deliveryWhoseExtractorRuns(Runnable action) {
        AtomicBoolean ran = new AtomicBoolean();
        CatchupProjectionFeed<Event> a = feed("a", "history-a", event -> {}, new Marker(), event -> {
            if (event.id().equals("to-a") && ran.compareAndSet(false, true)) {
                action.run();
            }
            return event.id();
        });
        a.goLive();
        return executor.submit(() -> a.acceptAndWait(new Event("to-a")));
    }

    private static void assertRefusedFromAnotherHandover(Future<?> delivery) {
        assertThat(delivery).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
    }

    // Holds the event in the buffer of a feed that is not live, since acceptAndWait keeps it there until the feed goes
    // live. Returns once the delivering thread waits, so the drain that follows finds the event in the buffer
    private Future<?> bufferedBehindTheDrain(CatchupProjectionFeed<Event> feed, Event event) {
        AtomicReference<Thread> caller = new AtomicReference<>();
        Future<?> delivery = executor.submit(() -> {
            caller.set(Thread.currentThread());
            feed.acceptAndWait(event);
        });
        await().atMost(WAIT).until(() -> {
            Thread thread = caller.get();
            return thread != null && (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING);
        });
        return delivery;
    }

    // Reflection because the queue is private and has no accessor, and the proof that this fails without the fix has to
    // compile against the code that has none. A missing entry means nothing is queued for the target.
    private static int queuedRequestsFor(Object target) throws ReflectiveOperationException {
        Field field = BlockingHandover.class.getDeclaredField("dispatchedActivations");
        field.setAccessible(true);
        Map<?, ?> dispatched = (Map<?, ?>) field.get(null);
        synchronized (dispatched) {
            Object pending = dispatched.get(target);
            return pending == null ? 0 : ((Collection<?>) pending).size();
        }
    }

    private CatchupProjectionFeed<Event> feed(String id, String history, MaterializedView<Event> view,
                                              Marker marker, Function<Event, String> key) {
        return feed(id, history, view, marker, key, new InMemoryEventStore());
    }

    private CatchupProjectionFeed<Event> feed(String id, String history, MaterializedView<Event> view,
                                              Marker marker, Function<Event, String> key, InMemoryEventStore store) {
        store.write(id, converter.toCloudEvents(List.of(new Event(history))));
        CatchupProjectionFeed<Event> feed = CatchupProjectionFeed.create(id, view, Filter.all(), store, converter, key, marker);
        feed.liveFeedReady();
        return feed;
    }

    private static void requestDuringFold(Runnable request, CountDownLatch folding,
                                          CountDownLatch requestsReturned, CountDownLatch finishFolds) {
        folding.countDown();
        reached(folding, "both feeds folding");
        request.run();
        requestsReturned.countDown();
        heldUntil(finishFolds);
    }

    private static void reached(CountDownLatch latch, String description) {
        try {
            assertThat(latch.await(WAIT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS))
                    .as(description + " within " + WAIT.toSeconds() + " seconds").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(description, e);
        }
    }

    private static void heldUntil(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, SECONDS)).as("test released the held callback").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class Marker extends InMemoryCheckpointStorage {
        private final AtomicInteger lookups = new AtomicInteger();
        private final Runnable onLookup;

        private Marker() {
            this(() -> {});
        }

        private Marker(Runnable onLookup) {
            this.onLookup = onLookup;
        }

        @Override
        public boolean exists(String id) {
            if (lookups.incrementAndGet() == 1) {
                onLookup.run();
            }
            return read(id) != null;
        }
    }
}
