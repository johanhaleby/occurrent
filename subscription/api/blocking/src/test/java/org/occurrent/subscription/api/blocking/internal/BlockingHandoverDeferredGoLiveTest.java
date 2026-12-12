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

package org.occurrent.subscription.api.blocking.internal;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.CatchupThenLiveOptions;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A catch-up that takes live away from a live handover waits for the live deliveries still running, issue #1605. A
 * go-live that holds a copy of a key whose live delivery still runs waits for that delivery to end before it drains,
 * and applies each copy at most once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverDeferredGoLiveTest {

    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

    // Red on 19a6a53b59: the stop does not end the asked run's wait, so feeding k0 does not return until k1 ends. The
    // stop refused only the ask, so the handover that was live goes live again, but only once k1's delivery ends, and
    // the thread ending it applies k2 behind k1.
    @Test
    void a_stop_ends_the_wait_of_an_asked_catch_up_for_a_live_delivery_and_leaves_going_live_to_the_thread_ending_that_delivery() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", k1::holdFirstAttempt);
        AtomicReference<String> k2AppliedOn = new AtomicReference<>();
        view.on("k2", attempt -> k2AppliedOn.set(Thread.currentThread().getName()));
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        view.on("k0", attempt -> h.catchUp(new NothingToReplay()));
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k1");
        awaitLatch(k1.started);
        Call<Void> x = feed(h, "k0");
        awaitWaiting(x.thread(), "the catch-up k0's fold asked for to wait for k1's delivery");

        // When
        h.stopIfNotCatchingUp();

        // Then
        assertThat(thrownWithin(x)).as("what feeding k0 threw, once the stop refused the catch-up it asked for").isNull();
        assertAll(
                () -> assertThat(k1.release.getCount()).as("k1's delivery still held").isEqualTo(1),
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery while k1 is still delivered").isFalse());
        assertThat(resultOf(feedWithoutWaiting(h, "k2"))).as("k2 buffered while k1 is still delivered").isTrue();
        assertThat(view.applied).as("what H applied while k1 is still delivered").containsExactly("k0");
        k1.release.countDown();
        assertThat(thrownWithin(y)).as("what feeding k1 threw").isNull();
        assertThat(eventually(h::isReadyForLiveDelivery)).as("H ready for live delivery once k1 ended").isTrue();
        assertThat(k2AppliedOn).as("thread k2 was applied on").hasValue("feeds-k1");
        assertThat(thrownWithin(feed(h, "k3"))).as("what feeding k3 threw").isNull();
        assertThat(view.applied).as("what H applied").containsExactly("k0", "k1", "k2", "k3");
    }

    // Red on 19a6a53b59: the interrupted catch-up drains next to the delivery of k still running, and answers the
    // repeat of k from whether that delivery applied it. It throws, and nothing applies k. Red on 0.34.0 too. The
    // failed delivery leaves the repeat buffered, so the next go-live applies it.
    @Test
    void a_repeat_of_an_in_flight_key_fed_without_waiting_is_applied_by_the_next_go_live_when_the_original_delivery_throws_after_the_catch_up_waiting_for_it_is_interrupted() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttemptThenThrow);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        assertThat(resultOf(feedWithoutWaiting(h, "k"))).as("the repeat of k buffered").isTrue();

        // When
        c.thread().interrupt();
        assertThat(resultOf(c)).as("what the interrupted catch-up returned").isFalse();
        k.release.countDown();

        // Then
        assertThat(thrownWithin(y)).as("what feeding k threw").isInstanceOf(IllegalStateException.class);
        assertThat(view.applied).as("what H applied before the next go-live").isEmpty();
        assertThat(resultOf(startDaemon(h::goLive, "goes-live"))).as("what the next go-live returned").isTrue();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k"));
    }

    // Red on 19a6a53b59: the go-live drains next to the delivery of k still running, answers the repeat of k from
    // whether that delivery applied it, and goes live. The delivery throws, and nothing applies k. Red on 85f73e1c8b:
    // the go-live waits for the delivery of k, which the stop does not end, so it has not returned while k is held. The
    // stop leaves the repeat buffered for the catch-up waiting for k.
    @Test
    void a_stop_ends_the_wait_of_a_direct_go_live_for_a_live_delivery_still_running_and_the_catch_up_waiting_for_that_delivery_applies_the_buffered_repeat() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttemptThenThrow);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        assertThat(resultOf(feedWithoutWaiting(h, "k"))).as("the repeat of k buffered").isTrue();

        // When
        Call<Boolean> w = startDaemon(h::goLive, "goes-live");
        assertThat(awaitWaitingOrEnded(w.thread())).as("the go-live while k is held").isIn(Thread.State.WAITING, Thread.State.TIMED_WAITING);
        h.stopIfNotCatchingUp();
        boolean wentLive = resultOf(w);

        // Then
        assertAll(
                () -> assertThat(wentLive).as("what the go-live returned").isFalse(),
                () -> assertThat(k.release.getCount()).as("k's delivery still held").isEqualTo(1),
                () -> assertThat(view.applied).as("what H applied while k is held").isEmpty());
        k.release.countDown();
        thrownWithin(y);
        assertThat(thrownWithin(c)).as("what the catch-up threw").isNull();
        boolean liveWithK = eventually(() -> h.isReadyForLiveDelivery() && view.applied.contains("k"));
        assertAll(
                () -> assertThat(liveWithK).as("H ready for live delivery with k applied").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k"));
    }

    // No delivery of b is in flight, so the direct catch-up applies b without waiting for the delivery of k
    @Test
    void a_direct_catch_up_already_caught_up_beside_a_live_delivery_of_another_key_applies_the_buffer_before_it_returns() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttempt);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        assertThat(resultOf(feedWithoutWaiting(h, "b"))).as("b buffered while k is delivered").isTrue();

        // When
        boolean caughtUp = resultOf(startDaemon(() -> h.catchUp(new AlreadyCaughtUp()), "catches-up-directly"));

        // Then
        assertAll(
                () -> assertThat(caughtUp).as("what the direct catch-up returned").isTrue(),
                () -> assertThat(k.release.getCount()).as("k's delivery still held").isEqualTo(1),
                () -> assertThat(view.applied).as("what H applied while k is held").containsExactly("b"));
        k.release.countDown();
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
        assertThat(thrownWithin(c)).as("what the catch-up threw").isNull();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("b", "k"));
    }

    // The delivery of k answers the buffered repeat of k when it applies k, so the go-live after j finds no copy of k to
    // apply, also once j evicted k from the dedup cache
    @Test
    void a_repeat_buffered_beside_a_live_delivery_that_applies_its_key_is_not_applied_again_by_the_next_go_live_once_a_later_key_evicts_it_from_a_dedup_cache_of_one() {
        // Given
        View view = new View();
        Hold k = new Hold();
        Hold j = new Hold();
        view.on("k", k::holdFirstAttempt);
        view.on("j", j::holdFirstAttempt);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload,
                new CatchupThenLiveOptions(1, CatchupThenLiveOptions.DEFAULT_MAX_BUFFERED_EVENTS), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> feedingK = feed(h, "k");
        awaitLatch(k.started);
        Call<Void> feedingJ = feed(h, "j");
        awaitLatch(j.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the deliveries of k and j");
        assertThat(resultOf(feedWithoutWaiting(h, "k"))).as("the repeat of k buffered").isTrue();
        c.thread().interrupt();
        assertThat(resultOf(c)).as("what the interrupted catch-up returned").isFalse();

        // When
        k.release.countDown();
        assertThat(thrownWithin(feedingK)).as("what feeding k threw").isNull();
        j.release.countDown();
        assertThat(thrownWithin(feedingJ)).as("what feeding j threw").isNull();

        // Then
        assertThat(resultOf(startDaemon(h::goLive, "goes-live"))).as("what the next go-live returned").isTrue();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k", "j"));
    }

    // Red on 85f73e1c8b: the replaying catch-up takes live away while the direct catch-up's drain, claimed while live,
    // is held in historyDone. The repeat of k buffers and is reported handled, and that drain discards it as in flight
    // beside k's delivery, which throws, so nothing applies k
    @Test
    void a_repeat_reported_handled_beside_a_drain_claimed_while_live_is_applied_when_the_original_delivery_throws() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttemptThenThrow);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        HeldInHistoryDone held = new HeldInHistoryDone();
        Call<Boolean> d = startDaemon(() -> h.catchUp(held), "catches-up-directly");
        awaitLatch(held.entered);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the replaying catch-up to wait");

        // When
        Call<Boolean> repeat = feedWithoutWaiting(h, "k");
        if (awaitWaitingOrEnded(repeat.thread()) != Thread.State.TERMINATED) {
            repeat.thread().interrupt();
        }
        boolean reported = resultOf(repeat);

        // Then
        held.release.countDown();
        k.release.countDown();
        Throwable directThrew = thrownWithin(d);
        thrownWithin(y);
        Throwable replayingThrew = thrownWithin(c);
        boolean wentLive = eventually(h::isReadyForLiveDelivery);
        assertAll(
                () -> assertThat(directThrew).as("what the direct catch-up threw").isNull(),
                () -> assertThat(replayingThrew).as("what the replaying catch-up threw").isNull(),
                () -> assertThat(wentLive).as("H ready for live delivery").isTrue(),
                () -> assertThat(!reported || view.applied.contains("k"))
                        .as("k applied when its repeat was reported handled, reported %s, applied %s", reported, view.applied)
                        .isTrue());
    }

    // Red on 19a6a53b59: the stop does not end the asked go-live's wait for the replay turn, so its runner waits until
    // the replay returns. Ending stopped is the fallback for an ask the stop refused, since there is nothing left for
    // it to do, and the running replay goes live on its own when it ends.
    @Test
    void a_stop_ends_the_wait_of_an_asked_go_live_for_a_running_replay() {
        // Given
        View view = new View();
        Hold fold = new Hold();
        view.on("h1", fold::holdFirstAttempt);
        AtomicReference<Thread> askedRun = new AtomicReference<>();
        BlockingHandover<String, String> h = new BlockingHandover<>(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, runner -> {
            askedRun.set(runner);
            runner.start();
        });
        BlockingHandover<String, String> g = new BlockingHandover<>(payload -> h.goLive(), payload -> payload,
                CatchupThenLiveOptions.defaults(), "G", null, Thread::start);
        assertThat(g.goLive()).as("G went live").isTrue();
        Call<Boolean> r = startDaemon(() -> h.catchUp(new Replays("h1")), "replays");
        try {
            awaitLatch(fold.started);
            assertThat(thrownWithin(feed(g, "asks-H-to-go-live"))).as("what G's fold threw").isNull();
            awaitUntil(() -> askedRun.get() != null && (askedRun.get().getState() == Thread.State.WAITING || askedRun.get().getState() == Thread.State.TIMED_WAITING),
                    "the asked go-live to wait for the replay");

            // When
            h.stopIfNotCatchingUp();

            // Then
            assertThat(joined(askedRun.get())).as("the asked go-live ended while the replay still runs").isTrue();
        } finally {
            fold.release.countDown();
            thrownWithin(r);
        }
    }

    // Red on 19a6a53b59: the repeat of a is answered from deliveredIds, which b evicted a from, so the second offer of
    // a is told a is still being delivered and throws.
    @Test
    void two_waiting_offers_of_one_key_and_a_later_key_drained_with_a_dedup_cache_of_one_apply_the_key_once_and_every_offer_returns() {
        // Given
        View view = new View();
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload,
                new CatchupThenLiveOptions(1, CatchupThenLiveOptions.DEFAULT_MAX_BUFFERED_EVENTS), "T");
        Call<Void> firstA = feed(h, "a");
        awaitWaiting(firstA.thread(), "the first offer of a to wait");
        Call<Void> secondA = feed(h, "a");
        awaitWaiting(secondA.thread(), "the second offer of a to wait");
        Call<Void> b = feed(h, "b");
        awaitWaiting(b.thread(), "the offer of b to wait");

        // When
        boolean caughtUp = h.catchUp(new AlreadyCaughtUp());

        // Then
        assertAll(
                () -> assertThat(caughtUp).as("H went live").isTrue(),
                () -> assertThat(thrownWithin(firstA)).as("what the first offer of a threw").isNull(),
                () -> assertThat(thrownWithin(secondA)).as("what the second offer of a threw").isNull(),
                () -> assertThat(thrownWithin(b)).as("what the offer of b threw").isNull(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("a", "b"));
    }

    // Red on 19a6a53b59 in its given, where the stop does not end the asked run's wait. The interrupt k1's delivery
    // leaves is on the thread that fed k1, so the live delivery of k2 on a thread of its own does not see it.
    @Test
    void an_interrupt_left_by_the_delivery_that_ends_the_wait_does_not_fail_the_live_delivery_of_a_later_key() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", attempt -> {
            k1.holdFirstAttempt(attempt);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("k1 failed on an interrupted thread");
        });
        view.on("k2", attempt -> {
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("k2 delivered on an interrupted thread");
            }
        });
        Deferred deferred = askedCatchUpRefusedWhileK1IsDelivered(view, k1);
        assertThat(resultOf(feedWithoutWaiting(deferred.h(), "k2"))).as("k2 buffered while k1 is still delivered").isTrue();

        // When
        k1.release.countDown();

        // Then
        thrownWithin(deferred.feedingK1());
        boolean wentLive = eventually(deferred.h()::isReadyForLiveDelivery);
        assertAll(
                () -> assertThat(wentLive).as("H ready for live delivery once k1 ended").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k0", "k2"),
                () -> assertThat(deferred.h().refusesPermanently()).as("H refuses for good").isFalse());
    }

    // The first go-live drains k, the repeat of k, j and x. j evicts k from the dedup cache, and x's interrupted throw
    // ends that drain. The first go-live runs on a thread of its own, so x interrupts that thread, not the test thread.
    @Test
    void a_repeat_of_a_key_an_interrupted_drain_applied_is_not_applied_again_by_the_next_go_live_once_a_later_key_evicts_it_from_a_dedup_cache_of_one() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttemptThenThrow);
        CountDownLatch xFirstAttempt = new CountDownLatch(1);
        view.on("x", attempt -> {
            if (attempt == 1) {
                xFirstAttempt.countDown();
                Thread.currentThread().interrupt();
                throw new IllegalStateException("x failed on an interrupt");
            }
        });
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload,
                new CatchupThenLiveOptions(1, CatchupThenLiveOptions.DEFAULT_MAX_BUFFERED_EVENTS), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> feedingK = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        for (String payload : List.of("k", "k", "j", "x")) {
            assertThat(resultOf(feedWithoutWaiting(h, payload))).as(payload + " buffered while k is still delivered").isTrue();
        }
        c.thread().interrupt();
        assertThat(resultOf(c)).as("what the interrupted catch-up returned").isFalse();
        k.release.countDown();
        assertThat(thrownWithin(feedingK)).as("what feeding k threw").isInstanceOf(IllegalStateException.class);
        assertThat(thrownWithin(startDaemon(h::goLive, "goes-live-first"))).as("what the first go-live threw")
                .hasMessage("x failed on an interrupt");
        assertThat(xFirstAttempt.getCount()).as("x attempted by the first go-live").isZero();

        // When
        Call<Boolean> goingLive = startDaemon(h::goLive, "goes-live");

        // Then
        assertThat(thrownWithin(goingLive)).as("what the later go-live threw").isNull();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k", "j", "x"));
    }

    // Red on 5c953f8f3d: the go-live returns at once, before the delivery of k applied k
    @Test
    void a_direct_go_live_beside_a_live_delivery_of_a_buffered_key_returns_true_only_once_that_delivery_applied_the_key_and_applies_it_once() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttempt);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        assertThat(resultOf(feedWithoutWaiting(h, "k"))).as("the repeat of k buffered").isTrue();

        // When
        Call<Boolean> w = startDaemon(h::goLive, "goes-live");

        // Then
        assertThat(awaitWaitingOrEnded(w.thread())).as("the go-live while k is held").isIn(Thread.State.WAITING, Thread.State.TIMED_WAITING);
        k.release.countDown();
        assertThat(resultOf(w)).as("what the go-live returned once the delivery of k ended").isTrue();
        assertThat(view.applied).as("what H applied when the go-live returned").containsExactly("k");
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
        assertThat(thrownWithin(c)).as("what the catch-up threw").isNull();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k"));
    }

    // Red on 5c953f8f3d: the go-live returns at once, while the delivery of k is held
    @Test
    void a_direct_go_live_beside_a_live_delivery_of_a_buffered_key_that_throws_applies_the_buffered_repeat_before_it_returns_true() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttemptThenThrow);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        assertThat(resultOf(feedWithoutWaiting(h, "k"))).as("the repeat of k buffered").isTrue();

        // When
        Call<Boolean> w = startDaemon(h::goLive, "goes-live");

        // Then
        assertThat(awaitWaitingOrEnded(w.thread())).as("the go-live while k is held").isIn(Thread.State.WAITING, Thread.State.TIMED_WAITING);
        k.release.countDown();
        assertThat(resultOf(w)).as("what the go-live returned once the delivery of k threw").isTrue();
        assertThat(view.applied).as("what H applied when the go-live returned").containsExactly("k");
        assertThat(thrownWithin(y)).as("what feeding k threw").isInstanceOf(IllegalStateException.class);
        assertThat(thrownWithin(c)).as("what the catch-up threw").isNull();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k"));
    }

    // Red on 5c953f8f3d: the go-live does not throw the interrupted failure of x. An interrupt is someone stopping the
    // thread, so x stays buffered for the next go-live
    @Test
    void a_direct_go_live_whose_drain_is_interrupted_reports_it_to_its_caller_and_the_next_go_live_applies_the_payload() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttempt);
        view.on("x", attempt -> {
            if (attempt == 1) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("x failed on an interrupt");
            }
        });
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        for (String payload : List.of("k", "x")) {
            assertThat(resultOf(feedWithoutWaiting(h, payload))).as(payload + " buffered while k is still delivered").isTrue();
        }
        c.thread().interrupt();
        assertThat(resultOf(c)).as("what the interrupted catch-up returned").isFalse();

        // When
        Call<Boolean> w = startDaemon(h::goLive, "goes-live");
        awaitWaitingOrEnded(w.thread());
        k.release.countDown();
        Throwable thrown = thrownWithin(w);

        // Then
        assertThat(thrown == null ? null : thrown.getMessage()).as("what the go-live threw").isEqualTo("x failed on an interrupt");
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
        assertThat(view.applied).as("what H applied before the next go-live").containsExactly("k");
        assertThat(h.refusesPermanently()).as("H refuses for good").isFalse();
        assertThat(resultOf(startDaemon(h::goLive, "goes-live-again"))).as("what the next go-live returned").isTrue();
        assertThat(view.applied).as("what H applied").containsExactly("k", "x");
    }

    // Red on 5c953f8f3d: j evicts k from the dedup cache, so the drain applies the buffered copy of k a second time
    @Test
    void a_buffered_copy_of_a_key_the_replay_applied_is_answered_through_the_replay_source_once_a_later_key_evicts_it_from_a_dedup_cache_of_one() {
        // Given
        View view = new View();
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload,
                new CatchupThenLiveOptions(1, CatchupThenLiveOptions.DEFAULT_MAX_BUFFERED_EVENTS), "T");
        assertThat(resultOf(feedWithoutWaiting(h, "k"))).as("k buffered before the catch-up").isTrue();
        Replays replays = new Replays("k", "j");

        // When
        boolean caughtUp = h.catchUp(replays);

        // Then
        assertAll(
                () -> assertThat(caughtUp).as("what the catch-up returned").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k", "j"),
                () -> assertThat(replays.alreadyDelivered).as("what H answered as already delivered by the replay").containsExactly("k"));
    }

    // Red on 7080be4563: the stop does not end the replaying catch-up's wait, so it returns only once k's delivery ends.
    // The stopped catch-up leaves going live to the thread ending k's delivery, which applies j behind k.
    @Test
    void a_stop_of_its_own_source_ends_the_wait_of_a_replaying_catch_up_for_a_live_delivery_still_running() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttempt);
        AtomicReference<String> jAppliedOn = new AtomicReference<>();
        view.on("j", attempt -> jAppliedOn.set(Thread.currentThread().getName()));
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        AtomicBoolean wanted = new AtomicBoolean(true);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new ReplaysWhile(wanted::get, "r")), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");

        // When
        wanted.set(false);
        h.stopIfNotCatchingUp();

        // Then
        assertThat(c.future()).as("the stopped catch-up, with k's delivery still held").succeedsWithin(FIVE_SECONDS).isEqualTo(false);
        assertAll(
                () -> assertThat(k.release.getCount()).as("k's delivery still held").isEqualTo(1),
                () -> assertThat(view.applied).as("what H applied while k is held").isEmpty(),
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery while k is held").isFalse());
        assertThat(resultOf(feedWithoutWaiting(h, "j"))).as("j buffered while k is held").isTrue();
        assertThat(view.applied).as("what H applied while k is held").isEmpty();
        k.release.countDown();
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
        assertThat(eventually(h::isReadyForLiveDelivery)).as("H ready for live delivery once k ended").isTrue();
        assertThat(jAppliedOn).as("thread j was applied on").hasValue("feeds-k");
        assertThat(thrownWithin(feed(h, "m"))).as("what feeding m threw").isNull();
        assertThat(view.applied).as("what H applied").containsExactly("k", "j", "m");
    }

    // The interrupted catch-up is the only one, so it is the last to return, and the stop it makes then answers the
    // repeat of k still buffered.
    @Test
    void a_repeat_of_an_in_flight_key_waiting_to_be_applied_is_answered_once_the_only_catch_up_whose_drain_held_it_is_interrupted() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttempt);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        Call<Void> repeat = feed(h, "k");
        awaitWaiting(repeat.thread(), "the repeat of k to wait to be applied");

        // When
        c.thread().interrupt();
        assertThat(resultOf(c)).as("what the interrupted catch-up returned").isFalse();

        // Then
        assertThat(eventually(repeat.future()::isDone)).as("the repeat of k answered, with k's delivery still held").isTrue();
        assertAll(
                () -> assertThat(thrownWithin(repeat)).as("what feeding the repeat of k threw").isInstanceOf(IllegalStateException.class),
                () -> assertThat(k.release.getCount()).as("k's delivery still held").isEqualTo(1),
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isFalse());
        k.release.countDown();
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
    }

    // The go-live's drain holds the repeat of k until k's delivery ends, and an interrupt ends that drain while the
    // catch-up waiting for k is still in progress, so the go-live does not stop H. That catch-up answers the repeat.
    @Test
    void a_repeat_of_an_in_flight_key_waiting_to_be_applied_is_answered_by_the_catch_up_still_in_progress_once_the_go_live_whose_drain_held_it_is_interrupted() {
        // Given
        View view = new View();
        Hold k = new Hold();
        view.on("k", k::holdFirstAttempt);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> y = feed(h, "k");
        awaitLatch(k.started);
        Call<Boolean> c = startDaemon(() -> h.catchUp(new NothingToReplay()), "catches-up");
        awaitWaiting(c.thread(), "the catch-up to wait for the delivery of k");
        Call<Void> repeat = feed(h, "k");
        awaitWaiting(repeat.thread(), "the repeat of k to wait to be applied");
        Call<Boolean> w = startDaemon(h::goLive, "goes-live");
        assertThat(awaitWaitingOrEnded(w.thread())).as("the go-live while k is held").isIn(Thread.State.WAITING, Thread.State.TIMED_WAITING);

        // When
        w.thread().interrupt();
        assertThat(resultOf(w)).as("what the interrupted go-live returned").isFalse();
        k.release.countDown();

        // Then
        assertThat(eventually(repeat.future()::isDone)).as("the repeat of k answered once k's delivery ended").isTrue();
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
        assertThat(resultOf(c)).as("what the catch-up still in progress returned").isTrue();
        assertAll(
                () -> assertThat(thrownWithin(repeat)).as("what feeding the repeat of k threw").isNull(),
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k"));
    }

    // Red on 4ae743a27a: the drain that takes B live again runs on the thread still inside A's fold, and hands C's
    // asked catch-up to a thread of its own there, so C can go off live while A's fold can still deliver to it
    @Test
    void a_catch_up_asked_from_a_fold_is_handed_off_only_once_that_fold_returns_when_the_drain_of_another_handover_left_to_live_work_runs_inside_it() {
        // Given
        AtomicBoolean foldOfAOpen = new AtomicBoolean();
        List<Boolean> foldOfAOpenAtEachStart = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> c = new BlockingHandover<>(new View(), payload -> payload, CatchupThenLiveOptions.defaults(), "C", null, runner -> {
            foldOfAOpenAtEachStart.add(foldOfAOpen.get());
            runner.start();
        });
        View viewOfB = new View();
        Hold b1 = new Hold();
        viewOfB.on("b1", b1::holdFirstAttempt);
        BlockingHandover<String, String> b = BlockingHandover.create(viewOfB, payload -> payload, CatchupThenLiveOptions.defaults(), "B");
        viewOfB.on("b0", attempt -> b.catchUp(new NothingToReplay()));
        BlockingHandover<String, String> a = BlockingHandover.create(payload -> {
            foldOfAOpen.set(true);
            try {
                c.catchUp(new AlreadyCaughtUp());
                b.accept("b1");
            } finally {
                foldOfAOpen.set(false);
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "A");
        assertAll(
                () -> assertThat(c.catchUp(new AlreadyCaughtUp())).as("C went live").isTrue(),
                () -> assertThat(b.catchUp(new AlreadyCaughtUp())).as("B went live").isTrue(),
                () -> assertThat(a.catchUp(new AlreadyCaughtUp())).as("A went live").isTrue());
        Call<Void> feedingA = feed(a, "a");
        awaitLatch(b1.started);
        Call<Void> feedingB0 = feed(b, "b0");
        awaitWaiting(feedingB0.thread(), "the catch-up b0's fold asked for to wait for b1's delivery");
        b.stopIfNotCatchingUp();
        assertThat(thrownWithin(feedingB0)).as("what feeding b0 threw, once the stop refused the catch-up it asked for").isNull();
        assertThat(resultOf(feedWithoutWaiting(b, "b2"))).as("b2 buffered while b1 is still delivered").isTrue();

        // When
        b1.release.countDown();

        // Then
        assertThat(thrownWithin(feedingA)).as("what feeding a threw").isNull();
        assertAll(
                () -> assertThat(foldOfAOpenAtEachStart).as("whether A's fold still ran at each start of a thread for C's asked catch-up").containsExactly(false),
                () -> assertThat(viewOfB.applied).as("what B applied").containsExactly("b0", "b1", "b2"));
    }

    private record Deferred(BlockingHandover<String, String> h, Call<Void> feedingK1) {
    }

    // H live, k1's delivery held, and the catch-up k0's fold asked for refused by a stop while it waited for k1
    private static Deferred askedCatchUpRefusedWhileK1IsDelivered(View view, Hold k1) {
        return askedCatchUpRefusedWhileK1IsDelivered(
                BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T"), view, k1);
    }

    private static Deferred askedCatchUpRefusedWhileK1IsDelivered(BlockingHandover<String, String> h, View view, Hold k1) {
        view.on("k0", attempt -> h.catchUp(new NothingToReplay()));
        assertThat(h.catchUp(new AlreadyCaughtUp())).as("H went live").isTrue();
        Call<Void> feedingK1 = feed(h, "k1");
        awaitLatch(k1.started);
        Call<Void> feedingK0 = feed(h, "k0");
        awaitWaiting(feedingK0.thread(), "the catch-up k0's fold asked for to wait for k1's delivery");
        h.stopIfNotCatchingUp();
        assertThat(thrownWithin(feedingK0)).as("what feeding k0 threw, once the stop refused the catch-up it asked for").isNull();
        return new Deferred(h, feedingK1);
    }

    /** Applies a payload once the behaviour set for it returns, counting the attempts per payload */
    private static final class View implements Consumer<String> {
        final List<String> applied = new CopyOnWriteArrayList<>();
        private final Map<String, Behaviour> behaviours = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

        void on(String payload, Behaviour behaviour) {
            behaviours.put(payload, behaviour);
        }

        @Override
        public void accept(String payload) {
            int attempt = attempts.computeIfAbsent(payload, p -> new AtomicInteger()).incrementAndGet();
            behaviours.getOrDefault(payload, a -> {
            }).beforeApplied(attempt);
            applied.add(payload);
        }
    }

    @FunctionalInterface
    private interface Behaviour {
        void beforeApplied(int attempt);
    }

    private static final class Hold {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        void holdFirstAttempt(int attempt) {
            if (attempt == 1) {
                started.countDown();
                awaitInFold(release);
            }
        }

        void holdFirstAttemptThenThrow(int attempt) {
            if (attempt == 1) {
                holdFirstAttempt(attempt);
                throw new IllegalStateException("first delivery failed");
            }
        }
    }

    private record Call<V>(FutureTask<V> future, Thread thread) {
    }

    private static Call<Void> feed(BlockingHandover<String, String> handover, String payload) {
        return startDaemon(() -> {
            handover.accept(payload);
            return null;
        }, "feeds-" + payload);
    }

    private static Call<Boolean> feedWithoutWaiting(BlockingHandover<String, String> handover, String payload) {
        return startDaemon(() -> handover.acceptReportingDelivery(payload), "feeds-without-waiting-" + payload);
    }

    private static <V> Call<V> startDaemon(Callable<V> task, String name) {
        FutureTask<V> future = new FutureTask<>(task);
        Thread thread = new Thread(future, name);
        thread.setDaemon(true);
        thread.start();
        return new Call<>(future, thread);
    }

    private static <V> V resultOf(Call<V> call) {
        assertThat(call.future()).as(call.thread().getName()).succeedsWithin(FIVE_SECONDS);
        return call.future().resultNow();
    }

    private static Throwable thrownWithin(Call<?> call) {
        try {
            call.future().get(5, TimeUnit.SECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (TimeoutException e) {
            throw new AssertionError(call.thread().getName() + " did not return within 5 seconds");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static boolean joined(Thread thread) {
        try {
            return thread.join(FIVE_SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static boolean eventually(BooleanSupplier condition) {
        long deadline = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
        return true;
    }

    private static void awaitUntil(BooleanSupplier condition, String what) {
        if (!eventually(condition)) {
            throw new AssertionError("timed out waiting for " + what);
        }
    }

    private static void awaitWaiting(Thread thread, String what) {
        awaitUntil(() -> (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING), what);
    }

    private static Thread.State awaitWaitingOrEnded(Thread thread) {
        AtomicReference<Thread.State> seen = new AtomicReference<>();
        awaitUntil(() -> {
            Thread.State state = thread.getState();
            seen.set(state);
            return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING || state == Thread.State.TERMINATED;
        }, thread.getName() + " to wait or end");
        return seen.get();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).as("latch released within 5 seconds").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void awaitInFold(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("fold not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class AlreadyCaughtUp implements BlockingHandover.Source<String> {
        @Override
        public boolean isAlreadyCaughtUp() {
            return true;
        }

        @Override
        public Stream<String> replay() {
            throw new AssertionError("already caught up");
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class HeldInHistoryDone implements BlockingHandover.Source<String> {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @Override
        public boolean isAlreadyCaughtUp() {
            return true;
        }

        @Override
        public Stream<String> replay() {
            throw new AssertionError("already caught up");
        }

        @Override
        public void historyDone() {
            entered.countDown();
            awaitInFold(release);
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class NothingToReplay implements BlockingHandover.Source<String> {
        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            return Stream.empty();
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class Replays implements BlockingHandover.Source<String> {
        private final List<String> history;
        final List<String> alreadyDelivered = new CopyOnWriteArrayList<>();

        Replays(String... history) {
            this.history = List.of(history);
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            return history.stream();
        }

        @Override
        public void alreadyDeliveredByReplay(String payload) {
            alreadyDelivered.add(payload);
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class ReplaysWhile implements BlockingHandover.Source<String> {
        private final BooleanSupplier keepReplaying;
        private final List<String> history;

        ReplaysWhile(BooleanSupplier keepReplaying, String... history) {
            this.keepReplaying = keepReplaying;
            this.history = List.of(history);
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            return history.stream();
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void markCaughtUp() {
        }
    }
}
