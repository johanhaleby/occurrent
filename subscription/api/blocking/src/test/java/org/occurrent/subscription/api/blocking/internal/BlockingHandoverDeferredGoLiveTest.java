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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A catch-up that takes live away from a live handover waits for the live deliveries still running, issue #1605. When
 * it returns without a replay, refused by a stop or interrupted, while such a delivery still runs, the handover goes
 * live again once the last of them ends, through a go-live of its own, rather than draining next to a delivery whose
 * outcome it cannot know yet.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverDeferredGoLiveTest {

    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

    // Red on 19a6a53b59: the stop does not end the asked run's wait, so feeding k0 does not return until k1 ends. Going
    // live again is the fallback for a refused run on a handover that was live, since the stop refused only the ask, so
    // the handover is put back the way it was, and k2 waits for the end of k1 so its drain knows what k1 applied.
    @Test
    void a_stop_ends_the_wait_of_an_asked_catch_up_for_a_live_delivery_and_the_handover_goes_live_once_that_delivery_ends() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", k1::holdFirstAttempt);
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
        assertThat(resultOf(feedWithoutWaiting(h, "k2"))).as("k2 buffered while k1 is still delivered").isTrue();
        k1.release.countDown();
        assertThat(thrownWithin(y)).as("what feeding k1 threw").isNull();
        assertThat(eventually(h::isReadyForLiveDelivery)).as("H ready for live delivery once k1 ended").isTrue();
        assertThat(thrownWithin(feed(h, "k3"))).as("what feeding k3 threw").isNull();
        assertThat(view.applied).as("what H applied").containsExactly("k0", "k1", "k2", "k3");
    }

    // Red on 19a6a53b59: the interrupted catch-up drains next to the delivery of k still running, and answers the
    // repeat of k from whether that delivery applied it. It throws, and nothing applies k. Going live again is the
    // fallback for an interrupted catch-up on a live handover, since the interrupt is its caller giving up, not a
    // failure of the handover. Red on 0.34.0 too.
    @Test
    void a_repeat_of_an_in_flight_key_fed_without_waiting_is_applied_when_the_original_delivery_throws_after_the_catch_up_waiting_for_it_is_interrupted() {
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
        thrownWithin(y);
        boolean wentLive = eventually(() -> h.isReadyForLiveDelivery() && view.applied.contains("k"));
        assertAll(
                () -> assertThat(wentLive).as("H ready for live delivery with k applied").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k"));
    }

    // Red on 19a6a53b59: the go-live drains next to the delivery of k still running, answers the repeat of k from
    // whether that delivery applied it, and goes live. The delivery throws, and nothing applies k. Red on 85f73e1c8b:
    // the go-live waits for the delivery of k, which the stop does not end, so it has not returned while k is held
    @Test
    void a_direct_go_live_beside_a_live_delivery_still_running_returns_at_once_and_the_go_live_owed_to_its_end_applies_the_buffered_repeat() {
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
        awaitWaitingOrEnded(w.thread());
        h.stopIfNotCatchingUp();
        boolean wentLive = resultOf(w);

        // Then
        assertAll(
                () -> assertThat(wentLive).as("what the go-live returned").isTrue(),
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

    // Red on 85f73e1c8b: the catch-up waits for the delivery of k, which the stop does not end, so it has not returned
    // while k is held
    @Test
    void a_direct_catch_up_already_caught_up_beside_a_live_delivery_still_running_returns_at_once_and_a_stop_does_not_hold_it() {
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
        Call<Boolean> d = startDaemon(() -> h.catchUp(new AlreadyCaughtUp()), "catches-up-directly");
        awaitWaitingOrEnded(d.thread());
        h.stopIfNotCatchingUp();
        boolean caughtUp = resultOf(d);

        // Then
        assertAll(
                () -> assertThat(caughtUp).as("what the direct catch-up returned").isTrue(),
                () -> assertThat(k.release.getCount()).as("k's delivery still held").isEqualTo(1),
                () -> assertThat(view.applied).as("what H applied while k is held").isEmpty());
        k.release.countDown();
        assertThat(thrownWithin(y)).as("what feeding k threw").isNull();
        assertThat(thrownWithin(c)).as("what the catch-up threw").isNull();
        boolean liveWithB = eventually(() -> h.isReadyForLiveDelivery() && view.applied.contains("b"));
        assertAll(
                () -> assertThat(liveWithB).as("H ready for live delivery with b applied").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k", "b"));
    }

    // Red on 85f73e1c8b: the go-live owed to the end of j drains the repeat of k, which j evicted from the dedup cache,
    // and applies k a second time
    @Test
    void a_repeat_buffered_beside_a_live_delivery_that_applies_its_key_is_not_applied_again_once_a_later_key_evicts_it_from_a_dedup_cache_of_one() {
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
        boolean wentLive = eventually(h::isReadyForLiveDelivery);
        assertAll(
                () -> assertThat(wentLive).as("H ready for live delivery once j ended").isTrue(),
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
        if (awaitWaitingOrEnded(repeat.thread()) == Thread.State.WAITING) {
            repeat.thread().interrupt();
        }
        boolean reported = resultOf(repeat);

        // Then
        held.release.countDown();
        Throwable directThrew = thrownWithin(d);
        k.release.countDown();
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
            awaitUntil(() -> askedRun.get() != null && askedRun.get().getState() == Thread.State.WAITING,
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
    // leaves is on the thread that fed k1, and the owed go-live runs on a thread of its own, so it does not see it.
    @Test
    void an_interrupt_left_by_the_delivery_that_ends_the_wait_does_not_fail_the_owed_go_live() {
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

    // Red on 19a6a53b59 in its given, where the stop does not end the asked run's wait. An interrupt is someone
    // stopping the thread, not a failure of the view, so the drain it ends keeps k2, fed without waiting and never
    // offered again, for the next go-live rather than failing the handover for good. refusesPermanently() is read after
    // that go-live, since a failure, once recorded, stays.
    @Test
    void an_interrupt_inside_the_drain_of_the_owed_go_live_is_not_a_permanent_failure() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", k1::holdFirstAttempt);
        CountDownLatch k2FirstAttempt = new CountDownLatch(1);
        view.on("k2", attempt -> {
            if (attempt == 1) {
                k2FirstAttempt.countDown();
                Thread.currentThread().interrupt();
                throw new IllegalStateException("k2 failed on an interrupt");
            }
        });
        Deferred deferred = askedCatchUpRefusedWhileK1IsDelivered(view, k1);
        BlockingHandover<String, String> h = deferred.h();
        assertThat(resultOf(feedWithoutWaiting(h, "k2"))).as("k2 buffered while k1 is still delivered").isTrue();
        k1.release.countDown();
        assertThat(thrownWithin(deferred.feedingK1())).as("what feeding k1 threw").isNull();
        awaitLatch(k2FirstAttempt);

        // When
        Call<Boolean> goingLive = startDaemon(h::goLive, "goes-live");

        // Then
        assertThat(thrownWithin(goingLive)).as("what the later go-live threw").isNull();
        assertAll(
                () -> assertThat(h.refusesPermanently()).as("H refuses for good").isFalse(),
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k0", "k1", "k2"));
    }

    // Red on 19a6a53b59 in its given, like the two tests above, where the stop does not end the asked run's wait. With
    // the owed go-live's thread not started, no thread is left to drain, so the caller waiting for k3 is answered and
    // offers k3 again rather than waiting for a catch-up that may never come. k2, fed without waiting and never offered
    // again, is kept for the next go-live.
    @Test
    void a_failed_start_of_the_owed_go_live_answers_a_waiting_caller_and_keeps_a_payload_fed_without_waiting_for_the_next_go_live() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", k1::holdFirstAttempt);
        BlockingHandover<String, String> h = new BlockingHandover<>(view, payload -> payload,
                CatchupThenLiveOptions.defaults(), "T", null, thread -> {
            if (thread.getName().startsWith("occurrent-owed-go-live-")) {
                throw new IllegalStateException("owed go-live thread did not start");
            }
            thread.start();
        });
        Deferred deferred = askedCatchUpRefusedWhileK1IsDelivered(h, view, k1);
        assertThat(resultOf(feedWithoutWaiting(h, "k2"))).as("k2 buffered while k1 is still delivered").isTrue();
        Call<Void> w = feed(h, "k3");
        awaitWaiting(w.thread(), "the offer of k3 to wait");

        // When
        k1.release.countDown();

        // Then
        assertThat(thrownWithin(deferred.feedingK1())).as("what feeding k1 threw").isNull();
        assertThat(thrownWithin(w)).as("what the waiting offer of k3 threw")
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class);
        assertThat(h.refusesPermanently()).as("H refuses for good").isFalse();
        assertThat(resultOf(startDaemon(h::goLive, "goes-live"))).as("what the later go-live returned").isTrue();
        assertThat(view.applied).as("what H applied by the later go-live").containsExactly("k0", "k1", "k2");
        assertThat(thrownWithin(feed(h, "k3"))).as("what feeding k3 again threw").isNull();
        assertThat(view.applied).as("what H applied once k3 was fed again").containsExactly("k0", "k1", "k2", "k3");
    }

    // Red on a53e6271da: the direct go-live answers caught up at once, and the first owed go-live thread is the one the
    // end of k1 starts. It does not start, so k2, fed without waiting, stays in the buffer. Here the go-live starts that
    // thread itself and answers the failed start as a stop, and the end of k1 still starts a go-live of its own.
    @Test
    void a_direct_go_live_whose_owed_go_live_thread_does_not_start_returns_false_and_the_end_of_the_live_delivery_still_goes_live() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", k1::holdFirstAttempt);
        BlockingHandover<String, String> h = firstOwedGoLiveThreadNotStarted(view);
        Deferred deferred = askedCatchUpRefusedWhileK1IsDelivered(h, view, k1);
        assertThat(resultOf(feedWithoutWaiting(h, "k2"))).as("k2 buffered while k1 is still delivered").isTrue();

        // When
        boolean wentLive = resultOf(startDaemon(h::goLive, "goes-live"));

        // Then
        assertThat(wentLive).as("what the go-live returned once its thread did not start").isFalse();
        k1.release.countDown();
        assertThat(thrownWithin(deferred.feedingK1())).as("what feeding k1 threw").isNull();
        boolean liveWithK2 = eventually(() -> h.isReadyForLiveDelivery() && view.applied.contains("k2"));
        assertAll(
                () -> assertThat(liveWithK2).as("H ready for live delivery with k2 applied").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k0", "k1", "k2"));
    }

    // Red on a53e6271da: the direct catch-up answers caught up at once, and the first owed go-live thread is the one the
    // end of k1 starts. It does not start, so k2, fed without waiting, stays in the buffer.
    @Test
    void a_direct_catch_up_already_caught_up_whose_owed_go_live_thread_does_not_start_reports_stopped_and_the_end_of_the_live_delivery_still_goes_live() {
        // Given
        View view = new View();
        Hold k1 = new Hold();
        view.on("k1", k1::holdFirstAttempt);
        BlockingHandover<String, String> h = firstOwedGoLiveThreadNotStarted(view);
        Deferred deferred = askedCatchUpRefusedWhileK1IsDelivered(h, view, k1);
        assertThat(resultOf(feedWithoutWaiting(h, "k2"))).as("k2 buffered while k1 is still delivered").isTrue();

        // When
        BlockingHandover.CatchUpOutcome outcome = resultOf(startDaemon(() -> h.catchUpReportingOutcome(new AlreadyCaughtUp()), "catches-up-directly"));

        // Then
        assertThat(outcome).as("what the direct catch-up reported once its thread did not start")
                .isEqualTo(BlockingHandover.CatchUpOutcome.STOPPED);
        k1.release.countDown();
        assertThat(thrownWithin(deferred.feedingK1())).as("what feeding k1 threw").isNull();
        boolean liveWithK2 = eventually(() -> h.isReadyForLiveDelivery() && view.applied.contains("k2"));
        assertAll(
                () -> assertThat(liveWithK2).as("H ready for live delivery with k2 applied").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k0", "k1", "k2"));
    }

    // Red on a53e6271da: the owed go-live drains k, the repeat of k, j and x. j evicts k from the dedup cache, and x's
    // interrupted throw puts back the repeat of k, unanswered until the end of the round, so the next go-live applies
    // k a second time. The owed go-live runs on a thread of its own, so x interrupts that thread, not the test thread.
    @Test
    void a_repeat_of_a_key_an_interrupted_drain_applied_is_not_applied_again_once_a_later_key_evicts_it_from_a_dedup_cache_of_one() {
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
        c.thread().interrupt();
        assertThat(resultOf(c)).as("what the interrupted catch-up returned").isFalse();
        for (String payload : List.of("k", "k", "j", "x")) {
            assertThat(resultOf(feedWithoutWaiting(h, payload))).as(payload + " buffered while k is still delivered").isTrue();
        }
        k.release.countDown();
        assertThat(thrownWithin(feedingK)).as("what feeding k threw").isInstanceOf(IllegalStateException.class);
        awaitLatch(xFirstAttempt);

        // When
        Call<Boolean> goingLive = startDaemon(h::goLive, "goes-live");

        // Then
        assertThat(thrownWithin(goingLive)).as("what the later go-live threw").isNull();
        assertAll(
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isTrue(),
                () -> assertThat(view.applied).as("what H applied").containsExactly("k", "j", "x"));
    }

    // A handover whose first owed go-live thread does not start, and every later one does
    private static BlockingHandover<String, String> firstOwedGoLiveThreadNotStarted(View view) {
        AtomicInteger owedGoLiveStarts = new AtomicInteger();
        return new BlockingHandover<>(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, thread -> {
            if (thread.getName().startsWith("occurrent-owed-go-live-") && owedGoLiveStarts.incrementAndGet() == 1) {
                throw new IllegalStateException("first owed go-live thread did not start");
            }
            thread.start();
        });
    }

    private record Deferred(BlockingHandover<String, String> h, Call<Void> feedingK1) {
    }

    // H live, k1's delivery held, and the catch-up k0's fold asked for refused by a stop while it waited for k1. Leaves
    // the go-live owed to the end of k1.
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
        awaitUntil(() -> thread.getState() == Thread.State.WAITING, what);
    }

    private static Thread.State awaitWaitingOrEnded(Thread thread) {
        AtomicReference<Thread.State> seen = new AtomicReference<>();
        awaitUntil(() -> {
            Thread.State state = thread.getState();
            seen.set(state);
            return state == Thread.State.WAITING || state == Thread.State.TERMINATED;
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
        public void markCaughtUp() {
        }
    }
}
