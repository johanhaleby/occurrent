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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.internal.HandoverMessages;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

@DisplayNameGeneration(ReplaceUnderscores.class)
class BlockingHandoverCallerCodeOutsideTheLockTest {

    private static final String NOUN = "thing";
    private static final Duration WAIT = Duration.ofSeconds(3);

    private final ExecutorService executor = Executors.newCachedThreadPool(
            Thread.ofPlatform().daemon().name("caller-code-test-", 0).factory());
    private final List<String> delivered = new CopyOnWriteArrayList<>();

    @AfterEach
    void stopWorkers() {
        executor.shutdownNow();
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void another_thread_can_take_the_lock_while_the_extractor_of_a_live_payload_runs(Entry entry) {
        Hold extracting = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, extracting.firstTimeFor("k"));
        goLive(handover);
        Future<?> live = executor.submit(() -> entry.feed(handover, "k"));
        extracting.awaitEntered();

        assertThat(executor.submit(handover::isReadyForLiveDelivery)).succeedsWithin(WAIT).isEqualTo(true);

        extracting.release();
        assertThat(live).succeedsWithin(WAIT);
        assertThat(delivered).containsExactly("k");
    }

    @Test
    void another_thread_can_take_the_lock_while_the_extractor_of_a_held_payload_runs_in_the_drain() {
        Hold extracting = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, extracting.firstTimeFor("p1"));
        handover.acceptReportingDelivery("p1");
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of(), true)));
        extracting.awaitEntered();

        assertThat(executor.submit(handover::isReadyForLiveDelivery)).succeedsWithin(WAIT).isEqualTo(false);

        extracting.release();
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("p1");
    }

    @Test
    void another_thread_can_take_the_lock_while_keep_replaying_is_asked_for_the_last_time_before_going_live() {
        Hold lastAsk = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, Function.identity());
        handover.acceptReportingDelivery("p");
        Source source = new Source(List.of(), false);
        source.keepReplaying = holdingTheAskAfter("p", lastAsk);
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(source));
        lastAsk.awaitEntered();

        assertThat(executor.submit(handover::isReadyForLiveDelivery)).succeedsWithin(WAIT).isEqualTo(false);

        lastAsk.release();
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
    }

    @Test
    void a_payload_buffered_while_keep_replaying_is_asked_for_the_last_time_is_delivered_before_going_live() {
        Hold lastAsk = new Hold();
        List<String> log = new CopyOnWriteArrayList<>();
        AtomicReference<BlockingHandover<String, String>> target = new AtomicReference<>();
        AtomicBoolean liveWhenLateWasDelivered = new AtomicBoolean();
        BlockingHandover<String, String> handover = handover(payload -> {
            if (payload.equals("late")) {
                liveWhenLateWasDelivered.set(target.get().isReadyForLiveDelivery());
            }
            delivered.add(payload);
            log.add(payload);
        }, Function.identity());
        target.set(handover);
        BlockingHandover<String, String> other = feederOf(handover);
        handover.acceptReportingDelivery("p");
        AtomicBoolean held = new AtomicBoolean();
        Source source = new Source(List.of(), false);
        source.keepReplaying = () -> {
            log.add("keepReplaying");
            if (delivered.contains("p") && held.compareAndSet(false, true)) {
                lastAsk.hold();
            }
            return true;
        };
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(source));
        lastAsk.awaitEntered();

        assertThat(executor.submit(() -> other.accept("late"))).succeedsWithin(WAIT);
        lastAsk.release();

        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertSoftly(softly -> {
            softly.assertThat(delivered).containsExactly("p", "late");
            softly.assertThat(liveWhenLateWasDelivered).isFalse();
            softly.assertThat(log.subList(log.indexOf("late") + 1, log.size())).containsExactly("keepReplaying");
        });
    }

    @Test
    void a_stop_requested_after_keep_replaying_answered_but_before_going_live_makes_the_drain_ask_again() {
        Hold lastAsk = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, Function.identity());
        handover.acceptReportingDelivery("p");
        AtomicBoolean keepGoing = new AtomicBoolean(true);
        AtomicBoolean held = new AtomicBoolean();
        Source source = new Source(List.of(), false);
        source.keepReplaying = () -> {
            boolean answer = keepGoing.get();
            if (delivered.contains("p") && held.compareAndSet(false, true)) {
                lastAsk.hold();
            }
            return answer;
        };
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(source));
        lastAsk.awaitEntered();

        keepGoing.set(false);
        assertThat(executor.submit(handover::stopIfNotCatchingUp)).succeedsWithin(WAIT);
        lastAsk.release();

        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(false);
        assertSoftly(softly -> {
            softly.assertThat(handover.isReadyForLiveDelivery()).isFalse();
            softly.assertThat(source.markedCaughtUp).isFalse();
        });
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void a_payload_that_a_replay_delivered_while_its_extractor_ran_is_not_applied_again(Entry entry) {
        Hold extracting = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, extracting.firstTimeFor("k"));
        goLive(handover);
        Future<?> live = executor.submit(() -> entry.feed(handover, "k"));
        extracting.awaitEntered();
        Source replay = new Source(List.of("k"), false);

        assertThat(executor.submit(() -> handover.catchUp(replay))).succeedsWithin(WAIT).isEqualTo(true);
        extracting.release();

        assertThat(live).succeedsWithin(WAIT);
        assertSoftly(softly -> {
            softly.assertThat(delivered).containsExactly("k");
            softly.assertThat(replay.alreadyDeliveredByReplay).containsExactly("k");
        });
    }

    @Test
    void an_accepted_payload_waits_when_a_replay_is_running_once_its_extractor_returns_and_is_applied_once() {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        BlockingHandover<String, String> handover = handover(holdingOn("h", replaying), extracting.firstTimeFor("k"));
        goLive(handover);
        AtomicReference<Thread> caller = new AtomicReference<>();
        Future<?> live = executor.submit(() -> {
            caller.set(Thread.currentThread());
            handover.accept("k");
        });
        extracting.awaitEntered();
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();

        extracting.release();
        // The extractor's own wait is timed, so WAITING means the payload is in the buffer
        awaitWaiting(caller);
        replaying.release();

        assertThat(live).succeedsWithin(WAIT);
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("h", "k");
    }

    @Test
    void accept_if_live_answers_false_when_a_replay_is_running_once_its_extractor_returns() {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        BlockingHandover<String, String> handover = handover(holdingOn("h", replaying), extracting.firstTimeFor("k"));
        goLive(handover);
        Future<Boolean> live = executor.submit(() -> handover.acceptIfLive("k"));
        extracting.awaitEntered();
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();

        extracting.release();

        assertThat(live).succeedsWithin(WAIT).isEqualTo(false);
        replaying.release();
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("h");
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void a_payload_is_refused_when_a_catch_up_failed_while_its_extractor_ran(Entry entry) {
        Hold extracting = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, extracting.firstTimeFor("k"));
        goLive(handover);
        Future<?> live = executor.submit(() -> entry.feed(handover, "k"));
        extracting.awaitEntered();
        IllegalStateException failure = new IllegalStateException("replay failed");
        Source failing = new Source(List.of(), false);
        failing.replayFailure = failure;

        assertThat(executor.submit(() -> handover.catchUp(failing))).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isSameAs(failure);
        extracting.release();

        assertThat(live).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.catchUpFailed(NOUN))
                .withCause(failure);
        assertThat(delivered).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void a_payload_is_not_applied_when_the_handover_was_stopped_while_its_extractor_ran(Entry entry) {
        Hold extracting = new Hold();
        AtomicReference<BlockingHandover<String, String>> target = new AtomicReference<>();
        BlockingHandover<String, String> handover = handover(payload -> {
            if (payload.equals("h")) {
                target.get().acceptReportingDelivery("b");
            } else if (payload.equals("b")) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted delivery");
            }
            delivered.add(payload);
        }, extracting.firstTimeFor("k"));
        target.set(handover);
        goLive(handover);
        AtomicReference<Boolean> landed = new AtomicReference<>();
        Future<?> live = executor.submit(() -> {
            if (entry == Entry.ACCEPT) {
                handover.accept("k");
            } else {
                landed.set(handover.acceptIfLive("k"));
            }
        });
        extracting.awaitEntered();

        assertThat(executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)))).failsWithin(WAIT);
        assertThat(handover.isReadyForLiveDelivery()).isFalse();
        extracting.release();

        if (entry == Entry.ACCEPT) {
            assertThat(live).failsWithin(WAIT)
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause()
                    .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                    .withMessage(HandoverMessages.stoppedBeforeApplied(NOUN));
        } else {
            assertThat(live).succeedsWithin(WAIT);
            assertThat(landed).hasValue(false);
        }
        assertThat(delivered).containsExactly("h");
    }

    @Test
    void an_extractor_that_throws_in_the_drain_fails_the_catch_up_and_nothing_the_round_took_is_applied() {
        IllegalStateException failure = new IllegalStateException("no key");
        BlockingHandover<String, String> handover = handover(delivered::add, failingFirstTimeFor("p2", () -> {
            throw failure;
        }));
        feedHeld(handover, "p1", "p2", "p3");

        Throwable thrown = catchThrowable(() -> handover.catchUp(new Source(List.of(), true)));

        assertThat(thrown).isSameAs(failure);
        assertThat(delivered).isEmpty();
        assertThat(catchThrowable(() -> handover.acceptReportingDelivery("p4")))
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .hasCause(failure);
    }

    @Test
    void the_next_catch_up_delivers_every_payload_in_order_when_an_extractor_interrupted_the_drain() {
        BlockingHandover<String, String> handover = handover(delivered::add, failingFirstTimeFor("p2", () -> {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted extractor");
        }));
        feedHeld(handover, "p1", "p2", "p3");

        // On its own thread, so the interrupt does not reach the next catch-up
        assertThat(executor.submit(() -> handover.catchUp(new Source(List.of(), true)))).failsWithin(WAIT);
        assertThat(delivered).isEmpty();

        assertThat(executor.submit(() -> handover.catchUp(new Source(List.of(), true))))
                .succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("p1", "p2", "p3");
    }

    @Test
    void an_extractor_returning_null_for_a_held_payload_fails_the_catch_up() {
        BlockingHandover<String, String> handover = handover(delivered::add, payload -> payload.equals("p2") ? null : payload);
        feedHeld(handover, "p1", "p2", "p3");

        Throwable thrown = catchThrowable(() -> handover.catchUp(new Source(List.of(), true)));

        assertThat(thrown)
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .hasMessage(HandoverMessages.dedupKeyRequired());
        assertThat(delivered).isEmpty();
    }

    @Test
    void a_payload_fed_while_the_drain_extracts_keys_is_delivered_after_every_payload_the_drain_took() {
        Hold extracting = new Hold();
        BlockingHandover<String, String> handover = handover(delivered::add, extracting.firstTimeFor("p1"));
        BlockingHandover<String, String> other = feederOf(handover);
        feedHeld(handover, "p1", "p2");
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of(), true)));
        extracting.awaitEntered();

        assertThat(executor.submit(() -> other.accept("late"))).succeedsWithin(WAIT);
        extracting.release();

        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("p1", "p2", "late");
    }

    @Test
    void a_waiting_caller_is_refused_when_a_catch_up_fails_while_the_drain_reads_the_key_of_its_payload() {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        AtomicBoolean extractorReturned = new AtomicBoolean();
        BlockingHandover<String, String> handover = handover(holdingOn("h", replaying),
                marking(extracting.firstTimeFor("k"), "k", extractorReturned));
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        Caller caller = startCaller(() -> handover.accept("k"));
        awaitWaiting(new AtomicReference<>(caller.thread()));
        replaying.release();
        extracting.awaitEntered();
        IllegalStateException failure = new IllegalStateException("caught up check failed");
        Source failing = new Source(List.of(), false);
        failing.caughtUpCheckFailure = failure;

        assertThat(executor.submit(() -> handover.catchUp(failing))).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isSameAs(failure);
        assertThat(caller.outcome()).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.catchUpFailed(NOUN))
                .withCause(failure);
        assertThat(extractorReturned).isFalse();

        extracting.release();
        assertThat(catchUp).succeedsWithin(WAIT);
        assertThat(delivered).containsExactly("h");
    }

    @Test
    void a_waiting_caller_interrupted_while_the_drain_reads_the_key_of_its_payload_is_refused_and_the_payload_is_not_applied() {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        AtomicBoolean extractorReturned = new AtomicBoolean();
        BlockingHandover<String, String> handover = handover(holdingOn("h", replaying),
                marking(extracting.firstTimeFor("k"), "k", extractorReturned));
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        Caller caller = startCaller(() -> handover.accept("k"));
        awaitWaiting(new AtomicReference<>(caller.thread()));
        replaying.release();
        extracting.awaitEntered();

        caller.thread().interrupt();

        assertThat(caller.outcome()).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.interruptedBeforeApplied(NOUN));
        assertThat(extractorReturned).isFalse();
        extracting.release();
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("h");
    }

    @Test
    void a_payload_whose_key_the_drain_is_reading_counts_towards_the_live_buffer_cap() {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        AtomicBoolean extractorReturned = new AtomicBoolean();
        BlockingHandover<String, String> handover = BlockingHandover.create(holdingOn("h", replaying),
                marking(extracting.firstTimeFor("k"), "k", extractorReturned),
                new CatchupThenLiveOptions(CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE, 1), NOUN);
        BlockingHandover<String, String> other = feederOf(handover);
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        Caller caller = startCaller(() -> handover.accept("k"));
        awaitWaiting(new AtomicReference<>(caller.thread()));
        replaying.release();
        extracting.awaitEntered();

        assertThat(executor.submit(() -> other.accept("extra"))).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.bufferOverflow(1));
        assertThat(extractorReturned).isFalse();
        extracting.release();

        assertThat(catchUp).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.catchUpFailed(NOUN));
        assertThat(caller.outcome()).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.catchUpFailed(NOUN));
        assertThat(delivered).containsExactly("h");
    }

    @Test
    void a_payload_whose_caller_gave_up_before_its_key_was_read_does_not_fail_the_catch_up() {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        AtomicBoolean extractorReturned = new AtomicBoolean();
        Function<String, String> holdingOnP1 = marking(extracting.firstTimeFor("p1"), "p1", extractorReturned);
        BlockingHandover<String, String> handover = handover(holdingOn("h", replaying), payload -> {
            if (payload.equals("p2")) {
                throw new IllegalStateException("no key");
            }
            return holdingOnP1.apply(payload);
        });
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        assertThat(executor.submit(() -> handover.acceptReportingDelivery("p1"))).succeedsWithin(WAIT);
        Caller caller = startCaller(() -> handover.accept("p2"));
        awaitWaiting(new AtomicReference<>(caller.thread()));
        replaying.release();
        extracting.awaitEntered();

        caller.thread().interrupt();

        assertThat(caller.outcome()).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.interruptedBeforeApplied(NOUN));
        assertThat(extractorReturned).isFalse();
        extracting.release();
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(executor.submit(() -> handover.accept("later"))).succeedsWithin(WAIT);
        assertThat(delivered).containsExactly("h", "p1", "later");
    }

    @ParameterizedTest
    @EnumSource(LateKey.class)
    void a_payload_whose_caller_gave_up_while_its_key_was_read_does_not_fail_the_catch_up(LateKey lateKey) {
        Hold extracting = new Hold();
        Hold replaying = new Hold();
        AtomicBoolean extractorReturned = new AtomicBoolean();
        BlockingHandover<String, String> handover = handover(holdingOn("h", replaying), payload -> {
            if (!payload.equals("p2")) {
                return payload;
            }
            extracting.hold();
            extractorReturned.set(true);
            if (lateKey == LateKey.THROWS) {
                throw new IllegalStateException("no key");
            }
            return null;
        });
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        assertThat(executor.submit(() -> handover.acceptReportingDelivery("p1"))).succeedsWithin(WAIT);
        Caller caller = startCaller(() -> handover.accept("p2"));
        awaitWaiting(new AtomicReference<>(caller.thread()));
        replaying.release();
        extracting.awaitEntered();

        caller.thread().interrupt();

        assertThat(caller.outcome()).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                .withMessage(HandoverMessages.interruptedBeforeApplied(NOUN));
        assertThat(extractorReturned).isFalse();
        extracting.release();
        assertThat(catchUp).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(executor.submit(() -> handover.accept("later"))).succeedsWithin(WAIT);
        assertThat(delivered).containsExactly("h", "p1", "later");
    }

    private enum LateKey {
        THROWS, RETURNS_NULL
    }

    @Test
    void a_waiting_payload_whose_key_the_drain_cannot_check_is_refused() {
        Hold replaying = new Hold();
        BlockingHandover<String, CheckedKey> handover = checkedKeyHandover(holdingOn("h", replaying), payload ->
                new CheckedKey(payload, payload.equals("k") ? BlockingHandoverCallerCodeOutsideTheLockTest::failKey : () -> {
                }));
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        Caller caller = startCaller(() -> handover.accept("k"));
        awaitWaiting(new AtomicReference<>(caller.thread()));

        replaying.release();

        try {
            assertRefused(caller);
            assertThat(catchUp).failsWithin(WAIT)
                    .withThrowableOfType(ExecutionException.class)
                    .havingRootCause()
                    .withMessage("bad key");
            assertThat(delivered).containsExactly("h");
        } finally {
            caller.thread().interrupt();
        }
    }

    @Test
    void a_waiting_repeat_whose_key_cannot_be_checked_after_the_delivery_is_refused() {
        Hold replaying = new Hold();
        BlockingHandover<String, CheckedKey> handover = checkedKeyHandover(holdingOn("h", replaying), payload ->
                new CheckedKey(payload.substring(0, 1), () -> {
                    // Fails from the first check made once the earlier payload with this key was delivered
                    if (payload.equals("a2") && delivered.contains("a1")) {
                        failKey();
                    }
                }));
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        Caller first = startCaller(() -> handover.accept("a1"));
        awaitWaiting(new AtomicReference<>(first.thread()));
        Caller repeat = startCaller(() -> handover.accept("a2"));
        awaitWaiting(new AtomicReference<>(repeat.thread()));

        replaying.release();

        try {
            assertRefused(repeat);
            assertThat(first.outcome()).succeedsWithin(WAIT);
            assertThat(catchUp).failsWithin(WAIT)
                    .withThrowableOfType(ExecutionException.class)
                    .havingRootCause()
                    .withMessage("bad key");
            assertThat(delivered).containsExactly("h", "a1");
        } finally {
            first.thread().interrupt();
            repeat.thread().interrupt();
        }
    }

    @Test
    void a_round_interrupted_while_checking_keys_leaves_its_payloads_for_a_later_catch_up() {
        Hold replaying = new Hold();
        AtomicBoolean failed = new AtomicBoolean();
        BlockingHandover<String, CheckedKey> handover = checkedKeyHandover(holdingOn("h", replaying), payload ->
                new CheckedKey(payload, () -> {
                    if (payload.equals("bad") && failed.compareAndSet(false, true)) {
                        Thread.currentThread().interrupt();
                        failKey();
                    }
                }));
        Future<Boolean> catchUp = executor.submit(() -> handover.catchUp(new Source(List.of("h"), false)));
        replaying.awaitEntered();
        assertThat(executor.submit(() -> {
            handover.acceptReportingDelivery("a");
            handover.acceptReportingDelivery("bad");
        })).succeedsWithin(WAIT);
        replaying.release();
        assertThat(catchUp).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingRootCause()
                .withMessage("bad key");
        assertThat(delivered).containsExactly("h");

        Future<Boolean> later = executor.submit(() -> handover.catchUp(new Source(List.of(), true)));

        assertThat(later).succeedsWithin(WAIT).isEqualTo(true);
        assertThat(delivered).containsExactly("h", "a", "bad");
    }

    private static void assertRefused(Caller caller) {
        assertThat(caller.outcome()).failsWithin(WAIT)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class);
    }

    private static void failKey() {
        throw new IllegalStateException("bad key");
    }

    private static BlockingHandover<String, CheckedKey> checkedKeyHandover(Consumer<String> deliver,
                                                                           Function<String, CheckedKey> dedupId) {
        return BlockingHandover.create(deliver, dedupId, CatchupThenLiveOptions.defaults(), NOUN);
    }

    // A dedup key whose hashCode runs the test's check before it hashes
    private static final class CheckedKey {
        private final String id;
        private final Runnable check;

        private CheckedKey(String id, Runnable check) {
            this.id = id;
            this.check = check;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof CheckedKey key && id.equals(key.id);
        }

        @Override
        public int hashCode() {
            check.run();
            return id.hashCode();
        }
    }

    private record Caller(Thread thread, Future<?> outcome) {
    }

    // A thread of its own, so a test can interrupt it and still see what the call threw
    private static Caller startCaller(Runnable call) {
        FutureTask<Void> outcome = new FutureTask<>(call, null);
        Thread thread = Thread.ofPlatform().daemon().name("caller-code-test-caller").start(outcome);
        return new Caller(thread, outcome);
    }

    private static Function<String, String> marking(Function<String, String> extractor, String marked, AtomicBoolean returned) {
        return payload -> {
            String key = extractor.apply(payload);
            if (payload.equals(marked)) {
                returned.set(true);
            }
            return key;
        };
    }

    private static BlockingHandover<String, String> handover(Consumer<String> deliver, Function<String, String> dedupId) {
        return BlockingHandover.create(deliver, dedupId, CatchupThenLiveOptions.defaults(), NOUN);
    }

    // A live handover whose delivery feeds the target from inside a handover's own code, which buffers behind a
    // running drain instead of waiting for it
    private BlockingHandover<String, String> feederOf(BlockingHandover<String, String> target) {
        BlockingHandover<String, String> feeder = handover(target::acceptReportingDelivery, Function.identity());
        goLive(feeder);
        return feeder;
    }

    private static void goLive(BlockingHandover<String, String> handover) {
        assertThat(handover.catchUp(new Source(List.of(), true))).isTrue();
    }

    private static void feedHeld(BlockingHandover<String, String> handover, String... payloads) {
        Stream.of(payloads).forEach(handover::acceptReportingDelivery);
    }

    private Consumer<String> holdingOn(String held, Hold hold) {
        return payload -> {
            if (payload.equals(held)) {
                hold.hold();
            }
            delivered.add(payload);
        };
    }

    // Holds the first ask made after the payload was delivered, which is the one right before going live
    private BooleanSupplier holdingTheAskAfter(String payload, Hold hold) {
        AtomicBoolean held = new AtomicBoolean();
        return () -> {
            if (delivered.contains(payload) && held.compareAndSet(false, true)) {
                hold.hold();
            }
            return true;
        };
    }

    private static Function<String, String> failingFirstTimeFor(String failing, Runnable failure) {
        AtomicBoolean failed = new AtomicBoolean();
        return payload -> {
            if (payload.equals(failing) && failed.compareAndSet(false, true)) {
                failure.run();
            }
            return payload;
        };
    }

    // Only for a state no latch can announce, a caller parked in the handover's own wait
    private static void awaitWaiting(AtomicReference<Thread> caller) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (caller.get().getState() != Thread.State.WAITING) {
            assertThat(System.nanoTime() - deadline).as("caller waits for the drain within %s", WAIT).isNegative();
            Thread.onSpinWait();
        }
    }

    private enum Entry {
        ACCEPT {
            @Override
            void feed(BlockingHandover<String, String> handover, String payload) {
                handover.accept(payload);
            }
        },
        ACCEPT_IF_LIVE {
            @Override
            void feed(BlockingHandover<String, String> handover, String payload) {
                assertThat(handover.acceptIfLive(payload)).isTrue();
            }
        };

        abstract void feed(BlockingHandover<String, String> handover, String payload);
    }

    private static final class Hold {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicBoolean used = new AtomicBoolean();

        Function<String, String> firstTimeFor(String held) {
            return payload -> {
                if (payload.equals(held) && used.compareAndSet(false, true)) {
                    hold();
                }
                return payload;
            };
        }

        void hold() {
            entered.countDown();
            // Longer than WAIT, so an assertion made while this is held fails before the hold gives up
            await(released, Duration.ofSeconds(10), "the test released the held callback");
        }

        void awaitEntered() {
            await(entered, WAIT, "the callback was entered");
        }

        void release() {
            released.countDown();
        }

        private static void await(CountDownLatch latch, Duration limit, String description) {
            try {
                assertThat(latch.await(limit.toMillis(), TimeUnit.MILLISECONDS)).as(description).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(description, e);
            }
        }
    }

    private static final class Source implements BlockingHandover.Source<String> {
        private final List<String> history;
        private final boolean alreadyCaughtUp;
        private final List<String> alreadyDeliveredByReplay = new CopyOnWriteArrayList<>();
        private volatile BooleanSupplier keepReplaying = () -> true;
        private volatile RuntimeException replayFailure;
        private volatile RuntimeException caughtUpCheckFailure;
        private volatile boolean markedCaughtUp;

        private Source(List<String> history, boolean alreadyCaughtUp) {
            this.history = history;
            this.alreadyCaughtUp = alreadyCaughtUp;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            if (caughtUpCheckFailure != null) {
                throw caughtUpCheckFailure;
            }
            return alreadyCaughtUp;
        }

        @Override
        public Stream<String> replay() {
            if (replayFailure != null) {
                throw replayFailure;
            }
            return history.stream();
        }

        @Override
        public void markCaughtUp() {
            markedCaughtUp = true;
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void alreadyDeliveredByReplay(String payload) {
            alreadyDeliveredByReplay.add(payload);
        }
    }
}
