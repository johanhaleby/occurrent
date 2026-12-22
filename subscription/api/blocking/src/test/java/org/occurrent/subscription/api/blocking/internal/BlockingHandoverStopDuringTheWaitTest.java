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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.CatchUpOutcome;
import org.occurrent.subscription.internal.HandoverMessages;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class BlockingHandoverStopDuringTheWaitTest {

    private static final String NOUN = "thing";
    private static final Duration WAIT = Duration.ofSeconds(5);
    // The first delivery of this payload runs until releaseHeld is counted down
    private static final String HELD = "held";
    // A delivery of this payload throws with its thread interrupted
    private static final String INTERRUPTING = "interrupting";

    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final CountDownLatch deliveringHeld = new CountDownLatch(1);
    private final CountDownLatch releaseHeld = new CountDownLatch(1);
    private final AtomicInteger heldAttempts = new AtomicInteger();
    // A delivery of this payload runs until releaseLater is counted down
    private static final String LATER = "later";

    private final CountDownLatch deliveringLater = new CountDownLatch(1);
    private final CountDownLatch releaseLater = new CountDownLatch(1);
    private final List<Thread> threads = new CopyOnWriteArrayList<>();
    private volatile RuntimeException heldFailure;
    private volatile Runnable whileDeliveringAsking = () -> {
    };
    private final BlockingHandover<String, String> handover = BlockingHandover.create(this::deliver, payload -> payload,
            CatchupThenLiveOptions.defaults(), NOUN);

    @AfterEach
    void endEveryThread() throws InterruptedException {
        releaseHeld.countDown();
        releaseLater.countDown();
        for (Thread thread : threads) {
            thread.interrupt();
        }
        for (Thread thread : threads) {
            thread.join(WAIT);
        }
    }

    @Nested
    class On_a_live_handover {

        @Test
        void the_catch_up_returns_stopped_without_replaying_and_the_handover_is_live_while_the_delivery_still_runs() {
            Call<?> live = liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            stop(source);

            assertThat(catchUp.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            assertSoftly(softly -> {
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live before the delivery ended").isTrue();
                softly.assertThat(handover.acceptIfLive("after")).isTrue();
                softly.assertThat(applied).containsExactly("during", "after");
                softly.assertThat(source.replayStarted).hasValue(0);
                softly.assertThat(source.replays).hasValue(0);
                softly.assertThat(source.markedCaughtUp).isFalse();
            });

            releaseHeld.countDown();
            assertThat(live.result()).succeedsWithin(WAIT);
            assertThat(applied).containsExactly("during", "after", HELD);
        }

        @Test
        void payloads_fed_during_the_wait_are_delivered_in_the_order_they_came() {
            liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            handover.acceptReportingDelivery("p1");
            handover.acceptReportingDelivery("p2");
            handover.acceptReportingDelivery("p3");

            stop(source);

            assertThat(catchUp.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            assertThat(applied).containsExactly("p1", "p2", "p3");
        }

        @Test
        void an_accept_that_waits_for_the_catch_up_returns_with_its_payload_applied_once() {
            Call<?> live = liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            Call<?> waiting = start(() -> handover.accept("during"));
            awaitWaiting(waiting);

            stop(source);

            assertThat(waiting.result()).as("the waiting accept(..)").succeedsWithin(WAIT);
            assertThat(catchUp.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            assertThat(applied).containsExactly("during");
            releaseHeld.countDown();
            assertThat(live.result()).succeedsWithin(WAIT);
            assertThat(applied).containsExactly("during", HELD);
        }

        @Test
        void a_stop_that_came_before_the_wait_ends_it() {
            liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            stop(source);

            Call<CatchUpOutcome> catchUp = start(() -> handover.catchUpReportingOutcome(source));

            assertThat(catchUp.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            assertThat(handover.isReadyForLiveDelivery()).isTrue();
        }

        @Test
        void a_catch_up_whose_source_keeps_replaying_waits_on_and_replays_once_the_delivery_ended() {
            Call<?> live = liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            int asksBeforeTheStop = source.asks.get();

            handover.stopIfNotCatchingUp();
            awaitUntil("the source was asked again after the stop", () -> source.asks.get() > asksBeforeTheStop);
            awaitWaiting(catchUp);

            assertThat(source.replayStarted).hasValue(0);
            releaseHeld.countDown();
            assertThat(live.result()).succeedsWithin(WAIT);
            assertThat(catchUp.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(applied).containsExactly(HELD, "r");
        }

        @Test
        void a_catch_up_asked_for_after_the_stop_of_another_waits_on_and_replays_once_the_delivery_ended() {
            liveDeliveryOfHeld();
            TestSource stopped = new TestSource("r1");
            Call<CatchUpOutcome> first = waitingCatchUp(stopped);
            stop(stopped);
            assertThat(first.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);

            TestSource source = new TestSource("r2");
            Call<CatchUpOutcome> second = waitingCatchUp(source);

            assertThat(source.replayStarted).hasValue(0);
            releaseHeld.countDown();
            assertThat(second.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(applied).containsExactly(HELD, "r2");
        }

        @Test
        void a_stop_of_one_of_two_waiting_catch_ups_leaves_the_other_to_replay() {
            liveDeliveryOfHeld();
            TestSource stopped = new TestSource("r1");
            TestSource source = new TestSource("r2");
            Call<CatchUpOutcome> first = waitingCatchUp(stopped);
            Call<CatchUpOutcome> second = waitingCatchUp(source);

            stop(stopped);

            assertThat(first.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            releaseHeld.countDown();
            assertThat(second.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(applied).containsExactly(HELD, "r2");
        }
    }

    @Nested
    class When_live_traffic_continues_while_a_second_catch_up_waits {

        @Test
        void it_replays_once_the_deliveries_from_before_its_wait_ended_after_the_first_is_stopped() {
            assertTheSecondReplaysAfterTheFirstGaveUp((source, first) -> {
                stop(source);
                assertThat(first.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            });
        }

        @Test
        void it_replays_once_the_deliveries_from_before_its_wait_ended_after_the_first_is_interrupted() {
            assertTheSecondReplaysAfterTheFirstGaveUp((source, first) -> {
                first.thread().interrupt();
                assertThat(first.result()).as("the interrupted catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.INTERRUPTED);
            });
        }

        @Test
        void it_replays_after_the_first_finished_its_replay_and_drain() {
            TestSource nothingToReplay = new TestSource();
            nothingToReplay.alreadyCaughtUp = true;
            assertThat(handover.catchUp(nothingToReplay)).isTrue();
            CountDownLatch replaying = new CountDownLatch(1);
            CountDownLatch releaseReplay = new CountDownLatch(1);
            CountDownLatch marking = new CountDownLatch(1);
            CountDownLatch releaseMarker = new CountDownLatch(1);
            TestSource firstSource = new TestSource("r1");
            firstSource.whileReplaying = () -> {
                replaying.countDown();
                awaitLatch(releaseReplay);
            };
            firstSource.whileMarkingCaughtUp = () -> {
                // Delivered live during the marker and still running when the first returns, so the second waits for it
                start(() -> handover.accept(HELD));
                awaitLatch(deliveringHeld);
                marking.countDown();
                awaitLatch(releaseMarker);
            };
            TestSource secondSource = new TestSource("r2");
            Call<CatchUpOutcome> first = start(() -> handover.catchUpReportingOutcome(firstSource));
            awaitLatch(replaying);
            Call<CatchUpOutcome> second = waitingCatchUp(secondSource);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            releaseReplay.countDown();
            awaitLatch(marking);
            releaseMarker.countDown();
            assertThat(first.result()).as("the first catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);

            // Fed after the first finished while the second still waits, so it buffers behind the second's replay
            Call<?> later = feedLater();
            releaseHeld.countDown();
            awaitUntil("the second catch-up replays while the later delivery has not ended",
                    () -> secondSource.replays.get() == 1);
            releaseLater.countDown();
            assertThat(second.result()).as("the second catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(later.result()).succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(secondSource.markedCaughtUp).isTrue();
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once both catch-ups ended").isTrue();
                softly.assertThat(applied).containsExactlyInAnyOrder("r1", "during", HELD, "r2", LATER);
            });
        }

        @Test
        void it_delivers_what_the_marker_of_the_first_feeds_and_waits_for_on_another_thread() {
            TestSource nothingToReplay = new TestSource();
            nothingToReplay.alreadyCaughtUp = true;
            assertThat(handover.catchUp(nothingToReplay)).isTrue();
            CountDownLatch replaying = new CountDownLatch(1);
            CountDownLatch releaseReplay = new CountDownLatch(1);
            AtomicReference<Call<?>> markersAccept = new AtomicReference<>();
            AtomicBoolean markersAcceptEndedInTheMarker = new AtomicBoolean();
            TestSource firstSource = new TestSource("r1");
            firstSource.whileReplaying = () -> {
                replaying.countDown();
                awaitLatch(releaseReplay);
            };
            firstSource.whileMarkingCaughtUp = () -> {
                Call<?> accept = start(() -> handover.accept("marked"));
                markersAccept.set(accept);
                markersAcceptEndedInTheMarker.set(endsWithinTheWait(accept));
            };
            TestSource secondSource = new TestSource("r2");
            Call<CatchUpOutcome> first = start(() -> handover.catchUpReportingOutcome(firstSource));
            awaitLatch(replaying);
            Call<CatchUpOutcome> second = waitingCatchUp(secondSource);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            releaseReplay.countDown();

            assertThat(first.result()).as("the first catch-up").succeedsWithin(WAIT.multipliedBy(2))
                    .isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(second.result()).as("the second catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(markersAccept.get().result()).as("the marker's accept(..)").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(markersAcceptEndedInTheMarker).as("the marker's accept(..) ended while the marker waited for it")
                        .isTrue();
                softly.assertThat(secondSource.markedCaughtUp).isTrue();
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once both catch-ups ended").isTrue();
                softly.assertThat(applied).containsExactlyInAnyOrder("r1", "during", "marked", "r2");
            });
        }

        private void assertTheSecondReplaysAfterTheFirstGaveUp(BiConsumer<TestSource, Call<CatchUpOutcome>> giveUp) {
            Call<?> live = liveDeliveryOfHeld();
            TestSource firstSource = new TestSource("r1");
            TestSource secondSource = new TestSource("r2");
            Call<CatchUpOutcome> first = waitingCatchUp(firstSource);
            Call<CatchUpOutcome> second = waitingCatchUp(secondSource);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            giveUp.accept(firstSource, first);
            Call<?> later = feedLater();
            releaseHeld.countDown();

            assertThat(live.result()).succeedsWithin(WAIT);
            awaitUntil("the second catch-up replays while the later delivery has not ended",
                    () -> secondSource.replays.get() == 1);
            releaseLater.countDown();
            assertThat(second.result()).as("the second catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(later.result()).succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(secondSource.markedCaughtUp).isTrue();
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once both catch-ups ended").isTrue();
                softly.assertThat(applied).containsExactlyInAnyOrder(HELD, "during", "r2", LATER);
            });
        }

        // Returns once the payload is either being delivered on the returned call's thread or left in the buffer
        private Call<?> feedLater() {
            Call<?> later = start(() -> {
                assertThat(handover.acceptReportingDelivery(LATER)).isTrue();
            });
            awaitUntil("the later payload is being delivered or buffered",
                    () -> later.result().isDone() || deliveringLater.getCount() == 0);
            return later;
        }
    }

    @Nested
    class On_a_handover_that_is_not_live {

        @Test
        void a_waiting_accept_is_refused_and_the_catch_up_returns_stopped() {
            liveDeliveryOfHeld();
            stopTheHandoverInItsDrain();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            Call<?> waiting = start(() -> handover.accept("during"));
            awaitWaiting(waiting);

            stop(source);

            assertThat(catchUp.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            assertThat(waiting.result()).as("the waiting accept(..)").failsWithin(WAIT)
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause()
                    .isInstanceOf(BlockingHandover.PreDispatchRefusalException.class)
                    .withMessage(HandoverMessages.stoppedBeforeApplied(NOUN));
            assertSoftly(softly -> {
                softly.assertThat(handover.isReadyForLiveDelivery()).isFalse();
                softly.assertThat(source.replayStarted).hasValue(0);
                softly.assertThat(applied).isEmpty();
            });
        }

        @Test
        void a_stop_leaves_a_payload_buffered_for_another_waiting_catch_up_to_that_catch_up() {
            liveDeliveryOfHeld();
            TestSource source = new TestSource("r1");
            TestSource stopped = new TestSource("r2");
            Call<CatchUpOutcome> first = waitingCatchUp(source);
            // The first catch-up has paused live delivery, so the second never saw the handover live
            Call<CatchUpOutcome> second = waitingCatchUp(stopped);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            stop(stopped);

            assertThat(second.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            assertThat(handover.isReadyForLiveDelivery()).isFalse();
            assertThat(applied).isEmpty();
            releaseHeld.countDown();
            assertThat(first.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(applied).containsExactly(HELD, "r1", "during");
        }

        // A drain interrupted in a delivery stops the handover, here with the delivery of the held payload still running
        private void stopTheHandoverInItsDrain() {
            Call<CatchUpOutcome> interrupted = waitingCatchUp(new TestSource("r0"));
            handover.acceptReportingDelivery(INTERRUPTING);
            interrupted.thread().interrupt();
            awaitUntil("the interrupted catch-up ended", () -> interrupted.result().isDone());
            assertThat(handover.isReadyForLiveDelivery()).as("live before the wait that is stopped").isFalse();
        }
    }

    @Nested
    class When_the_payload_being_delivered_is_fed_again_during_the_wait {

        @Test
        void it_is_applied_once_when_the_running_delivery_succeeds() {
            Call<?> live = liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            assertThat(handover.acceptReportingDelivery(HELD)).isTrue();

            stop(source);
            assertThat(catchUp.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            releaseHeld.countDown();

            assertThat(live.result()).succeedsWithin(WAIT);
            assertThat(handover.acceptReportingDelivery("after")).isTrue();
            assertThat(applied).containsExactly(HELD, "after");
        }

        @Test
        void it_is_delivered_again_when_the_running_delivery_fails() {
            heldFailure = new IllegalStateException("BOOM");
            Call<?> live = liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            assertThat(handover.acceptReportingDelivery(HELD)).isTrue();

            stop(source);
            assertThat(catchUp.result()).as("the stopped catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
            releaseHeld.countDown();

            assertThat(live.result()).failsWithin(WAIT)
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause()
                    .isSameAs(heldFailure);
            assertThat(handover.acceptReportingDelivery("after")).isTrue();
            assertThat(applied).containsExactly(HELD, "after");
        }
    }

    @Nested
    class The_source_asked_during_the_wait {

        @Test
        void is_asked_without_the_lock() {
            liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            List<String> answers = new CopyOnWriteArrayList<>();
            source.keepReplaying = () -> {
                if (releaseHeld.getCount() > 0) {
                    answers.add(answerOf(start(() -> handover.acceptIfLive("other"))));
                }
                return true;
            };

            Call<CatchUpOutcome> catchUp = start(() -> handover.catchUpReportingOutcome(source));
            awaitUntil("the source was asked when the wait started", () -> answers.size() == 1);
            awaitWaiting(catchUp);
            handover.stopIfNotCatchingUp();
            awaitUntil("the source was asked again after the stop", () -> answers.size() == 2);

            assertThat(answers).as("what acceptIfLive(..) of another thread answered during the ask").containsOnly("false");
        }

        @Test
        void does_not_end_the_wait_by_throwing_once_and_no_payload_is_lost() {
            liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            AtomicBoolean thrown = new AtomicBoolean();
            source.keepReplaying = () -> {
                if (thrown.compareAndSet(false, true)) {
                    throw new IllegalStateException("no answer");
                }
                return true;
            };
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            assertThat(thrown).as("the source threw during the wait").isTrue();
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            releaseHeld.countDown();

            assertThat(catchUp.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
            assertThat(applied).containsExactly(HELD, "r", "during");
        }

        @Test
        void fails_the_replay_when_it_throws_there_too_and_no_payload_is_lost() {
            liveDeliveryOfHeld();
            TestSource source = new TestSource("r");
            IllegalStateException failure = new IllegalStateException("no answer");
            source.keepReplaying = () -> {
                throw failure;
            };
            Call<CatchUpOutcome> catchUp = waitingCatchUp(source);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();
            handover.stopIfNotCatchingUp();

            releaseHeld.countDown();

            assertThat(catchUp.result()).failsWithin(WAIT)
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause()
                    .isSameAs(failure);
            assertThat(applied).containsExactly(HELD, "during");
        }
    }

    @Nested
    class When_the_handovers_own_code_asked_for_the_catch_up {

        @ParameterizedTest
        @ValueSource(ints = {1, 2})
        void a_stop_of_every_ask_ends_the_wait(int asks) {
            Call<?> live = liveDeliveryOfHeld();
            List<TestSource> sources = IntStream.rangeClosed(1, asks).mapToObj(i -> new TestSource("r" + i)).toList();
            Call<?> asking = liveDeliveryAskingFor(sources);
            assertThat(handover.acceptReportingDelivery("during")).isTrue();

            sources.forEach(source -> source.keepReplaying = () -> false);
            handover.stopIfNotCatchingUp();

            assertThat(asking.result()).as("the delivery whose thread waits").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live before the held delivery ended").isTrue();
                softly.assertThat(applied).containsExactly("asking", "during");
                softly.assertThat(sources).allSatisfy(source -> assertThat(source.replayStarted).hasValue(0));
            });
            releaseHeld.countDown();
            assertThat(live.result()).succeedsWithin(WAIT);
            assertThat(applied).containsExactly("asking", "during", HELD);
        }

        @Test
        void an_ask_that_was_not_stopped_keeps_the_wait_and_replays_once_the_delivery_ended() {
            liveDeliveryOfHeld();
            TestSource stopped = new TestSource("r1");
            TestSource source = new TestSource("r2");
            Call<?> asking = liveDeliveryAskingFor(List.of(stopped, source));
            int asksBeforeTheStop = source.asks.get();

            stop(stopped);
            awaitUntil("the source that was not stopped was asked again", () -> source.asks.get() > asksBeforeTheStop);
            awaitWaiting(asking);

            assertThat(source.replayStarted).hasValue(0);
            releaseHeld.countDown();
            assertThat(asking.result()).succeedsWithin(WAIT);
            assertThat(applied).containsExactly("asking", HELD, "r2");
        }

        private Call<?> liveDeliveryAskingFor(List<TestSource> sources) {
            whileDeliveringAsking = () -> sources.forEach(handover::catchUp);
            Call<?> asking = start(() -> handover.accept("asking"));
            awaitWaiting(asking);
            return asking;
        }
    }

    @Nested
    class An_interrupt_during_the_wait {

        @Test
        void returns_interrupted_and_stays_on_the_thread() {
            liveDeliveryOfHeld();
            AtomicBoolean interruptKept = new AtomicBoolean();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = catchUpRecordingTheInterrupt(source, interruptKept);
            awaitWaiting(catchUp);

            catchUp.thread().interrupt();

            assertThat(catchUp.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.INTERRUPTED);
            assertThat(interruptKept).isTrue();
        }

        @Test
        void returns_interrupted_when_the_source_answers_the_stop_on_the_interrupted_thread() {
            liveDeliveryOfHeld();
            AtomicBoolean interruptKept = new AtomicBoolean();
            TestSource source = new TestSource("r");
            Call<CatchUpOutcome> catchUp = catchUpRecordingTheInterrupt(source, interruptKept);
            awaitWaiting(catchUp);

            source.keepReplaying = () -> {
                Thread.currentThread().interrupt();
                return false;
            };
            handover.stopIfNotCatchingUp();

            assertThat(catchUp.result()).as("the stopped and interrupted catch-up").succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.INTERRUPTED);
            assertThat(interruptKept).isTrue();
        }

        private Call<CatchUpOutcome> catchUpRecordingTheInterrupt(TestSource source, AtomicBoolean interruptKept) {
            return start(() -> {
                CatchUpOutcome outcome = handover.catchUpReportingOutcome(source);
                interruptKept.set(Thread.currentThread().isInterrupted());
                return outcome;
            });
        }
    }

    @Test
    void a_stop_does_not_end_a_wait_for_another_catch_up_that_replays() {
        Call<CatchUpOutcome> replaying = start(() -> handover.catchUpReportingOutcome(new TestSource(HELD)));
        awaitLatch(deliveringHeld);
        TestSource stopped = new TestSource("r");
        Call<CatchUpOutcome> waiting = waitingCatchUp(stopped);

        stop(stopped);
        awaitWaiting(waiting);

        assertThat(stopped.asks).as("asks while the other catch-up replays").hasValue(0);
        releaseHeld.countDown();
        assertThat(replaying.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.CAUGHT_UP);
        assertThat(waiting.result()).succeedsWithin(WAIT).isEqualTo(CatchUpOutcome.STOPPED);
        assertThat(applied).containsExactly(HELD);
    }

    private void deliver(String payload) {
        if (payload.equals(HELD) && heldAttempts.incrementAndGet() == 1) {
            deliveringHeld.countDown();
            awaitLatch(releaseHeld);
            if (heldFailure != null) {
                throw heldFailure;
            }
        }
        if (payload.equals(INTERRUPTING)) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted delivery");
        }
        if (payload.equals(LATER)) {
            deliveringLater.countDown();
            awaitLatch(releaseLater);
        }
        applied.add(payload);
        if (payload.equals("asking")) {
            whileDeliveringAsking.run();
        }
    }

    private Call<?> liveDeliveryOfHeld() {
        TestSource nothingToReplay = new TestSource();
        nothingToReplay.alreadyCaughtUp = true;
        assertThat(handover.catchUp(nothingToReplay)).isTrue();
        Call<?> live = start(() -> handover.accept(HELD));
        awaitLatch(deliveringHeld);
        return live;
    }

    private Call<CatchUpOutcome> waitingCatchUp(TestSource source) {
        Call<CatchUpOutcome> catchUp = start(() -> handover.catchUpReportingOutcome(source));
        awaitWaiting(catchUp);
        return catchUp;
    }

    private void stop(TestSource source) {
        source.keepReplaying = () -> false;
        handover.stopIfNotCatchingUp();
    }

    private Call<?> start(Runnable call) {
        return start(() -> {
            call.run();
            return null;
        });
    }

    private <V> Call<V> start(Callable<V> call) {
        FutureTask<V> result = new FutureTask<>(call);
        Thread thread = Thread.ofPlatform().daemon().name("stop-during-the-wait-test-" + threads.size()).unstarted(result);
        threads.add(thread);
        thread.start();
        return new Call<>(thread, result);
    }

    private static String answerOf(Call<?> call) {
        try {
            return String.valueOf(call.result().get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
        } catch (Exception e) {
            return e.toString();
        }
    }

    // A call that throws has ended too, which the caller's own check of its result reports
    private static boolean endsWithinTheWait(Call<?> call) {
        try {
            call.result().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (ExecutionException e) {
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // The latches of this test are awaited with a time limit, so WAITING is the wait inside the handover
    private static void awaitWaiting(Call<?> call) {
        awaitUntil("the call waits inside the handover", () -> {
            if (call.result().isDone()) {
                fail("the call returned without waiting");
            }
            return call.thread().getState() == Thread.State.WAITING;
        });
    }

    private static void awaitUntil(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Not within " + WAIT + ": " + what);
            }
            Thread.onSpinWait();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The latch was not released within 30 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private record Call<V>(Thread thread, FutureTask<V> result) {
    }

    private static final class TestSource implements BlockingHandover.Source<String> {
        private final List<String> history;
        private final AtomicInteger asks = new AtomicInteger();
        private final AtomicInteger replayStarted = new AtomicInteger();
        private final AtomicInteger replays = new AtomicInteger();
        private final AtomicBoolean markedCaughtUp = new AtomicBoolean();
        private volatile boolean alreadyCaughtUp;
        private volatile BooleanSupplier keepReplaying = () -> true;
        private volatile Runnable whileReplaying = () -> {
        };
        private volatile Runnable whileMarkingCaughtUp = () -> {
        };

        private TestSource(String... history) {
            this.history = List.of(history);
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return alreadyCaughtUp;
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            whileReplaying.run();
            return history.stream();
        }

        @Override
        public void replayStarted() {
            replayStarted.incrementAndGet();
        }

        @Override
        public boolean keepReplaying() {
            asks.incrementAndGet();
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void markCaughtUp() {
            whileMarkingCaughtUp.run();
            markedCaughtUp.set(true);
        }
    }
}
