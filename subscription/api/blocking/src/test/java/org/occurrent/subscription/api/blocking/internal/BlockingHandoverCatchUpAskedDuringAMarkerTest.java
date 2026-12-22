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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.PreDispatchRefusalException;
import org.occurrent.subscription.internal.HandoverMessages;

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
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

// A catch-up's marker runs while it holds the replay turn, and it can wait for an accept(..) on another thread whose
// live fold asks for a catch-up. Every marker here waits for its accepts up to WAIT and records whether they
// returned, so a handover that runs the asked catch-up on the accepting thread fails an assertion rather than hangs.
@DisplayName("BlockingHandoverCatchUpAskedDuringAMarker")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class BlockingHandoverCatchUpAskedDuringAMarkerTest {

    private static final String NOUN = "thing";
    private static final Duration WAIT = Duration.ofSeconds(5);

    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final Map<String, Runnable> folds = new ConcurrentHashMap<>();
    private final List<Thread> threads = new CopyOnWriteArrayList<>();
    private final List<Thread> askedCatchUpThreads = new CopyOnWriteArrayList<>();
    private volatile Consumer<Thread> startAskedCatchUpThread = Thread::start;
    private volatile Function<String, String> dedupId = payload -> payload;
    private final BlockingHandover<String, String> handover = new BlockingHandover<>(this::deliver, payload -> dedupId.apply(payload),
            CatchupThenLiveOptions.defaults(), NOUN, null, thread -> {
        askedCatchUpThreads.add(thread);
        startAskedCatchUpThread.accept(thread);
    });

    @AfterEach
    void endEveryThread() throws InterruptedException {
        List<Thread> started = Stream.concat(threads.stream(), askedCatchUpThreads.stream())
                .filter(thread -> thread.getState() != Thread.State.NEW).toList();
        for (Thread thread : started) {
            thread.interrupt();
        }
        for (Thread thread : started) {
            thread.join(WAIT);
        }
    }

    @Nested
    class When_a_live_fold_asks_for_a_catch_up_while_a_marker_waits_for_its_accept {

        @Test
        void the_accept_returns_before_the_marker_does_and_the_asked_catch_up_replays_once_after_it() {
            // Given
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(asked), List.of(feeding("p")));

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            awaitUntil("the asked catch-up writes its marker", asked.markerWritten::get);
            Thread accepting = marker.accepts.getFirst().thread();
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(marker.askedReplaysWhenItReturned).as("asked replays before the marker returned").hasValue(0);
                softly.assertThat(asked.lookupThreads).as("lookups of asked on the accepting thread, the one from inside its fold")
                        .filteredOn(thread -> thread == accepting).hasSize(1);
                softly.assertThat(askedCatchUpThreads).as("threads the asks were handed to").hasSize(1);
                softly.assertThat(asked.lookupThreads).as("lookups of asked").containsAll(askedCatchUpThreads);
                softly.assertThat(asked.replayThreads).as("the threads the asked catch-up replayed on").isEqualTo(askedCatchUpThreads);
                softly.assertThat(asked.replays).as("asked replays").hasValue(1);
                softly.assertThat(applied).containsExactly("r1", "p", "r2");
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once the asked catch-up ended").isTrue();
            });
        }

        @Test
        void two_accepts_during_the_marker_return_and_their_asks_replay_the_history_once_after_it() {
            // Given
            AtomicBoolean sharedMarker = new AtomicBoolean();
            TestSource askedFirst = new TestSource(sharedMarker, "r2");
            TestSource askedSecond = new TestSource(sharedMarker, "r2");
            folds.put("p1", () -> handover.catchUp(askedFirst));
            folds.put("p2", () -> handover.catchUp(askedSecond));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(askedFirst, askedSecond), List.of(feeding("p1"), feeding("p2")));

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(3)).isEqualTo(true);
            awaitUntil("the asked catch-ups write the marker", sharedMarker::get);
            awaitAskedCatchUpThreadsEnded();
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("both accept(..) calls returned while the marker waited").isTrue();
                softly.assertThat(marker.askedReplaysWhenItReturned).as("asked replays before the marker returned").hasValue(0);
                softly.assertThat(askedFirst.replays.get() + askedSecond.replays.get()).as("replays of the shared history").isEqualTo(1);
                softly.assertThat(applied).containsExactly("r1", "p1", "p2", "r2");
            });
        }
    }

    @Nested
    class When_the_asked_catch_up_already_waits_for_the_turn_as_the_marker_starts {

        @Test
        void the_accept_returns_before_the_marker_does_and_the_asked_catch_up_replays_once_after_it() {
            // Given
            goLive();
            TestSource marking = new TestSource("r1");
            AskAfterTheFold ask = askedByTheFoldOf("p", marking, false);
            Call<?> accept = start(() -> handover.accept("p"));
            awaitLatch(ask.asking());
            marking.whileReplaying = () -> awaitWaiting(accept);
            Marker marker = marker(marking, List.of(ask.source()), List.of(() -> accept));

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            awaitUntil("the asked catch-up writes its marker", ask.source().markerWritten::get);
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(marker.askedReplaysWhenItReturned).as("asked replays before the marker returned").hasValue(0);
                softly.assertThat(ask.source().replays).as("asked replays").hasValue(1);
                softly.assertThat(applied).containsExactly("p", "r1", "r2");
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once the asked catch-up ended").isTrue();
            });
        }

        @Test
        void the_accept_returns_before_the_marker_does_and_an_asked_source_already_caught_up_neither_replays_nor_is_marked() {
            // Given
            goLive();
            TestSource marking = new TestSource("r1");
            AskAfterTheFold ask = askedByTheFoldOf("p", marking, true);
            Call<?> accept = start(() -> handover.accept("p"));
            awaitLatch(ask.asking());
            marking.whileReplaying = () -> awaitWaiting(accept);
            Marker marker = marker(marking, List.of(ask.source()), List.of(() -> accept));

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            awaitAskedCatchUpThreadsEnded();
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(ask.source().replays).as("asked replays").hasValue(0);
                softly.assertThat(ask.source().markerWritten).as("asked marker written").isFalse();
                softly.assertThat(applied).containsExactly("p", "r1");
                softly.assertThat(handover.acceptIfLive("after")).as("live after both catch-ups").isTrue();
            });
        }
    }

    @Nested
    class When_the_handed_off_catch_up_waits_for_the_marker {

        @Test
        void a_marker_that_throws_leaves_the_asked_catch_up_unreplayed_and_the_handover_refusing_later_payloads() {
            // Given
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(asked), List.of(feeding("p")));
            IllegalStateException markerFailure = new IllegalStateException("marker failed");
            marker.afterTheAccepts = () -> {
                throw markerFailure;
            };

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker throws").failsWithin(WAIT.multipliedBy(2))
                    .withThrowableThat().havingRootCause().isSameAs(markerFailure);
            awaitAskedCatchUpThreadsEnded();
            Throwable later = catchThrowable(() -> handover.accept("later"));
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(marker.accepts.getFirst().result()).as("the accept(..) the marker waited for").succeedsWithin(WAIT);
                softly.assertThat(asked.replays).as("asked replays").hasValue(0);
                softly.assertThat(asked.markerWritten).as("asked marker written").isFalse();
                softly.assertThat(handover.refusesPermanently()).isTrue();
                softly.assertThat(later).as("what a later accept(..) threw").isInstanceOf(PreDispatchRefusalException.class);
                softly.assertThat(applied).containsExactly("r1", "p");
            });
        }

        // The stop reaches the asked catch-up through keepReplaying() once its replay has the turn
        @Test
        void a_stop_for_the_asked_source_leaves_its_history_unapplied_and_unmarked_and_the_handover_live() {
            // Given
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(asked), List.of(feeding("p")));
            marker.afterTheAccepts = () -> {
                awaitAskedCatchUpThreadWaiting();
                asked.keepReplaying = () -> false;
                handover.stopIfNotCatchingUp();
            };

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            awaitAskedCatchUpThreadsEnded();
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(asked.replays.get()).as("asked replays opened").isLessThanOrEqualTo(1);
                softly.assertThat(asked.markerWritten).as("asked marker written").isFalse();
                softly.assertThat(handover.acceptIfLive("after")).as("live after the stopped catch-up").isTrue();
                softly.assertThat(applied).containsExactly("r1", "p", "after");
            });
        }

        @Test
        void a_stop_for_another_source_leaves_the_asked_catch_up_replaying_once() {
            // Given
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(asked), List.of(feeding("p")));
            marker.afterTheAccepts = () -> {
                awaitAskedCatchUpThreadWaiting();
                handover.stopIfNotCatchingUp();
            };

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            awaitUntil("the asked catch-up writes its marker", asked.markerWritten::get);
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(asked.replays).as("asked replays").hasValue(1);
                softly.assertThat(applied).containsExactly("r1", "p", "r2");
            });
        }
    }

    // The thread the asks go to is held unstarted until the marker has returned and a payload is fed after it
    @Nested
    class When_the_marker_returns_before_the_thread_the_asks_go_to_starts {

        @Test
        void a_payload_fed_after_the_marker_is_applied_after_the_replay_of_a_catch_up_asked_during_it() {
            // Given
            holdTheAskedCatchUpThread();
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(asked), List.of(feeding("p")));
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker waits")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);

            // When
            Call<?> after = feedUntilAppliedOrWaiting("after");
            startTheHeldAskedCatchUpThread();

            // Then
            assertThat(after.result()).as("the accept(..) of the payload fed after the marker").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(asked.replays).as("asked replays").hasValue(1);
                softly.assertThat(applied).containsExactly("r1", "p", "r2", "after");
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once the asked catch-up ended").isTrue();
            });
        }

        @Test
        void a_payload_fed_after_the_marker_is_applied_after_the_replay_of_a_catch_up_that_stepped_aside_from_its_wait() {
            // Given
            goLive();
            holdTheAskedCatchUpThread();
            TestSource marking = new TestSource("r1");
            AskAfterTheFold ask = askedByTheFoldOf("p", marking, false);
            Call<?> accept = start(() -> handover.accept("p"));
            awaitLatch(ask.asking());
            marking.whileReplaying = () -> awaitWaiting(accept);
            Marker marker = marker(marking, List.of(ask.source()), List.of(() -> accept));
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker waits")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);

            // When
            Call<?> after = feedUntilAppliedOrWaiting("after");
            startTheHeldAskedCatchUpThread();

            // Then
            assertThat(after.result()).as("the accept(..) of the payload fed after the marker").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(ask.source().replays).as("asked replays").hasValue(1);
                softly.assertThat(applied).containsExactly("p", "r1", "r2", "after");
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live once the asked catch-up ended").isTrue();
            });
        }

        @Test
        void an_asked_source_caught_up_meanwhile_replays_nothing_and_the_payload_fed_after_the_marker_is_delivered() {
            // Given
            holdTheAskedCatchUpThread();
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            marker(marking, List.of(asked), List.of(feeding("p")));
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker waits")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            asked.markerWritten.set(true);
            Call<?> after = feedUntilAppliedOrWaiting("after");

            // When
            startTheHeldAskedCatchUpThread();

            // Then
            assertThat(after.result()).as("the accept(..) of the payload fed after the marker").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(asked.replays).as("asked replays").hasValue(0);
                softly.assertThat(handover.acceptIfLive("later")).as("live after the asked catch-up").isTrue();
                softly.assertThat(applied).containsExactly("r1", "p", "after", "later");
            });
        }

        @Test
        void a_stop_for_the_asked_source_meanwhile_leaves_its_history_unapplied_and_delivers_the_payload_fed_after_the_marker() {
            // Given
            holdTheAskedCatchUpThread();
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            marker(marking, List.of(asked), List.of(feeding("p")));
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker waits")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            asked.keepReplaying = () -> false;
            handover.stopIfNotCatchingUp();
            Call<?> after = feedUntilAppliedOrWaiting("after");

            // When
            startTheHeldAskedCatchUpThread();

            // Then
            assertThat(after.result()).as("the accept(..) of the payload fed after the marker").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(asked.markerWritten).as("asked marker written").isFalse();
                softly.assertThat(handover.acceptIfLive("later")).as("live after the stopped catch-up").isTrue();
                softly.assertThat(applied).containsExactly("r1", "p", "after", "later");
            });
        }
    }

    @Nested
    class When_the_thread_the_asks_go_to_does_not_start {

        @Test
        void the_accept_throws_the_start_failure_and_the_marking_catch_up_replays_the_ask_once_before_it_returns() {
            // Given
            IllegalStateException startFailure = new IllegalStateException("no thread for you");
            startAskedCatchUpThread = thread -> {
                throw startFailure;
            };
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            Marker marker = marker(marking, List.of(asked), List.of(feeding("p")));

            // When
            Call<Boolean> catchUp = start(() -> handover.catchUp(marking));

            // Then
            assertThat(catchUp.result()).as("the catch-up whose marker waits").succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            assertSoftly(softly -> {
                softly.assertThat(marker.acceptsReturnedWhileItWaited).as("the accept(..) returned while the marker waited for it").isTrue();
                softly.assertThat(marker.accepts.getFirst().result()).as("the accept(..) the marker waited for")
                        .failsWithin(WAIT).withThrowableThat().havingCause().isSameAs(startFailure);
                softly.assertThat(marker.askedReplaysWhenItReturned).as("asked replays before the marker returned").hasValue(0);
                softly.assertThat(asked.replayThreads).as("the threads the asked catch-up replayed on").containsExactly(catchUp.thread());
                softly.assertThat(asked.markerWritten).as("asked marker written").isTrue();
                softly.assertThat(applied).containsExactly("r1", "p", "r2");
            });
        }

        @Test
        void a_payload_fed_after_the_marking_catch_up_returns_is_applied_live() {
            // Given
            startAskedCatchUpThread = thread -> {
                throw new IllegalStateException("no thread for you");
            };
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            marker(marking, List.of(asked), List.of(feeding("p")));
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker waits")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);

            // When
            Call<?> after = start(() -> handover.accept("after"));

            // Then
            assertThat(after.result()).as("the accept(..) of the payload fed after the marking catch-up").succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(asked.replays).as("asked replays").hasValue(1);
                softly.assertThat(applied).containsExactly("r1", "p", "r2", "after");
                softly.assertThat(handover.acceptIfLive("later")).as("live after the marking catch-up").isTrue();
            });
        }

        @Test
        void a_payload_fed_after_the_marker_is_refused_when_the_drain_the_failed_start_runs_cannot_take_its_dedup_key() {
            // Given
            IllegalStateException startFailure = new IllegalStateException("no thread for you");
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            HeldStartFailure start = failTheStartOnceTheMarkerReturned(marking, "p", startFailure);
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker fed p")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            Call<?> after = feedUntilAppliedOrWaiting("after");
            assertThat(after.result()).as("the accept(..) of the payload fed after the marker, buffered").isNotDone();
            IllegalStateException dedupFailure = new IllegalStateException("no key for you");
            dedupId = payload -> {
                if (payload.equals("after")) {
                    throw dedupFailure;
                }
                return payload;
            };

            // When
            start.fail().countDown();

            // Then
            assertThat(after.result()).as("the accept(..) of the payload fed after the marker")
                    .failsWithin(WAIT).withThrowableThat().isInstanceOf(ExecutionException.class)
                    .havingCause().isInstanceOf(PreDispatchRefusalException.class).withMessage(HandoverMessages.catchUpFailed(NOUN))
                    .havingRootCause().isSameAs(dedupFailure);
            assertSoftly(softly -> {
                softly.assertThat(start.accept().result()).as("the accept(..) the marker fed")
                        .failsWithin(WAIT).withThrowableThat().havingCause().isSameAs(startFailure);
                softly.assertThat(applied).containsExactly("r1", "p");
            });
        }

        @Test
        void a_payload_buffered_behind_the_one_the_drain_the_failed_start_runs_is_interrupted_in_is_refused_as_stopped() {
            // Given
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));
            TestSource marking = new TestSource("r1");
            HeldStartFailure start = failTheStartOnceTheMarkerReturned(marking, "p", new IllegalStateException("no thread for you"));
            assertThat(start(() -> handover.catchUp(marking)).result()).as("the catch-up whose marker fed p")
                    .succeedsWithin(WAIT.multipliedBy(2)).isEqualTo(true);
            CountDownLatch delivering = new CountDownLatch(1);
            folds.put("after", () -> {
                delivering.countDown();
                awaitLatch(new CountDownLatch(1));
            });
            feedUntilAppliedOrWaiting("after");
            Call<?> afterThat = feedUntilAppliedOrWaiting("after that");
            assertThat(afterThat.result()).as("the accept(..) of the second payload fed after the marker, buffered").isNotDone();
            start.fail().countDown();
            awaitLatch(delivering);

            // When
            start.accept().thread().interrupt();

            // Then
            assertThat(afterThat.result()).as("the accept(..) of the payload buffered behind the interrupted delivery")
                    .failsWithin(WAIT).withThrowableThat().isInstanceOf(ExecutionException.class)
                    .havingCause().isInstanceOf(PreDispatchRefusalException.class).withMessage(HandoverMessages.stoppedBeforeApplied(NOUN));
            assertSoftly(softly -> {
                softly.assertThat(applied).containsExactly("r1", "p", "after");
                softly.assertThat(handover.isReadyForLiveDelivery()).as("live after the stop").isFalse();
            });
        }
    }

    @Nested
    class Without_a_marker {

        @Test
        void the_catch_up_a_live_fold_asks_for_replays_on_the_accepting_thread_before_the_accept_returns() {
            // Given
            goLive();
            TestSource asked = new TestSource("r2");
            folds.put("p", () -> handover.catchUp(asked));

            // When
            Call<?> accept = start(() -> handover.accept("p"));

            // Then
            assertThat(accept.result()).succeedsWithin(WAIT);
            assertSoftly(softly -> {
                softly.assertThat(asked.replayThreads).as("the threads the asked catch-up replayed on").containsExactly(accept.thread());
                softly.assertThat(asked.markerWritten).as("asked marker written").isTrue();
                softly.assertThat(askedCatchUpThreads).as("threads the asks were handed to").isEmpty();
                softly.assertThat(applied).containsExactly("p", "r2");
            });
        }
    }

    private void deliver(String payload) {
        applied.add(payload);
        folds.getOrDefault(payload, () -> {
        }).run();
    }

    private void goLive() {
        TestSource nothingToReplay = new TestSource();
        nothingToReplay.markerWritten.set(true);
        assertThat(handover.catchUp(nothingToReplay)).isTrue();
    }

    private record AskAfterTheFold(TestSource source, CountDownLatch asking) {
    }

    // The fold of payload asks for a catch-up of the returned source. The first isAlreadyCaughtUp() after that fold
    // returned counts down asking, waits for the replay of marking to start and answers caughtUpThen, as every later
    // call does.
    private AskAfterTheFold askedByTheFoldOf(String payload, TestSource marking, boolean caughtUpThen) {
        CountDownLatch markingReplayStarted = new CountDownLatch(1);
        marking.onReplayStarted = markingReplayStarted::countDown;
        CountDownLatch asking = new CountDownLatch(1);
        AtomicBoolean foldReturned = new AtomicBoolean();
        TestSource asked = new TestSource("r2");
        asked.alreadyCaughtUp = () -> {
            if (!foldReturned.get()) {
                return false;
            }
            if (asking.getCount() > 0) {
                asking.countDown();
                awaitLatch(markingReplayStarted);
            }
            return caughtUpThen;
        };
        folds.put(payload, () -> {
            handover.catchUp(asked);
            foldReturned.set(true);
        });
        return new AskAfterTheFold(asked, asking);
    }

    private static final class Marker {
        private final List<Call<?>> accepts = new CopyOnWriteArrayList<>();
        private final AtomicBoolean acceptsReturnedWhileItWaited = new AtomicBoolean();
        private final AtomicInteger askedReplaysWhenItReturned = new AtomicInteger(-1);
        private volatile Runnable afterTheAccepts = () -> {
        };
    }

    // The marker of marking takes each accept(..) in turn and waits up to WAIT for it, then records how often the asked
    // sources had replayed and runs afterTheAccepts.
    private static Marker marker(TestSource marking, List<TestSource> asked, List<Supplier<Call<?>>> accepts) {
        Marker marker = new Marker();
        marking.whileMarkingCaughtUp = () -> {
            boolean allReturned = true;
            for (Supplier<Call<?>> accept : accepts) {
                Call<?> call = accept.get();
                marker.accepts.add(call);
                allReturned &= endsWithinTheWait(call);
            }
            marker.acceptsReturnedWhileItWaited.set(allReturned);
            marker.askedReplaysWhenItReturned.set(asked.stream().mapToInt(source -> source.replays.get()).sum());
            marker.afterTheAccepts.run();
        };
        return marker;
    }

    private record HeldStartFailure(AtomicReference<Call<?>> fed, CountDownLatch fail) {
        private Call<?> accept() {
            return fed.get();
        }
    }

    // The marker of marking feeds payload and returns once the accept(..) tries to start the thread its asks go to.
    // That start throws startFailure when fail is counted down, after the marking catch-up has returned.
    private HeldStartFailure failTheStartOnceTheMarkerReturned(TestSource marking, String payload, RuntimeException startFailure) {
        CountDownLatch attempted = new CountDownLatch(1);
        CountDownLatch fail = new CountDownLatch(1);
        startAskedCatchUpThread = thread -> {
            attempted.countDown();
            awaitLatch(fail);
            throw startFailure;
        };
        AtomicReference<Call<?>> accept = new AtomicReference<>();
        marking.whileMarkingCaughtUp = () -> {
            accept.set(start(() -> handover.accept(payload)));
            awaitLatch(attempted);
        };
        return new HeldStartFailure(accept, fail);
    }

    private Supplier<Call<?>> feeding(String payload) {
        return () -> start(() -> handover.accept(payload));
    }

    private void awaitAskedCatchUpThreadWaiting() {
        awaitUntil("the thread the asks went to waits inside the handover",
                () -> !askedCatchUpThreads.isEmpty() && askedCatchUpThreads.getFirst().getState() == Thread.State.WAITING);
    }

    private void awaitAskedCatchUpThreadsEnded() {
        for (Thread thread : askedCatchUpThreads) {
            try {
                if (!thread.join(WAIT)) {
                    fail("Not within " + WAIT + ": the thread the asks went to ends");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private void holdTheAskedCatchUpThread() {
        startAskedCatchUpThread = thread -> {
        };
    }

    private void startTheHeldAskedCatchUpThread() {
        assertThat(askedCatchUpThreads).as("threads the asks were handed to").hasSize(1);
        Thread held = askedCatchUpThreads.getFirst();
        assertThat(held.getState()).as("the thread the asks went to, held until now").isEqualTo(Thread.State.NEW);
        held.start();
        awaitAskedCatchUpThreadsEnded();
    }

    // Returns once the payload is applied or its accept(..) waits inside the handover for it to be
    private Call<?> feedUntilAppliedOrWaiting(String payload) {
        Call<?> call = start(() -> handover.accept(payload));
        awaitUntil("the accept(..) of " + payload + " returns or waits inside the handover",
                () -> call.result().isDone() || call.thread().getState() == Thread.State.WAITING);
        return call;
    }

    private Call<?> start(Runnable call) {
        return start(() -> {
            call.run();
            return null;
        });
    }

    private <V> Call<V> start(Callable<V> call) {
        FutureTask<V> result = new FutureTask<>(call);
        Thread thread = Thread.ofPlatform().daemon().name("catch-up-asked-during-a-marker-test-" + threads.size()).unstarted(result);
        threads.add(thread);
        thread.start();
        return new Call<>(thread, result);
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
        private final AtomicBoolean markerWritten;
        private final AtomicInteger replays = new AtomicInteger();
        private final List<Thread> replayThreads = new CopyOnWriteArrayList<>();
        private final List<Thread> lookupThreads = new CopyOnWriteArrayList<>();
        private volatile BooleanSupplier alreadyCaughtUp;
        private volatile BooleanSupplier keepReplaying = () -> true;
        private volatile Runnable onReplayStarted = () -> {
        };
        private volatile Runnable whileReplaying = () -> {
        };
        private volatile Runnable whileMarkingCaughtUp = () -> {
        };

        private TestSource(String... history) {
            this(new AtomicBoolean(), history);
        }

        private TestSource(AtomicBoolean markerWritten, String... history) {
            this.history = List.of(history);
            this.markerWritten = markerWritten;
            this.alreadyCaughtUp = markerWritten::get;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            lookupThreads.add(Thread.currentThread());
            return alreadyCaughtUp.getAsBoolean();
        }

        @Override
        public void replayStarted() {
            onReplayStarted.run();
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            replayThreads.add(Thread.currentThread());
            whileReplaying.run();
            return history.stream();
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void markCaughtUp() {
            whileMarkingCaughtUp.run();
            markerWritten.set(true);
        }
    }
}
