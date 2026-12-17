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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel.LiveHandle;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A {@link LiveHandle} that follows takeovers asks the subscription it follows in short slices, and answers false
 * early only when that subscription gave up on starting rather than when it was given no time to start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class LiveHandleTest {

    private static final Duration ONE_MILLI = Duration.ofMillis(1);
    private static final Duration SHORTEST_WAIT_TRUSTED = Duration.ofMillis(4);
    private static final long LEFT_WHEN_HANDED_OVER_NANOS = TimeUnit.MILLISECONDS.toNanos(2);

    @Test
    void waiting_answers_true_when_the_delegate_started_just_after_a_false_to_a_wait_of_a_few_milliseconds() {
        Timeline timeline = new Timeline();
        FalseAtOnceThenStarted delegate = new FalseAtOnceThenStarted(timeline);
        LiveHandle handle = new LiveHandle("id", true, () -> false);
        setLive(handle, new HandsOverWithTwoMillisecondsLeft(delegate, timeline));

        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));
        timeline.event();

        assertThat(delegate.requests)
                .as("the handle must have asked the delegate, or this proves nothing")
                .isNotEmpty();
        Duration firstRequest = delegate.requests.get(0);
        assumeTrue(firstRequest.compareTo(ONE_MILLI) >= 0 && firstRequest.compareTo(SHORTEST_WAIT_TRUSTED) < 0,
                "the first request must be a wait of at least 1 ms and under 4 ms, but was " + firstRequest);
        Duration firstAnswerTook = timeline.upperBoundOfFirstAnswer();
        assumeTrue(firstAnswerTook.compareTo(firstRequest.dividedBy(2)) < 0,
                "the false must have come back in under half of " + firstRequest + ", but took up to " + firstAnswerTook);
        assertThat(started)
                .as("a delegate that answers false at once to a wait of a few milliseconds has not given up on starting")
                .isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_started_subscription_answers_true_to_a_zero_timeout_even_when_the_clock_ticks_while_the_handle_waits(boolean takeoversFollow) {
        LiveHandle handle = new LiveHandle("id", takeoversFollow, () -> false);
        setLive(handle, new TicksBeforeHandingOver(new AlwaysStarted()));

        boolean started = handle.waitUntilStarted(Duration.ZERO);

        assertThat(started)
                .as("a subscription that has started answers true to being asked, however little time the caller gave")
                .isTrue();
    }

    @Test
    void waiting_answers_false_long_before_the_deadline_when_the_delegate_will_never_start() {
        LiveHandle handle = new LiveHandle("id", true, () -> false);
        setLive(handle, CompletableFuture.completedFuture(new CancelledSubscription("id")));
        Duration timeout = Duration.ofSeconds(10);

        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(timeout);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        assertThat(started).isFalse();
        assertThat(elapsed).isLessThan(Duration.ofSeconds(2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waiting_without_a_timeout_returns_when_the_handle_wont_start_though_the_delegate_takes_its_whole_wait_to_say_false(boolean takeoversFollow) {
        LiveHandle handle = new LiveHandle("id", takeoversFollow, () -> true);
        setLive(handle, CompletableFuture.completedFuture(new SleepsItsWholeWaitThenFalse()));

        assertTimeoutPreemptively(Duration.ofSeconds(2), () -> handle.waitUntilStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waiting_with_a_timeout_answers_false_well_before_it_when_the_handle_wont_start_though_the_delegate_takes_its_whole_wait_to_say_false(boolean takeoversFollow) {
        LiveHandle handle = new LiveHandle("id", takeoversFollow, () -> true);
        setLive(handle, CompletableFuture.completedFuture(new SleepsItsWholeWaitThenFalse()));

        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(2));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        assertThat(started).isFalse();
        assertThat(elapsed).isLessThan(Duration.ofSeconds(1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waiting_with_a_timeout_answers_false_well_before_it_when_the_handle_wont_start_while_the_live_subscription_never_arrives(boolean takeoversFollow) {
        // Given
        LiveHandle handle = new LiveHandle("id", takeoversFollow, turnsTrueAfter(Duration.ofMillis(200)));
        setLive(handle, new CompletableFuture<>());

        // When
        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(10));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        assertAll(
                () -> assertThat(started).as("whether the handle of a subscription that won't start answers started").isFalse(),
                () -> assertThat(elapsed).as("how long the wait took").isLessThan(Duration.ofSeconds(2))
        );
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waiting_without_a_timeout_returns_when_the_handle_wont_start_while_the_live_subscription_never_arrives(boolean takeoversFollow) {
        LiveHandle handle = new LiveHandle("id", takeoversFollow, turnsTrueAfter(Duration.ofMillis(200)));
        setLive(handle, new CompletableFuture<>());

        assertTimeoutPreemptively(Duration.ofSeconds(2), () -> handle.waitUntilStarted());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_live_subscription_that_arrives_started_after_more_than_one_slice_answers_true(boolean takeoversFollow) {
        // Given
        LiveHandle handle = new LiveHandle("id", takeoversFollow, () -> false);
        CompletableFuture<Subscription> live = new CompletableFuture<>();
        setLive(handle, live);
        CompletableFuture.delayedExecutor(3 * CatchupSubscription.LONGEST_ASK_NANOS, TimeUnit.NANOSECONDS).execute(() -> live.complete(new AlwaysStarted()));

        // When
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(10));

        // Then
        assertThat(started).as("whether a slow subscription that can still start answers started once it arrives").isTrue();
    }

    @Test
    void a_live_subscription_that_arrives_started_just_as_a_slice_runs_out_answers_true_though_the_handle_wont_start() {
        // Given
        LiveHandle handle = new LiveHandle("id", true, () -> true);
        setLive(handle, new CompletesJustBeforeFirstSliceRunsOut(new AlwaysStarted()));

        // When
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertThat(started).as("whether a subscription that started answers started although a shutdown made the handle wont-start").isTrue();
    }

    @Test
    void a_takeover_whose_subscription_started_answers_true_though_the_subscription_it_replaced_wont_start_and_the_handle_wont_start() {
        // Given
        LiveHandle handle = new LiveHandle("id", true, () -> true);
        handle.live().complete(new TakenOverWhileAsked(handle, new AlwaysStarted()));

        // When
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertThat(started).as("whether the subscription of a takeover that started answers started although a shutdown made the handle wont-start").isTrue();
    }

    @Test
    void a_subscription_seen_started_answers_true_again_after_a_takeover_that_follows_it_is_cancelled() {
        // Given
        LiveHandle handle = new LiveHandle("id", true, () -> true);
        handle.live().complete(new AlwaysStarted());
        boolean startedBeforeTheTakeover = handle.waitUntilStarted(Duration.ofSeconds(5));
        CompletableFuture<Subscription> takeoverResult = new CompletableFuture<>();
        handle.follow(takeoverResult);
        takeoverResult.complete(new CancelledSubscription("id"));

        // When
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertAll(
                () -> assertThat(startedBeforeTheTakeover).as("whether the subscription answered started before the takeover").isTrue(),
                () -> assertThat(started).as("whether a subscription seen started answers started once a takeover that follows it is cancelled").isTrue()
        );
    }

    @Test
    void a_takeover_that_follows_just_as_a_slice_runs_out_answers_true_when_its_subscription_started_though_the_handle_wont_start() {
        // Given
        AtomicReference<LiveHandle> handle = new AtomicReference<>();
        handle.set(new LiveHandle("id", true, takenOverWhenFirstAsked(handle, new AlwaysStarted())));

        // When
        boolean started = handle.get().waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertThat(started).as("whether the subscription of a takeover that followed as a slice ran out answers started although the handle won't start").isTrue();
    }

    @Test
    void a_wait_that_a_takeover_which_is_cancelled_overtakes_answers_true_when_another_wait_saw_the_subscription_start() {
        // Given
        LiveHandle handle = new LiveHandle("id", true, () -> true);
        SeenStartedByAnotherWaitThenTakenOverAndCancelled subscription = new SeenStartedByAnotherWaitThenTakenOverAndCancelled(handle);
        handle.live().complete(subscription);

        // When
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertAll(
                () -> assertThat(subscription.otherWaitAnswer).as("whether the other wait saw the subscription start").isTrue(),
                () -> assertThat(started).as("whether a wait that a cancelled takeover overtakes answers started once another wait saw the start").isTrue()
        );
    }

    @Test
    void a_wait_that_runs_out_its_deadline_answers_false_when_another_wait_saw_the_subscription_start_after_the_deadline() {
        // Given
        LiveHandle handle = new LiveHandle("id", true, () -> false);
        SeenStartedByAnotherWaitAfterTheDeadline subscription = new SeenStartedByAnotherWaitAfterTheDeadline(handle);
        handle.live().complete(subscription);

        // When
        boolean started = handle.waitUntilStarted(Duration.ZERO);

        // Then
        assertAll(
                () -> assertThat(subscription.otherWaitAnswer).as("whether the other wait saw the subscription start").isTrue(),
                () -> assertThat(started).as("whether a wait whose deadline passed before another wait saw the start answers started").isFalse()
        );
    }

    @Test
    void a_wait_that_a_takeover_which_is_cancelled_overtakes_answers_true_when_another_wait_with_an_earlier_deadline_saw_the_start_though_its_answer_came_after_both_deadlines() {
        // Given
        LiveHandle handle = new LiveHandle("id", true, () -> true);
        SeenStartedByAnEarlierDeadlineWaitAnsweringLate subscription = new SeenStartedByAnEarlierDeadlineWaitAnsweringLate(handle);
        handle.live().complete(subscription);

        // When
        boolean started = handle.waitUntilStarted(Duration.ofMillis(500));

        // Then
        assertAll(
                () -> assertThat(subscription.otherWaitAnswer).as("whether the other wait, whose deadline is earlier, saw the subscription start").isTrue(),
                () -> assertThat(started).as("whether a wait answers started when another wait made its successful call by an earlier deadline but got the answer after this wait's deadline").isTrue()
        );
    }

    // Stands for wontStart of a subscription a shutdown forgot, read for the first time just as a takeover that started follows the handle
    private static BooleanSupplier takenOverWhenFirstAsked(AtomicReference<LiveHandle> handle, Subscription takeover) {
        AtomicBoolean asked = new AtomicBoolean();
        return () -> {
            if (!asked.getAndSet(true)) {
                CompletableFuture<Subscription> takeoverResult = new CompletableFuture<>();
                handle.get().follow(takeoverResult);
                takeoverResult.complete(takeover);
            }
            return true;
        };
    }

    // Stands for wontStart of a subscription a cancel forgets after delay
    private static BooleanSupplier turnsTrueAfter(Duration delay) {
        AtomicBoolean wontStart = new AtomicBoolean();
        CompletableFuture.delayedExecutor(delay.toNanos(), TimeUnit.NANOSECONDS).execute(() -> wontStart.set(true));
        return wontStart::get;
    }

    private static void setLive(LiveHandle handle, CompletableFuture<Subscription> live) {
        try {
            Field field = LiveHandle.class.getDeclaredField("live");
            field.setAccessible(true);
            field.set(handle, live);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Cannot set the live future of the handle", e);
        }
    }

    // Bounds how long the handle's first call to the delegate took. The handle measures that call from just before it
    // to just after it, which lies between the first handover and the next event
    private static final class Timeline {
        private final AtomicReference<Long> firstHandedOverAt = new AtomicReference<>();
        private final AtomicReference<Long> nextEventAt = new AtomicReference<>();

        private void firstHandedOver() {
            firstHandedOverAt.set(System.nanoTime());
        }

        private void event() {
            nextEventAt.compareAndSet(null, System.nanoTime());
        }

        private Duration upperBoundOfFirstAnswer() {
            return Duration.ofNanos(nextEventAt.get() - firstHandedOverAt.get());
        }
    }

    // Answers false at once the first time it is asked, as SpringMongoSubscription can after a clock tick, and has started from then on
    private static final class FalseAtOnceThenStarted implements Subscription {
        private final List<Duration> requests = new CopyOnWriteArrayList<>();
        private final Timeline timeline;

        private FalseAtOnceThenStarted(Timeline timeline) {
            this.timeline = timeline;
        }

        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            boolean firstAsk = requests.isEmpty();
            requests.add(timeout);
            if (!firstAsk) {
                timeline.event();
            }
            return !firstAsk;
        }
    }

    // Asked first, it lets another wait of the handle ask it again and see it start, then a takeover follow the handle and be
    // cancelled, and answers false itself, as a wait that read it before the start was seen would
    private static final class SeenStartedByAnotherWaitThenTakenOverAndCancelled implements Subscription {
        private final LiveHandle handle;
        private final AtomicBoolean asked = new AtomicBoolean();
        private volatile boolean otherWaitAnswer;

        private SeenStartedByAnotherWaitThenTakenOverAndCancelled(LiveHandle handle) {
            this.handle = handle;
        }

        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            if (asked.getAndSet(true)) {
                return true;
            }
            otherWaitAnswer = handle.waitUntilStarted(Duration.ofSeconds(1));
            CompletableFuture<Subscription> takeoverResult = new CompletableFuture<>();
            handle.follow(takeoverResult);
            takeoverResult.cancel(false);
            return false;
        }
    }

    // Asked first, it lets the clock move past the moment it was asked, which is at or after the deadline of a wait that gave it no
    // time, then lets another wait of the handle ask it again and see it start, and answers false itself
    private static final class SeenStartedByAnotherWaitAfterTheDeadline implements Subscription {
        private final LiveHandle handle;
        private final AtomicBoolean asked = new AtomicBoolean();
        private volatile boolean otherWaitAnswer;

        private SeenStartedByAnotherWaitAfterTheDeadline(LiveHandle handle) {
            this.handle = handle;
        }

        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            if (asked.getAndSet(true)) {
                return true;
            }
            long askedAt = System.nanoTime();
            while (System.nanoTime() - askedAt <= 0) {
                Thread.onSpinWait();
            }
            otherWaitAnswer = handle.waitUntilStarted(Duration.ofSeconds(1));
            return false;
        }
    }

    // Asked first by a wait of half a second, it lets another wait of a tenth of a second ask it again and answers that call
    // true only once the first wait's deadline has passed, then lets a takeover follow the handle and be cancelled, and
    // answers false itself
    private static final class SeenStartedByAnEarlierDeadlineWaitAnsweringLate implements Subscription {
        private static final long FIRST_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
        private final LiveHandle handle;
        private final AtomicReference<Long> firstAskedAt = new AtomicReference<>();
        private volatile boolean otherWaitAnswer;

        private SeenStartedByAnEarlierDeadlineWaitAnsweringLate(LiveHandle handle) {
            this.handle = handle;
        }

        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            Long askedAt = firstAskedAt.get();
            if (askedAt != null) {
                while (System.nanoTime() - (askedAt + FIRST_WAIT_NANOS) <= 0) {
                    Thread.onSpinWait();
                }
                return true;
            }
            firstAskedAt.set(System.nanoTime());
            otherWaitAnswer = handle.waitUntilStarted(Duration.ofMillis(100));
            CompletableFuture<Subscription> takeoverResult = new CompletableFuture<>();
            handle.follow(takeoverResult);
            takeoverResult.cancel(false);
            return false;
        }
    }

    // Answers false only after sleeping the whole wait it was given
    private static final class SleepsItsWholeWaitThenFalse implements Subscription {
        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            try {
                TimeUnit.NANOSECONDS.sleep(timeout.toNanos());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    private static final class AlwaysStarted implements Subscription {
        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return true;
        }
    }

    // Has a takeover follow the handle and hand over a started subscription the first time it is asked, then answers false
    private static final class TakenOverWhileAsked implements Subscription {
        private final LiveHandle handle;
        private final Subscription takeover;
        private final AtomicBoolean asked = new AtomicBoolean();

        private TakenOverWhileAsked(LiveHandle handle, Subscription takeover) {
            this.handle = handle;
            this.takeover = takeover;
        }

        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            if (!asked.getAndSet(true)) {
                CompletableFuture<Subscription> takeoverResult = new CompletableFuture<>();
                handle.follow(takeoverResult);
                takeoverResult.complete(takeover);
            }
            return false;
        }
    }

    // Its first timed get completes with the delegate and then times out, as a subscription arriving just as the slice ran out
    private static final class CompletesJustBeforeFirstSliceRunsOut extends CompletableFuture<Subscription> {
        private final Subscription delegate;
        private final AtomicBoolean timedOut = new AtomicBoolean();

        private CompletesJustBeforeFirstSliceRunsOut(Subscription delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            if (!timedOut.getAndSet(true)) {
                complete(delegate);
                throw new TimeoutException();
            }
            return super.get(timeout, unit);
        }
    }

    // Already completed, but its first get spins until 2 ms of the timeout are left, then hands out the delegate
    private static final class HandsOverWithTwoMillisecondsLeft extends CompletableFuture<Subscription> {
        private final Subscription delegate;
        private final Timeline timeline;
        private boolean firstGet = true;

        private HandsOverWithTwoMillisecondsLeft(Subscription delegate, Timeline timeline) {
            this.delegate = delegate;
            this.timeline = timeline;
            complete(delegate);
        }

        @Override
        public Subscription get(long timeout, TimeUnit unit) {
            if (!firstGet) {
                timeline.event();
                return delegate;
            }
            firstGet = false;
            long spinUntil = System.nanoTime() + unit.toNanos(timeout) - LEFT_WHEN_HANDED_OVER_NANOS;
            while (System.nanoTime() < spinUntil) {
                Thread.onSpinWait();
            }
            timeline.firstHandedOver();
            return delegate;
        }
    }

    // Already completed, but its get spins until the millisecond clock has ticked, then hands out the delegate
    private static final class TicksBeforeHandingOver extends CompletableFuture<Subscription> {
        private final Subscription delegate;

        private TicksBeforeHandingOver(Subscription delegate) {
            this.delegate = delegate;
            complete(delegate);
        }

        @Override
        public Subscription get(long timeout, TimeUnit unit) {
            long enteredAt = System.currentTimeMillis();
            while (System.currentTimeMillis() <= enteredAt) {
                Thread.onSpinWait();
            }
            return delegate;
        }
    }
}
