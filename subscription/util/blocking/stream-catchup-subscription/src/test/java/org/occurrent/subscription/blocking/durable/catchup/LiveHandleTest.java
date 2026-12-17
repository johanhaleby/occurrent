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
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel.LiveHandle;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@link LiveHandle} that follows takeovers asks the subscription it follows in short slices, and answers false
 * early only when that subscription gave up on starting rather than when it was given no time to start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class LiveHandleTest {

    private static final long ONE_MILLI_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final long BEFORE_END_OF_TIMEOUT_NANOS = TimeUnit.MICROSECONDS.toNanos(500);

    @Test
    void waiting_answers_true_when_the_delegate_started_just_after_a_wait_too_short_for_it_to_count() {
        StartsWithinOneMillisecond delegate = new StartsWithinOneMillisecond();
        LiveHandle handle = new LiveHandle("id", true);
        setLive(handle, new ReachesDelegateWithLessThanOneMillisecondLeft(delegate));

        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));

        assertThat(delegate.timeouts)
                .as("the handle must have reached the delegate with a wait that rounds down to nothing, or this proves nothing")
                .isNotEmpty();
        assertThat(delegate.timeouts.get(0))
                .isGreaterThan(Duration.ZERO)
                .isLessThan(Duration.ofMillis(1));
        assertThat(started)
                .as("a delegate that answers false at once to a wait it rounded to zero has not given up on starting")
                .isTrue();
    }

    @Test
    void waiting_answers_false_long_before_the_deadline_when_the_delegate_will_never_start() {
        LiveHandle handle = new LiveHandle("id", true);
        setLive(handle, CompletableFuture.completedFuture(new CancelledSubscription("id")));
        Duration timeout = Duration.ofSeconds(10);

        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(timeout);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        assertThat(started).isFalse();
        assertThat(elapsed).isLessThan(Duration.ofSeconds(2));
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

    // Answers false for a timeout under 1 ms, as DurationToTimeoutConverter turns it into a 0 ms wait, and true from 1 ms
    private static final class StartsWithinOneMillisecond implements Subscription {
        private final List<Duration> timeouts = new CopyOnWriteArrayList<>();

        @Override
        public String id() {
            return "id";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            timeouts.add(timeout);
            return timeout.toNanos() >= ONE_MILLI_NANOS;
        }
    }

    // Already completed, but its first get spins until 500 microseconds of the timeout are left, then hands out the delegate
    private static final class ReachesDelegateWithLessThanOneMillisecondLeft extends CompletableFuture<Subscription> {
        private final Subscription delegate;
        private boolean firstGet = true;

        private ReachesDelegateWithLessThanOneMillisecondLeft(Subscription delegate) {
            this.delegate = delegate;
            complete(delegate);
        }

        @Override
        public Subscription get(long timeout, TimeUnit unit) {
            if (firstGet) {
                firstGet = false;
                long enteredAt = System.nanoTime();
                long spinUntil = enteredAt + unit.toNanos(timeout) - BEFORE_END_OF_TIMEOUT_NANOS;
                while (System.nanoTime() < spinUntil) {
                    Thread.onSpinWait();
                }
            }
            return delegate;
        }
    }
}
