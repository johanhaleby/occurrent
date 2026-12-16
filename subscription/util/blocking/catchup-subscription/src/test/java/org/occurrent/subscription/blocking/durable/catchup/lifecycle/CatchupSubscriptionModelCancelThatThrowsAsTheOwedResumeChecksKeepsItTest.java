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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.onAnOwedResumeThread;

/**
 * A cancel of x on the dispatcher whose live model cancel throws changes nothing, so the resume a {@code start(true)}
 * owes x stays owed also when that resume decides whether it is still owed while the failed cancel puts the record of x
 * back. The records the catch-up children share are swapped for ones that release the read of the owed resume right
 * after the failed cancel has put the record back, and hold the cancel there until the owed resume has decided, so it has
 * returned without resuming x, or it waits for a lock the cancel holds, such as the claim of x.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelCancelThatThrowsAsTheOwedResumeChecksKeepsItTest {

    private static final String CANCEL_THREAD = "cancel-of-x";

    private final OwedResumeDispatcherFixture fixture = new OwedResumeDispatcherFixture();
    private final RecordsWithHooks records = new RecordsWithHooks();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_cancel_whose_live_model_cancel_throws_while_the_owed_resume_asks_whether_it_is_still_owed_leaves_x_resumed_by_the_start() throws Exception {
        // Given the records of the catch-up children are hooked, x is paused, a start owes it the resume, and the live model fails the first cancel of x
        records.swapInto(fixture.model);
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> start = fixture.aStartThatOwesTheResumeOfX();
        IllegalStateException refused = new IllegalStateException("the live model failed the cancel of x on purpose");
        AtomicBoolean cancelFailed = new AtomicBoolean();
        fixture.live.beforeCancel = id -> {
            if (X.equals(id) && cancelFailed.compareAndSet(false, true)) {
                throw refused;
            }
        };

        // And once the failed cancel has put the record of x back, the read of the owed resume answers, and the cancel waits for that resume to decide
        AtomicReference<@Nullable Thread> owedResume = new AtomicReference<>();
        AtomicBoolean releasedOnce = new AtomicBoolean();
        AtomicBoolean owedResumeDecidedFirst = new AtomicBoolean();
        records.afterGet = () -> {
            if (onAnOwedResumeThread()) {
                owedResume.compareAndSet(null, Thread.currentThread());
            }
        };
        records.afterCompute = () -> {
            if (cancelFailed.get() && Thread.currentThread().getName().equals(CANCEL_THREAD) && releasedOnce.compareAndSet(false, true)) {
                fixture.storage.release.countDown();
                owedResumeDecidedFirst.set(awaitTheDecisionOf(owedResume, start));
            }
        };

        // When x is cancelled
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> fixture.model.cancelSubscription(X), daemonExecutor(CANCEL_THREAD));

        // Then the cancel throws what the live model threw, and the start resumes x, which runs and gets an event once
        assertThat(cancel).as("the cancel of x the live model failed").failsWithin(BOUND_SECONDS, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .havingCause().isSameAs(refused);
        assertThat(releasedOnce).as("whether the read of the owed resume was released after the failed cancel put the record of x back").isTrue();
        assertThat(owedResumeDecidedFirst).as("whether the owed resume decided before the failed cancel went on").isTrue();
        assertThat(start).as("the start once its owed resume of x has run").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.model.isRunning(X)).as("whether x runs, resumed by the start the cancel that changed nothing came after").isTrue();
        fixture.publish("live-1");
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.delivered).as("the events delivered to x").containsExactly("live-1"));
        await().during(Duration.ofSeconds(2)).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.delivered).as("the events delivered to x, which is resumed once").containsExactly("live-1"));
    }

    // Whether the owed resume has returned, which its start does once it has, or waits for a lock, which it takes only
    // once it decided that it is still owed. Waits at most BOUND_SECONDS
    private static boolean awaitTheDecisionOf(AtomicReference<@Nullable Thread> owedResume, CompletableFuture<Void> start) {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(BOUND_SECONDS);
        while (System.nanoTime() < until) {
            Thread resuming = owedResume.get();
            if (start.isDone() || resuming != null && waitsForAReentrantLock(resuming)) {
                return true;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        return false;
    }

    private static boolean waitsForAReentrantLock(Thread thread) {
        Thread.State state = thread.getState();
        Object blocker = LockSupport.getBlocker(thread);
        return (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) && blocker != null && blocker.getClass().getEnclosingClass() == ReentrantLock.class;
    }

    // The records of the subscriptions the catch-up children of the dispatcher share, which run a hook of the test after each compute and each get
    private static final class RecordsWithHooks extends ConcurrentHashMap<Object, Object> {
        volatile Runnable afterCompute = () -> {
        };
        volatile Runnable afterGet = () -> {
        };

        void swapInto(CatchupSubscriptionModel model) throws Exception {
            Class<?> catchupModelType = Class.forName("org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel");
            Field subscribed = catchupModelType.getDeclaredField("subscribed");
            subscribed.setAccessible(true);
            int swapped = 0;
            for (Field child : CatchupSubscriptionModel.class.getDeclaredFields()) {
                if (catchupModelType.isAssignableFrom(child.getType())) {
                    child.setAccessible(true);
                    Object childModel = child.get(model);
                    if (childModel != null) {
                        assertThat((ConcurrentHashMap<?, ?>) subscribed.get(childModel)).as("the records of %s before the swap", child.getName()).isEmpty();
                        subscribed.set(childModel, this);
                        swapped++;
                    }
                }
            }
            assertThat(swapped).as("the catch-up children whose records were swapped").isPositive();
        }

        @Override
        public Object compute(Object key, BiFunction<? super Object, ? super Object, ?> remappingFunction) {
            Object computed = super.compute(key, remappingFunction);
            afterCompute.run();
            return computed;
        }

        @Override
        public Object get(Object key) {
            Object found = super.get(key);
            afterGet.run();
            return found;
        }
    }
}
