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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Each resume that a start runs gets its own thread. A thread that cannot be started costs no resume its run, and the
 * call still waits for every resume.
 */
@DisplayName("StreamCatchupResumeThreadCannotBeStarted")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupResumeThreadCannotBeStartedTest {

    private final CountDownLatch firstResumeEntered = new CountDownLatch(1);
    private final CountDownLatch firstResumeMayReturn = new CountDownLatch(1);
    private final CountDownLatch callEnded = new CountDownLatch(1);
    private final AtomicReference<@Nullable Throwable> callThrew = new AtomicReference<>();

    @AfterEach
    void release_the_held_resume() throws InterruptedException {
        firstResumeMayReturn.countDown();
        callEnded.await(5, TimeUnit.SECONDS);
    }

    @Test
    @Timeout(30)
    void every_resume_runs_once_and_is_waited_for_when_the_second_thread_cannot_be_started() throws InterruptedException {
        // Given
        AtomicInteger firstRuns = new AtomicInteger();
        AtomicInteger secondRuns = new AtomicInteger();
        AtomicInteger thirdRuns = new AtomicInteger();
        List<Runnable> resumeCalls = List.of(
                () -> {
                    firstRuns.incrementAndGet();
                    firstResumeEntered.countDown();
                    HookedSubscriptionModel.awaitLatch(firstResumeMayReturn);
                },
                secondRuns::incrementAndGet,
                thirdRuns::incrementAndGet);
        ThreadFactory threads = secondThreadCannotBeStarted();

        // When
        Thread.ofPlatform().daemon().name("resume-caller").start(() -> {
            try {
                AbstractCatchupSubscriptionModel.runResumesAtOnce(resumeCalls, threads);
            } catch (Throwable e) {
                callThrew.set(e);
            } finally {
                callEnded.countDown();
            }
        });
        boolean firstEntered = firstResumeEntered.await(5, TimeUnit.SECONDS);
        // The bounded wait gives a call that does not wait for the held resume the time to end
        boolean endedWhileHeld = callEnded.await(500, TimeUnit.MILLISECONDS);

        // Then
        assertAll(
                () -> assertThat(firstEntered).as("first resume entered").isTrue(),
                () -> assertThat(callThrew.get()).as("thrown while the first resume was held").isNull(),
                () -> assertThat(endedWhileHeld).as("call ended while the first resume was held").isFalse()
        );

        // When
        firstResumeMayReturn.countDown();
        boolean ended = callEnded.await(5, TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(ended).as("call ended once the first resume was released").isTrue(),
                () -> assertThat(callThrew.get()).as("thrown by the call").isNull(),
                () -> assertThat(firstRuns).as("runs of the first resume").hasValue(1),
                () -> assertThat(secondRuns).as("runs of the second resume").hasValue(1),
                () -> assertThat(thirdRuns).as("runs of the third resume").hasValue(1)
        );
    }

    private static ThreadFactory secondThreadCannotBeStarted() {
        AtomicInteger made = new AtomicInteger();
        return task -> {
            if (made.incrementAndGet() != 2) {
                return Thread.ofPlatform().daemon().unstarted(task);
            }
            return new Thread(task) {
                @Override
                public void start() {
                    throw new OutOfMemoryError("unable to create native thread");
                }
            };
        };
    }
}
