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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import ch.qos.logback.core.read.ListAppender;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

import java.util.AbstractList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Each resume that a start runs gets its own thread. A platform thread that cannot be started costs no resume its run,
 * since that resume runs on a virtual thread, and the call still waits for every resume. A log call about that failure
 * that does not return keeps no resume from running.
 */
@DisplayName("StreamCatchupResumeThreadCannotBeStarted")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupResumeThreadCannotBeStartedTest {

    private final CountDownLatch firstResumeEntered = new CountDownLatch(1);
    private final CountDownLatch firstResumeMayReturn = new CountDownLatch(1);
    private final CountDownLatch callEnded = new CountDownLatch(1);
    private final AtomicReference<@Nullable Throwable> callThrew = new AtomicReference<>();

    private final OutOfMemoryError threadStartFailure = new OutOfMemoryError("unable to create native thread");
    private final Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final CountDownLatch logEntered = new CountDownLatch(1);
    private final CountDownLatch logMayReturn = new CountDownLatch(1);
    private final UnsynchronizedAppenderBase<ILoggingEvent> heldLog = new UnsynchronizedAppenderBase<>() {
        @Override
        protected void append(ILoggingEvent event) {
            logEntered.countDown();
            HookedSubscriptionModel.awaitLatch(logMayReturn);
        }
    };

    @BeforeEach
    void capture_the_log() {
        logged.start();
        catchupLog.addAppender(logged);
    }

    @AfterEach
    void release_the_held_resume_and_log_call() throws InterruptedException {
        firstResumeMayReturn.countDown();
        logMayReturn.countDown();
        callEnded.await(5, TimeUnit.SECONDS);
        catchupLog.detachAppender(logged);
        catchupLog.detachAppender(heldLog);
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
        ThreadFactory threads = threadCannotBeStarted(2, new AtomicInteger());

        // When
        runResumesAtOnceOnACallerThread(resumeCalls, threads);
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
                () -> assertThat(thirdRuns).as("runs of the third resume").hasValue(1),
                () -> assertThat(logged.list)
                        .filteredOn(event -> event.getLevel() == Level.WARN)
                        .extracting(event -> ((ThrowableProxy) event.getThrowableProxy()).getThrowable())
                        .as("throwables logged at WARN")
                        .containsExactly(threadStartFailure)
        );
    }

    /**
     * A virtual thread needs no native thread, so a resume still runs on one when a platform thread can't be started, and
     * it can't keep the calling thread from trying a thread for the later resumes.
     */
    @Test
    @Timeout(30)
    void a_resume_without_a_thread_runs_on_a_virtual_thread_and_its_failure_reaches_the_caller() throws InterruptedException {
        // Given
        AtomicInteger threadsAskedFor = new AtomicInteger();
        AtomicReference<@Nullable Thread> firstRanOn = new AtomicReference<>();
        AtomicInteger secondRuns = new AtomicInteger();
        AtomicInteger thirdRuns = new AtomicInteger();
        IllegalStateException firstFailure = new IllegalStateException("first resume failed");
        List<Runnable> resumeCalls = List.of(
                () -> {
                    firstRanOn.set(Thread.currentThread());
                    throw firstFailure;
                },
                secondRuns::incrementAndGet,
                thirdRuns::incrementAndGet);
        ThreadFactory threads = threadCannotBeStarted(1, threadsAskedFor);

        // When
        Thread caller = runResumesAtOnceOnACallerThread(resumeCalls, threads);
        boolean ended = callEnded.await(5, TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(ended).as("call ended").isTrue(),
                () -> assertThat(firstRanOn.get()).as("thread the first resume ran on").isNotNull().isNotSameAs(caller).matches(Thread::isVirtual, "is virtual"),
                () -> assertThat(threadsAskedFor).as("threads asked for").hasValue(3),
                () -> assertThat(callThrew.get()).as("thrown by the call").isSameAs(firstFailure),
                () -> assertThat(secondRuns).as("runs of the second resume").hasValue(1),
                () -> assertThat(thirdRuns).as("runs of the third resume").hasValue(1)
        );
    }

    @Test
    @Timeout(30)
    void every_resume_runs_once_while_the_log_call_for_a_thread_that_cannot_be_started_has_not_returned() throws InterruptedException {
        // Given
        AtomicInteger firstRuns = new AtomicInteger();
        AtomicInteger secondRuns = new AtomicInteger();
        AtomicInteger thirdRuns = new AtomicInteger();
        CountDownLatch everyResumeRan = new CountDownLatch(3);
        List<Runnable> resumeCalls = List.of(
                () -> {
                    firstRuns.incrementAndGet();
                    everyResumeRan.countDown();
                },
                () -> {
                    secondRuns.incrementAndGet();
                    everyResumeRan.countDown();
                },
                () -> {
                    thirdRuns.incrementAndGet();
                    everyResumeRan.countDown();
                });
        ThreadFactory threads = threadCannotBeStarted(2, new AtomicInteger());
        heldLog.start();
        catchupLog.addAppender(heldLog);

        // When
        runResumesAtOnceOnACallerThread(resumeCalls, threads);
        boolean logCalled = logEntered.await(5, TimeUnit.SECONDS);
        boolean allRan = everyResumeRan.await(5, TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(logCalled).as("log call made").isTrue(),
                () -> assertThat(allRan).as("every resume ran while the log call was held").isTrue(),
                () -> assertThat(firstRuns).as("runs of the first resume").hasValue(1),
                () -> assertThat(secondRuns).as("runs of the second resume").hasValue(1),
                () -> assertThat(thirdRuns).as("runs of the third resume").hasValue(1)
        );

        // When
        logMayReturn.countDown();
        boolean ended = callEnded.await(5, TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(ended).as("call ended once the log call was released").isTrue(),
                () -> assertThat(callThrew.get()).as("thrown by the call").isNull(),
                () -> assertThat(firstRuns).as("runs of the first resume").hasValue(1),
                () -> assertThat(secondRuns).as("runs of the second resume").hasValue(1),
                () -> assertThat(thirdRuns).as("runs of the third resume").hasValue(1)
        );
    }

    @Test
    @Timeout(30)
    void the_whole_resume_list_is_read_before_the_first_thread_is_asked_for() throws InterruptedException {
        // Given
        AtomicInteger firstRuns = new AtomicInteger();
        AtomicInteger secondRuns = new AtomicInteger();
        AtomicInteger thirdRuns = new AtomicInteger();
        List<Runnable> resumes = List.of(firstRuns::incrementAndGet, secondRuns::incrementAndGet, thirdRuns::incrementAndGet);
        Set<Integer> indexesRead = ConcurrentHashMap.newKeySet();
        List<Runnable> resumeCalls = new AbstractList<>() {
            @Override
            public Runnable get(int index) {
                indexesRead.add(index);
                return resumes.get(index);
            }

            @Override
            public int size() {
                return resumes.size();
            }
        };
        AtomicInteger readWhenFirstThreadWasAskedFor = new AtomicInteger(-1);
        ThreadFactory threads = task -> {
            readWhenFirstThreadWasAskedFor.compareAndSet(-1, indexesRead.size());
            return Thread.ofPlatform().daemon().unstarted(task);
        };

        // When
        runResumesAtOnceOnACallerThread(resumeCalls, threads);
        boolean ended = callEnded.await(5, TimeUnit.SECONDS);

        // Then
        assertAll(
                () -> assertThat(ended).as("call ended").isTrue(),
                () -> assertThat(callThrew.get()).as("thrown by the call").isNull(),
                () -> assertThat(readWhenFirstThreadWasAskedFor).as("resumes read when the first thread was asked for").hasValue(resumes.size()),
                () -> assertThat(firstRuns).as("runs of the first resume").hasValue(1),
                () -> assertThat(secondRuns).as("runs of the second resume").hasValue(1),
                () -> assertThat(thirdRuns).as("runs of the third resume").hasValue(1)
        );
    }

    private Thread runResumesAtOnceOnACallerThread(List<Runnable> resumeCalls, ThreadFactory threads) {
        return Thread.ofPlatform().daemon().name("resume-caller").start(() -> {
            try {
                AbstractCatchupSubscriptionModel.runResumesAtOnce(resumeCalls, threads);
            } catch (Throwable e) {
                callThrew.set(e);
            } finally {
                callEnded.countDown();
            }
        });
    }

    private ThreadFactory threadCannotBeStarted(int failing, AtomicInteger made) {
        return task -> {
            if (made.incrementAndGet() != failing) {
                return Thread.ofPlatform().daemon().unstarted(task);
            }
            return new Thread(task) {
                @Override
                public void start() {
                    throw threadStartFailure;
                }
            };
        };
    }
}
