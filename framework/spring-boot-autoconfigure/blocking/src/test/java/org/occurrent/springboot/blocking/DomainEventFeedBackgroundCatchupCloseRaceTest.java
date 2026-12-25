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

package org.occurrent.springboot.blocking;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.WaitingDomainFeedConfiguration;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * A {@code close()} that comes after the background catch-up has passed its {@code closing} check but before it has
 * begun to wait for {@code liveFeedReady()}, on a feed that never gets it. The stop of the close comes while the
 * thread isn't waiting yet, and the catch-up still ends, because {@code close()} sets {@code closing} before it stops
 * and the feed reads {@code closing} again right after it takes its stop count. Otherwise the close waits out the whole
 * shutdown timeout for a thread nothing will end.
 * <p>
 * The thread is held between the check and the wait in {@code recordCatchingUp(id)}, the one call the registrar makes
 * on it after the check, through a Mockito spy of the status bean. The spy lets it go once the closing thread waits
 * for it, which that thread does only after its stop.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedBackgroundCatchupCloseRaceTest {

    // The shutdown timeout is 5 seconds and a catch-up that sees closing ends at once. 2 seconds is far from both, so a
    // slow machine doesn't fail this and a close that gave up on the thread does.
    private static final Duration MUST_CLOSE_WITHIN = Duration.ofSeconds(2);
    private static final Duration MUST_END_WITHIN = Duration.ofSeconds(10);

    @Test
    void a_close_that_lands_before_a_background_catch_up_waits_for_live_feed_ready_ends_it_and_returns_well_before_the_shutdown_timeout() throws InterruptedException {
        // Given
        AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        CountDownLatch release = new CountDownLatch(1);
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        Mockito.doAnswer(invocation -> {
            catchUpThread.set(Thread.currentThread());
            while (release.getCount() > 0) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    // Held until released, whatever interrupts it
                }
            }
            return invocation.callRealMethod();
        }).when(status).recordCatchingUp(anyString());

        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(PushCatchupStatusImpl.class, () -> status);
        context.register(WaitingDomainFeedConfiguration.class);
        context.refresh();
        try {
            await("the background catch-up thread to pass its closing check").atMost(20, SECONDS).until(() -> catchUpThread.get() != null);
            Thread thread = catchUpThread.get();
            Thread closer = new Thread(context::close, "closing-the-context");
            closer.start();
            // close() stops the catch-up before it waits for it, so a close that waits has made its stop
            await("close() to have stopped the catch-up and be waiting for it").atMost(20, SECONDS)
                    .until(() -> Arrays.stream(closer.getStackTrace()).anyMatch(frame -> frame.getClassName().equals("java.util.concurrent.FutureTask")));

            // When
            long releasedAt = System.nanoTime();
            release.countDown();

            // Then
            closer.join(Duration.ofSeconds(30));
            assertThat(closer.isAlive()).as("close() still running").isFalse();
            Duration closedAfterRelease = Duration.ofNanos(System.nanoTime() - releasedAt);
            assertThat(closedAfterRelease).as("time close() took to return once the catch-up was released into its wait").isLessThan(MUST_CLOSE_WITHIN);
            // close() waits on the task's future, which completes before the thread running it exits
            thread.join(MUST_END_WITHIN);
            assertThat(thread.isAlive()).as("background catch-up thread still alive %s after close() returned", MUST_END_WITHIN).isFalse();
        } finally {
            release.countDown();
            context.close();
        }
    }
}
