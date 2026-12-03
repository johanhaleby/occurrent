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
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.ReadCountingReader;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.WaitingDomainFeedConfiguration;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * A background domain-feed catch-up that has passed the {@code closing} check but is not yet under way when the whole
 * {@code close()} comes and goes must neither replay nor wait for {@code liveFeedReady()} once it resumes.
 * <p>
 * The catch-up is held in {@code recordCatchingUp(id)} through a Mockito spy of the status bean, and let go only after
 * {@code close()} has returned. The hold is short of the point where the feed takes its stop count, so the stop of the
 * close doesn't reach it. It has to end because the feed reads {@code closing}, whether the feed is ready or not.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedBackgroundCatchupAskedAfterCloseTest {

    private static final Duration MUST_END_WITHIN = Duration.ofSeconds(10);

    @Test
    void a_catch_up_that_resumes_after_close_has_returned_replays_nothing_on_a_feed_that_is_ready() throws InterruptedException {
        resumeAfterClose(true);
    }

    @Test
    void a_catch_up_that_resumes_after_close_has_returned_ends_instead_of_waiting_for_live_feed_ready_on_a_feed_that_is_not_ready() throws InterruptedException {
        resumeAfterClose(false);
    }

    private static void resumeAfterClose(boolean liveFeedReady) throws InterruptedException {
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
        DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
        ReadCountingReader reader = context.getBean(ReadCountingReader.class);
        @SuppressWarnings("unchecked")
        ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
        try {
            await("the background catch-up thread to reach its hold").atMost(20, SECONDS).until(() -> catchUpThread.get() != null);
            Thread thread = catchUpThread.get();
            if (liveFeedReady) {
                feed.liveFeedReady();
            }
            context.close();
            assertThat(thread.isAlive()).as("catch-up thread alive after close() returned").isTrue();

            // When
            release.countDown();

            // Then
            thread.join(MUST_END_WITHIN);
            assertThat(thread.isAlive()).as("catch-up thread alive %s after it was released".formatted(MUST_END_WITHIN)).isFalse();
            assertThat(reader.reads.get()).as("reads of the event store after close() returned").isZero();
            assertThat(views.findById("k")).as("events the projection folded after close() returned").isEmpty();
        } finally {
            release.countDown();
            feed.liveFeedReady();
            context.close();
        }
    }
}
