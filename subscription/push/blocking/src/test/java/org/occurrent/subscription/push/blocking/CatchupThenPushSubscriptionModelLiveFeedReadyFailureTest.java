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

package org.occurrent.subscription.push.blocking;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * What a catch-up that waits for {@code liveFeedReady()} does when the live buffer fills while it waits, or when its
 * thread is interrupted (ADR 189).
 * <p>
 * The feed is fed through {@link PushSubscriptionModel#accept(CloudEvent)}, because that is the call that buffers
 * during a catch-up, and nothing is read from the store until the wait is over.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelLiveFeedReadyFailureTest {

    private static final String SUBSCRIPTION_ID = "projection";
    private static final String REPLAY_THREAD_PREFIX = "occurrent-push-catchup-";

    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
    private final ReplayThreadRecordingAppender replayThreadRecorder = new ReplayThreadRecordingAppender();
    private Logger modelLog;
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private CatchupThenPushSubscriptionModel model;

    @BeforeEach
    void recordTheReplayThread() {
        replayThreadRecorder.start();
        modelLog = (Logger) LoggerFactory.getLogger(CatchupThenPushSubscriptionModel.class);
        modelLog.addAppender(replayThreadRecorder);
    }

    @AfterEach
    void shutDown() {
        if (model != null) {
            model.shutdown();
        }
        modelLog.detachAppender(replayThreadRecorder);
        replayThreadRecorder.stop();
    }

    @Test
    void a_live_buffer_that_fills_up_while_the_catch_up_waits_for_the_live_feed_fails_the_catch_up_with_no_marker_and_refuses_later_events() {
        // Given
        store.write("stream", List.of(event("history")));
        model = new CatchupThenPushSubscriptionModel(store, liveFeed, marker, new CatchupThenLiveOptions(10, 2));
        Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        liveFeed.accept(event("live-1"));
        liveFeed.accept(event("live-2"));

        // When
        Throwable overflowingEvent = catchThrowable(() -> liveFeed.accept(event("live-3")));

        // Then
        assertThat(overflowingEvent).as("what accept(..) threw for the event that found the buffer full").isNotNull().hasMessageContaining("buffer overflowed");
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the buffer overflowed").isFalse());
        assertThat(catchThrowable(subscription::waitUntilStarted)).as("what the handle threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Catch-up failed").cause().hasMessageContaining("buffer overflowed");
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker").isFalse();
        assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("ready for live delivery after the failed catch-up").isFalse();
        assertThat(catchThrowable(() -> liveFeed.accept(event("live-4")))).as("what accept(..) threw for a later event the subscription would receive")
                .isNotNull().hasMessageContaining("Catch-up failed");

        // When
        liveFeed.liveFeedReady();

        // Then
        assertThat(handled).as("events the handler received, from the replay or from the live feed").isEmpty();
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the live feed was ready").isFalse();
    }

    @Test
    void an_interrupt_every_time_the_catch_up_waits_for_the_live_feed_gives_the_retries_up_and_the_handle_throws_with_the_interrupt_flag_set() {
        // Given
        store.write("stream", List.of(event("history")));
        model = new CatchupThenPushSubscriptionModel(store, liveFeed, marker);
        Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        Thread replayThread = awaitReplayThreadWaitingForTheLiveFeed();

        // When
        // Three interrupts are retried, each after a wait of its own, and the fourth is given up
        for (int retried = 1; retried <= 3; retried++) {
            interruptAndAwaitTheRetryWaitingForTheLiveFeed(replayThread);
        }
        replayThread.interrupt();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(replayThread.isAlive()).as("replay thread alive after the retries were given up").isFalse());
        assertThat(catchThrowable(subscription::waitUntilStarted)).as("what the handle threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("interrupted while it waited for liveFeedReady()");
        assertThat(replayThread.isInterrupted()).as("interrupt flag of the replay thread when it gave up").isTrue();
        assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("ready for live delivery after the retries were given up").isFalse();
        assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the retries were given up").isFalse();
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker").isFalse();
        assertThat(handled).as("events the handler received").isEmpty();
    }

    @Test
    void an_interrupt_the_retry_survives_lets_the_catch_up_replay_the_history_once_the_live_feed_is_ready() {
        // Given
        store.write("stream", List.of(event("history")));
        model = new CatchupThenPushSubscriptionModel(store, liveFeed, marker);
        Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        Thread replayThread = awaitReplayThreadWaitingForTheLiveFeed();
        interruptAndAwaitTheRetryWaitingForTheLiveFeed(replayThread);
        assertThat(handled).as("events the handler received before the live feed was ready").isEmpty();

        // When
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("history"));
        assertThat(catchThrowable(subscription::waitUntilStarted)).as("what the handle threw").isNull();
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("ready for live delivery once it has replayed").isTrue());
    }

    private Thread awaitReplayThreadWaitingForTheLiveFeed() {
        // The replay thread is a virtual thread, so the first warning of the wait, which it logs itself, is the earliest
        // call on it that a test can see without overriding anything on the live feed
        await().atMost(LiveFeedFence.WARNING_INTERVAL.plusSeconds(20)).untilAsserted(() -> assertThat(replayThreadRecorder.replayThread.get()).as("the replay thread").isNotNull());
        Thread replayThread = replayThreadRecorder.replayThread.get();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(methodsOf(replayThread)).as("methods the replay thread is in").contains("awaitPass"));
        return replayThread;
    }

    // The wait the interrupt ended consumes the interrupt flag, so a cleared flag and a stack in the wait again is a retry that
    // has begun to wait, which the stack alone cannot tell from the wait the interrupt has not reached yet
    private void interruptAndAwaitTheRetryWaitingForTheLiveFeed(Thread replayThread) {
        replayThread.interrupt();
        await().atMost(10, SECONDS).untilAsserted(() -> {
            assertThat(replayThread.isInterrupted()).as("interrupt flag of the replay thread once the wait took it").isFalse();
            assertThat(methodsOf(replayThread)).as("methods the retried replay thread is in").contains("awaitPass");
        });
    }

    private static List<String> methodsOf(Thread thread) {
        return Arrays.stream(thread.getStackTrace()).map(StackTraceElement::getMethodName).toList();
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    // Appends on the thread that logs, which for the wait's warning is the replay thread. That thread is virtual, so
    // Thread.getAllStackTraces() does not list it.
    private static final class ReplayThreadRecordingAppender extends AppenderBase<ILoggingEvent> {
        final AtomicReference<Thread> replayThread = new AtomicReference<>();

        @Override
        protected void append(ILoggingEvent event) {
            Thread caller = Thread.currentThread();
            if (caller.getName().startsWith(REPLAY_THREAD_PREFIX)) {
                replayThread.compareAndSet(null, caller);
            }
        }
    }
}
