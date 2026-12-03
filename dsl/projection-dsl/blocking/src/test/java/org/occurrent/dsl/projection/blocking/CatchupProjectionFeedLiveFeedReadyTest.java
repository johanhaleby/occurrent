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

package org.occurrent.dsl.projection.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.internal.HandoverMessages;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * What the wait of {@link CatchupProjectionFeed#catchUp()} for {@link CatchupProjectionFeed#liveFeedReady()} does when
 * the feed fails meanwhile, and what it logs while it goes on (ADR 189).
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedLiveFeedReadyTest {

    record Counted(String eventId) {
    }

    private static final String FEED_ID = "counter";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final List<Thread> threads = new ArrayList<>();

    @AfterEach
    void endTheThreads() throws InterruptedException {
        for (Thread thread : threads) {
            thread.interrupt();
            thread.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_go_live_whose_drain_fails_while_catch_up_waits_for_the_live_feed_ends_the_wait_and_catch_up_throws_that_failure() {
        // Given
        IllegalStateException foldFailure = new IllegalStateException("fold failed");
        MaterializedView<Counted> failingView = event -> {
            throw foldFailure;
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, failingView, Filter.all(), store, converter, Counted::eventId, null);
        Called buffering = callOnAnotherThread("buffering-accept", () -> feed.acceptAndWait(new Counted("buffered")));
        awaitIn(buffering, "acceptAndWait");
        Called catchUp = callOnAnotherThread("waiting-catch-up", feed::catchUp);
        awaitIn(catchUp, "awaitOpen");

        // When
        Throwable goLiveFailure = catchThrowable(feed::goLive);

        // Then
        assertThat(goLiveFailure).as("what goLive() threw").isSameAs(foldFailure);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting for liveFeedReady()").isFalse());
        assertThat(catchUp.failure()).as("what catchUp() threw").isInstanceOf(IllegalStateException.class).hasMessage(HandoverMessages.catchUpFailed("projection feed")).hasCauseReference(foldFailure);
        assertThat(feed.isLiveFeedReady()).as("live feed ready").isFalse();
        assertThat(feed.refusesPermanently()).as("feed refuses for good").isTrue();
    }

    @Test
    void a_catch_up_that_waits_for_the_live_feed_logs_a_warning_that_names_the_feed_and_live_feed_ready_after_the_warning_interval() {
        // Given
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger feedLog = (Logger) LoggerFactory.getLogger(CatchupProjectionFeed.class);
        feedLog.addAppender(appender);
        try {
            MaterializedView<Counted> ignoringView = event -> {
            };
            CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, ignoringView, Filter.all(), store, converter, Counted::eventId, null);

            // When
            callOnAnotherThread("waiting-catch-up", feed::catchUp);

            // Then
            await().atMost(LiveFeedFence.WARNING_INTERVAL.plusSeconds(20)).untilAsserted(() -> assertThat(warnings(appender)).as("warnings logged while the catch-up waits").isNotEmpty());
            assertThat(warnings(appender)).first().asString().contains("projection feed " + FEED_ID, "liveFeedReady()");
        } finally {
            feedLog.detachAppender(appender);
            appender.stop();
        }
    }

    // The appender appends while holding its own monitor, so the copy is taken under it
    private static List<String> warnings(ListAppender<ILoggingEvent> appender) {
        synchronized (appender) {
            return appender.list.stream()
                    .filter(event -> event.getLevel() == Level.WARN)
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
        }
    }

    // The stack, because the thread is parked in the method that waits and nothing it can be asked for says so
    private static void awaitIn(Called called, String method) {
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(Arrays.stream(called.thread().getStackTrace()).map(StackTraceElement::getMethodName))
                .as("methods the " + called.thread().getName() + " thread is in").contains(method));
    }

    private Called callOnAnotherThread(String name, Runnable call) {
        Called called = new Called(name, call);
        threads.add(called.thread());
        called.thread().start();
        return called;
    }

    private static final class Called {
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;

        Called(String name, Runnable call) {
            this.thread = new Thread(() -> {
                try {
                    call.run();
                } catch (Throwable t) {
                    failure.set(t);
                }
            }, name);
        }

        Thread thread() {
            return thread;
        }

        Throwable failure() {
            return failure.get();
        }
    }
}
