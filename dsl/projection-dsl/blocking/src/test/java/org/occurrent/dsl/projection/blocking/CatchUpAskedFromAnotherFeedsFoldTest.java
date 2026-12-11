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
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ReplayAware;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A catch-up called on one feed from inside the view of another, issue #1605. It is only asked for, and a
 * {@code stopCatchUp()} on its feed that comes after the call and before the catch-up runs makes it change nothing.
 * The call comes from a view that the feed's own replay delivers to, so the catch-up runs on the thread of that replay
 * before its call returns, and every assertion sees what it did.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchUpAskedFromAnotherFeedsFoldTest {

    record Counted(String eventId) {
    }

    private static final String TARGET_ID = "target";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final CountingReader reader = new CountingReader(store);
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "cross-feed");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        executor.shutdownNow();
    }

    enum Entry {
        CATCHUP_PROJECTION_FEED_CATCH_UP, CATCHUP_PROJECTION_FEED_GO_LIVE,
        DOMAIN_EVENT_FEED_CATCH_UP_ALL, DOMAIN_EVENT_FEED_CATCH_UP, DOMAIN_EVENT_FEED_GO_LIVE
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void a_catch_up_asked_from_another_feed_s_view_and_stopped_before_it_runs_changes_nothing_on_its_feed(Entry entry) {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("h1"), new Counted("h2"))));
        List<String> foldedByTarget = new CopyOnWriteArrayList<>();
        AtomicReference<Target> target = new AtomicReference<>();
        CatchupProjectionFeed<Counted> other = liveOtherFeed(event -> {
            target.get().entry().run();
            target.get().stopCatchUp().run();
        });
        AtomicBoolean deliveredToTheOtherFeed = new AtomicBoolean();
        MaterializedView<Counted> targetView = event -> {
            foldedByTarget.add(event.eventId());
            if (deliveredToTheOtherFeed.compareAndSet(false, true)) {
                other.acceptAndWait(new Counted("trigger"));
            }
        };
        target.set(target(entry, targetView));
        target.get().liveFeedReady().run();

        // When
        Future<?> catchingUp = executor.submit(target.get().catchUp());

        // Then
        assertThat(catchingUp).as("the catch-up whose view fed the other feed").succeedsWithin(Duration.ofSeconds(5));
        assertThat(foldedByTarget).as("events the target's view folded, none of them for the stopped call").containsExactly("h1");
        assertThat(reader.reads).as("store reads, only the one of the catch-up whose view fed the other feed").hasValue(1);
        assertThat(marker.exists(TARGET_ID)).as("marker written").isFalse();
        assertThat(target.get().isReadyForLiveDelivery()).as("target live").isFalse();
        assertThat(target.get().refusesPermanently()).as("target refuses for good").isFalse();
    }

    @Test
    void a_catch_up_asked_from_another_feed_s_view_that_fails_is_recorded_and_logged_and_not_thrown_to_that_view() {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("h1"))));
        CatchupProjectionFeed<Counted> target = CatchupProjectionFeed.create(TARGET_ID, event -> {
            throw new IllegalStateException("target view failed");
        }, Filter.all(), reader, converter, Counted::eventId, marker);
        target.liveFeedReady();
        CatchupProjectionFeed<Counted> other = liveOtherFeed(event -> target.catchUp());
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger handoverLog = (Logger) LoggerFactory.getLogger(BlockingHandover.class);
        handoverLog.addAppender(appender);
        try {
            // When
            Future<?> feeding = executor.submit(() -> other.acceptAndWait(new Counted("trigger")));

            // Then
            assertThat(feeding).as("the event fed to the other feed, applied without the failure").succeedsWithin(Duration.ofSeconds(5));
            await("the target to record the failure").atMost(5, SECONDS).until(target::refusesPermanently);
            await("the failure to be logged").atMost(5, SECONDS).until(() -> appender.list.stream()
                    .anyMatch(logged -> logged.getLevel() == Level.ERROR && logged.getThrowableProxy() != null
                                        && hasCauseMessage(logged, "target view failed")));
            assertThat(other.refusesPermanently()).as("the other feed refuses for good").isFalse();
        } finally {
            handoverLog.detachAppender(appender);
        }
    }

    // A's replay aware view asks B to go live from replayStarted(), and A's history read is held until B is live. B's
    // go-live gets a thread of its own once replayStarted() has returned, before A opens its history, so B goes live
    // while the read is held and A's catch-up then completes.
    @Test
    void a_feed_asked_to_go_live_from_another_feed_s_replay_started_goes_live_while_that_feed_s_history_read_is_held() throws Exception {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("h1"))));
        CountDownLatch probeAppliedByB = new CountDownLatch(1);
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> b = CatchupProjectionFeed.create("B", event -> {
            foldedByB.add(event.eventId());
            probeAppliedByB.countDown();
        }, Filter.all(), store, converter, Counted::eventId, null);
        b.liveFeedReady();
        AtomicBoolean bWentLiveWhileTheReadOfAWasHeld = new AtomicBoolean();
        PositionOrderedReader heldUntilBIsLive = new PositionOrderedReader() {
            // Held until B's go-live delivers the event fed to B before it, which it does on its way live
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                try {
                    bWentLiveWhileTheReadOfAWasHeld.set(probeAppliedByB.await(5, SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return store.readInPositionOrder(filter, range);
            }

            @Override
            public long currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return store.writesPosition();
            }
        };
        List<String> foldedByA = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> a = CatchupProjectionFeed.create("A", new GoesLiveOnReplayStarted(b, foldedByA),
                Filter.all(), heldUntilBIsLive, converter, Counted::eventId, marker);
        a.liveFeedReady();
        // Waits in B until B goes live, which applies it
        Future<?> probe = executor.submit(() -> b.acceptAndWait(new Counted("probe")));

        // When
        Future<?> catchingUp = executor.submit((Runnable) a::catchUp);

        // Then
        assertThat(catchingUp).as("A's catch-up").succeedsWithin(Duration.ofSeconds(10));
        assertThat(bWentLiveWhileTheReadOfAWasHeld).as("B's go-live delivered the event fed to B while A's history read was held").isTrue();
        assertThat(probe).as("the event fed to B").succeedsWithin(Duration.ofSeconds(5));
        assertThat(b.isReadyForLiveDelivery()).as("B live").isTrue();
        assertThat(foldedByB).as("events B's view folded").containsExactly("probe");
        assertThat(foldedByA).as("events A's view folded").containsExactly("h1");
        assertThat(a.isReadyForLiveDelivery()).as("A live").isTrue();
        assertThat(marker.exists("A")).as("A's marker written").isTrue();
    }

    private static final class GoesLiveOnReplayStarted implements MaterializedView<Counted>, ReplayAware {
        private final CatchupProjectionFeed<Counted> other;
        private final List<String> folded;

        private GoesLiveOnReplayStarted(CatchupProjectionFeed<Counted> other, List<String> folded) {
            this.other = other;
            this.folded = folded;
        }

        @Override
        public void update(Counted event) {
            folded.add(event.eventId());
        }

        @Override
        public void replayStarted() {
            other.goLive();
        }

        @Override
        public void replayCompleted() {
        }

        @Override
        public void replayAbandoned() {
        }
    }

    private CatchupProjectionFeed<Counted> liveOtherFeed(Consumer<Counted> onTrigger) {
        CatchupProjectionFeed<Counted> other = CatchupProjectionFeed.create("other", event -> {
            if (event.eventId().equals("trigger")) {
                onTrigger.accept(event);
            }
        }, Filter.all(), store, converter, Counted::eventId, null);
        other.liveFeedReady();
        other.goLive();
        return other;
    }

    private static boolean hasCauseMessage(ILoggingEvent logged, String message) {
        for (var proxy = logged.getThrowableProxy(); proxy != null; proxy = proxy.getCause()) {
            if (message.equals(proxy.getMessage())) {
                return true;
            }
        }
        return false;
    }

    private Target target(Entry entry, MaterializedView<Counted> view) {
        return switch (entry) {
            case CATCHUP_PROJECTION_FEED_CATCH_UP, CATCHUP_PROJECTION_FEED_GO_LIVE -> {
                CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(TARGET_ID, view, Filter.all(), reader, converter, Counted::eventId, marker);
                Runnable call = entry == Entry.CATCHUP_PROJECTION_FEED_CATCH_UP ? feed::catchUp : feed::goLive;
                yield new Target(feed::liveFeedReady, feed::catchUp, call, feed::stopCatchUp, feed::isReadyForLiveDelivery, feed::refusesPermanently);
            }
            case DOMAIN_EVENT_FEED_CATCH_UP_ALL, DOMAIN_EVENT_FEED_CATCH_UP, DOMAIN_EVENT_FEED_GO_LIVE -> {
                DomainEventFeed<Counted> feed = new DomainEventFeed<>(reader, converter, Counted::eventId, marker);
                feed.register(TARGET_ID, view, Filter.all());
                Runnable call = switch (entry) {
                    case DOMAIN_EVENT_FEED_CATCH_UP_ALL -> feed::catchUpAll;
                    case DOMAIN_EVENT_FEED_CATCH_UP -> () -> feed.catchUp(TARGET_ID);
                    default -> () -> feed.goLive(TARGET_ID);
                };
                yield new Target(feed::liveFeedReady, feed::catchUpAll, call, feed::stopCatchUp, feed::isReadyForLiveDelivery, feed::refusesPermanently);
            }
        };
    }

    private record Target(Runnable liveFeedReady, Runnable catchUp, Runnable entry, Runnable stopCatchUp,
                          java.util.function.BooleanSupplier ready, java.util.function.BooleanSupplier refuses) {
        boolean isReadyForLiveDelivery() {
            return ready.getAsBoolean();
        }

        boolean refusesPermanently() {
            return refuses.getAsBoolean();
        }
    }

    private static final class CountingReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        final AtomicInteger reads = new AtomicInteger();

        CountingReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
