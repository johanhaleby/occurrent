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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.internal.HandoverMessages;

import java.net.URI;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A fold of one feed that feeds an event to a domain event feed that is catching up on another thread, without having
 * asked for that feed's catch-up.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedAcceptedFromAnotherFeedsFoldTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();

    @Test
    void an_event_accepted_and_waited_for_from_another_feeds_fold_by_a_domain_event_feed_that_is_not_live_throws_the_another_handover_refusal() throws Exception {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CountDownLatch bFolding = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        ConcurrentHashMap<String, Integer> repoB = new ConcurrentHashMap<>();
        Projection<Integer, Counted, String> holding = Projection.<Integer, Counted, String>builder(0)
                .id(event -> "k")
                .on(Counted.class, (state, event) -> {
                    foldedByB.add(event.eventId());
                    bFolding.countDown();
                    awaitUnchecked(releaseB);
                    return state + 1;
                })
                .build();
        DomainEventFeed<Counted> b = new DomainEventFeed<>(store, converter, Counted::eventId);
        b.register("counter-b", holding, ViewStateRepository.create(repoB::get, repoB::put));
        b.liveFeedReady();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        CatchupProjectionFeed<Counted> a = CatchupProjectionFeed.create("A", event -> {
            if (event.eventId().equals("1")) {
                thrown.set(catchThrowable(() -> b.acceptAndWaitCloudEvent(converter.toCloudEvent(new Counted("live")))));
            }
        }, Filter.all(), store, converter, Counted::eventId, null);
        a.liveFeedReady();
        FutureTask<Void> catchingUpB = new FutureTask<>(() -> b.catchUp("counter-b"), null);
        Thread bThread = new Thread(catchingUpB, "feed-b-catch-up");
        bThread.setDaemon(true);
        try {
            bThread.start();
            assertThat(bFolding.await(10, SECONDS)).as("B folding its first event").isTrue();

            // When
            a.catchUp();

            // Then
            assertThat(thrown.get()).as("what B threw to the fold of A")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
            releaseB.countDown();
            catchingUpB.get(10, SECONDS);
            assertAll(
                    () -> assertThat(b.isReadyForLiveDelivery()).as("B ready for live delivery").isTrue(),
                    () -> assertThat(foldedByB).as("events B folded").containsExactly("1"),
                    () -> assertThat(repoB.get("k")).as("B's view").isEqualTo(1));
        } finally {
            releaseB.countDown();
            bThread.interrupt();
            bThread.join(10_000);
        }
    }

    private static void awaitUnchecked(CountDownLatch latch) {
        try {
            if (!latch.await(30, SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
