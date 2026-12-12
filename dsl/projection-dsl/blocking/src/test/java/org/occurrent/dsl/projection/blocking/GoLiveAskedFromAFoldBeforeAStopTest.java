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
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A fold of one feed that asks another feed, not live, to go live, with a stop of that feed counted after it asked.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class GoLiveAskedFromAFoldBeforeAStopTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();

    // Red on 7080be4563: the go-live B's goLive(..) asks for checks no stop of B, so it applies the held event and takes
    // B live. The stop is counted on B's counter alone, the state a stopCatchUp() reaches when it is made after the
    // check in goLive(..) and before the go-live is asked for.
    @Test
    void a_go_live_asked_from_a_fold_does_not_take_the_feed_live_when_a_stop_is_counted_after_it_asked() throws Exception {
        // Given
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> b = CatchupProjectionFeed.create("B", event -> foldedByB.add(event.eventId()),
                Filter.all(), store, converter, Counted::eventId, null);
        b.liveFeedReady();
        AtomicLong stopsOfB = stopsOf(b);
        AtomicReference<Boolean> asked = new AtomicReference<>();
        CatchupProjectionFeed<Counted> a = CatchupProjectionFeed.create("A", event -> {
            if (event.eventId().equals("trigger")) {
                asked.set(b.goLive(() -> true, null));
                stopsOfB.incrementAndGet();
            }
        }, Filter.all(), store, converter, Counted::eventId, null);
        a.liveFeedReady();
        a.goLive();
        FutureTask<String> held = new FutureTask<>(() -> {
            try {
                b.acceptAndWait(new Counted("held"));
                return "applied";
            } catch (RuntimeException e) {
                return "refused";
            }
        });
        Thread holding = new Thread(held, "held-event");
        holding.setDaemon(true);
        holding.start();
        await("the event to be held by B").atMost(10, SECONDS).until(() -> holding.getState() == Thread.State.WAITING);

        // When
        a.acceptAndWait(new Counted("trigger"));

        // Then
        assertThat(held).as("the event held by B, answered once the asked go-live ended").succeedsWithin(Duration.ofSeconds(5));
        assertAll(
                () -> assertThat(asked.get()).as("what B's goLive(..) returned to the fold").isFalse(),
                () -> assertThat(held.resultNow()).as("what feeding the held event to B did").isEqualTo("refused"),
                () -> assertThat(b.isReadyForLiveDelivery()).as("B ready for live delivery").isFalse(),
                () -> assertThat(foldedByB).as("events B's view folded").isEmpty());
    }

    private static AtomicLong stopsOf(CatchupProjectionFeed<?> feed) throws ReflectiveOperationException {
        Field stops = CatchupProjectionFeed.class.getDeclaredField("stops");
        stops.setAccessible(true);
        return (AtomicLong) stops.get(feed);
    }
}
