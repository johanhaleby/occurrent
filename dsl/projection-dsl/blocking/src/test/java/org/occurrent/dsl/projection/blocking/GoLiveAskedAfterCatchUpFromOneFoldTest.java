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
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A fold of one feed that calls {@code catchUp()} and then {@code goLive()} on another feed, issue #1605. The go-live
 * asked after the catch-up does not answer it, so the other feed replays its history before it goes live.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class GoLiveAskedAfterCatchUpFromOneFoldTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();

    @Test
    void a_go_live_asked_after_a_catch_up_from_one_fold_lets_the_catch_up_replay_the_history() {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("h1"))));
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> b = CatchupProjectionFeed.create("B", event -> foldedByB.add(event.eventId()),
                Filter.all(), store, converter, Counted::eventId, marker);
        b.liveFeedReady();
        CatchupProjectionFeed<Counted> a = CatchupProjectionFeed.create("A", event -> {
            if (event.eventId().equals("trigger")) {
                b.catchUp();
                b.goLive();
            }
        }, Filter.all(), store, converter, Counted::eventId, null);
        a.liveFeedReady();
        a.goLive();

        // When
        a.acceptAndWait(new Counted("trigger"));

        // Then
        await("B to go live").atMost(5, SECONDS).until(b::isReadyForLiveDelivery);
        assertThat(foldedByB).as("events B's view folded, the stored one replayed before B went live").containsExactly("h1");
        await("B's marker to be written").atMost(5, SECONDS).until(() -> marker.exists("B"));
    }
}
