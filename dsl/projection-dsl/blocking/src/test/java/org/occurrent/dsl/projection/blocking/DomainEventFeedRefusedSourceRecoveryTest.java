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
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.jspecify.annotations.Nullable;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a user has after a source's {@code liveFeedReady()} was refused on a {@link DomainEventFeed}: source A was ready
 * and the catch-up read the store, then B was built and refused. The event stored after the read and routed only to B's
 * queue never reaches the feed, so it is the interval the recovery has to get back.
 * <p>
 * A feed takes one registration for its life, so there is no cancel and subscribe again here, the recovery is a new feed
 * or a later {@code catchUpAll()} on the old one.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedRefusedSourceRecoveryTest {

    record Counted(String eventId) {
    }

    private static final String PROJECTION_ID = "counter";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final List<DomainEventFeed<Counted>> feeds = new ArrayList<>();

    @AfterEach
    void shutDown() {
        feeds.forEach(DomainEventFeed::stopCatchUp);
    }

    @Test
    void a_fresh_feed_with_both_sources_built_first_and_the_old_id_with_its_marker_stored_folds_none_of_the_interval() {
        // Given
        refusedFeedWhoseCatchUpFolded(marker, new CopyOnWriteArrayList<>());
        List<String> folded = new CopyOnWriteArrayList<>();
        DomainEventFeed<Counted> fresh = feed(marker);
        fresh.liveFeedReady();
        fresh.liveFeedReady();
        fresh.register(PROJECTION_ID, view(folded), Filter.all());

        // When
        fresh.catchUpAll();
        fresh.acceptAndWait(new Counted("live"));

        // Then
        assertThat(folded).as("events the fresh feed folded").containsExactly("live");
    }

    @Test
    void a_fresh_feed_built_without_marker_storage_replays_the_history_and_the_interval_under_the_old_id() {
        // Given
        refusedFeedWhoseCatchUpFolded(marker, new CopyOnWriteArrayList<>());
        List<String> folded = new CopyOnWriteArrayList<>();
        DomainEventFeed<Counted> fresh = feed(null);
        fresh.liveFeedReady();
        fresh.liveFeedReady();
        fresh.register(PROJECTION_ID, view(folded), Filter.all());

        // When
        fresh.catchUpAll();

        // Then
        assertThat(folded).as("events the fresh feed folded").containsExactly("history", "interval");
    }

    @Test
    void a_fresh_feed_replays_the_history_and_the_interval_under_the_old_id_once_the_marker_was_removed() {
        // Given
        refusedFeedWhoseCatchUpFolded(marker, new CopyOnWriteArrayList<>());
        marker.delete(PROJECTION_ID);
        List<String> folded = new CopyOnWriteArrayList<>();
        DomainEventFeed<Counted> fresh = feed(marker);
        fresh.liveFeedReady();
        fresh.liveFeedReady();
        fresh.register(PROJECTION_ID, view(folded), Filter.all());

        // When
        fresh.catchUpAll();

        // Then
        assertThat(folded).as("events the fresh feed folded").containsExactly("history", "interval");
    }

    @Test
    void a_later_catch_up_on_the_old_feed_with_marker_storage_reads_nothing_and_the_second_source_stays_refused() {
        // Given
        List<String> folded = new CopyOnWriteArrayList<>();
        DomainEventFeed<Counted> old = refusedFeedWhoseCatchUpFolded(marker, folded);

        // When
        old.catchUpAll();

        // Then
        assertThat(folded).as("events the old feed folded").containsExactly("history");
        assertThatThrownBy(old::liveFeedReady).as("liveFeedReady() of B on the old feed").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_later_catch_up_on_the_old_feed_built_without_marker_storage_replays_and_folds_the_interval_while_the_second_source_stays_refused() {
        // Given
        List<String> folded = new CopyOnWriteArrayList<>();
        DomainEventFeed<Counted> old = refusedFeedWhoseCatchUpFolded(null, folded);

        // When
        old.catchUpAll();

        // Then
        assertThat(folded).as("events the old feed folded").containsExactly("history", "history", "interval");
        assertThatThrownBy(old::liveFeedReady).as("liveFeedReady() of B on the old feed").isExactlyInstanceOf(IllegalStateException.class);
    }

    // Source A is ready and the catch-up folded the history. The interval's event is then stored, and B's ready is refused
    private DomainEventFeed<Counted> refusedFeedWhoseCatchUpFolded(@Nullable CheckpointStorage catchupMarker, List<String> folded) {
        DomainEventFeed<Counted> old = feed(catchupMarker);
        store.write("history", converter.toCloudEvents(List.of(new Counted("history"))));
        old.liveFeedReady();
        old.register(PROJECTION_ID, view(folded), Filter.all());
        old.catchUpAll();
        assertThat(folded).as("premise: events the old feed's catch-up folded").containsExactly("history");
        store.write("interval", converter.toCloudEvents(List.of(new Counted("interval"))));
        assertThatThrownBy(old::liveFeedReady).as("premise: liveFeedReady() of B").isExactlyInstanceOf(IllegalStateException.class);
        return old;
    }

    private DomainEventFeed<Counted> feed(@Nullable CheckpointStorage catchupMarker) {
        DomainEventFeed<Counted> feed = new DomainEventFeed<>(store, converter, Counted::eventId, catchupMarker);
        feeds.add(feed);
        return feed;
    }

    private static MaterializedView<Counted> view(List<String> folded) {
        return event -> folded.add(event.eventId());
    }
}
