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
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ReplayAware;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A view of a replay aware projection can commit the history in {@code replayCompleted()}. A stop that arrives there
 * ends the catch-up before it goes live, and it still writes the catch-up marker, so the next catch-up does not fold
 * that history a second time.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedStopDuringReplayCompletedTest {

    record Counted(String eventId) {
    }

    private static final String FEED_ID = "counter";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final CheckpointStorage marker = new InMemoryCheckpointStorage();
    private final List<String> folded = new CopyOnWriteArrayList<>();
    private final AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
    private final AtomicBoolean stopInReplayCompleted = new AtomicBoolean(true);

    @Test
    void a_stop_during_replay_completed_still_writes_the_catch_up_marker_so_the_next_catch_up_folds_the_history_only_once() {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, stoppingInReplayCompleted(), Filter.all(), store, converter, Counted::eventId, marker);
        feedRef.set(feed);
        feed.liveFeedReady();
        feed.catchUp();
        stopInReplayCompleted.set(false);

        // When
        feed.catchUp();

        // Then
        assertThat(folded).as("events folded by both catch-ups").containsExactly("1", "2");
        assertThat(marker.exists(FEED_ID)).as("the catch-up marker is written").isTrue();
    }

    private MaterializedView<Counted> stoppingInReplayCompleted() {
        class StoppingView implements MaterializedView<Counted>, ReplayAware {
            @Override
            public void update(Counted event) {
                folded.add(event.eventId());
            }

            @Override
            public void replayStarted() {
            }

            @Override
            public void replayAbandoned() {
            }

            @Override
            public void replayCompleted() {
                if (stopInReplayCompleted.get()) {
                    feedRef.get().stopCatchUp();
                }
            }
        }
        return new StoppingView();
    }
}
