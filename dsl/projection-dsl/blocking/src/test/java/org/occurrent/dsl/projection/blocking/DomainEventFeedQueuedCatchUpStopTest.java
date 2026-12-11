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
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.net.URI;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A catch-up a caller accepts with {@link CatchUpWanted#countingStopsNow(Object, Runnable)} and runs later, the way the
 * Spring Boot starter queues one for each {@code @Projection} its scan registers, when the feed is stopped in between.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedQueuedCatchUpStopTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final AtomicInteger historyReads = new AtomicInteger();
    private final AtomicInteger markerExistsCalls = new AtomicInteger();

    @Test
    void a_queued_catch_up_stopped_before_it_runs_never_reads_the_catch_up_marker() {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("history"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        DomainEventFeed<Counted> feed = new DomainEventFeed<>(countingReads(store), converter, Counted::eventId, markerStorageThatFailsEveryCall());
        feed.liveFeedReady();
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", event -> folded.add(event.eventId()), Filter.all()));
        Runnable queuedCatchUp = CatchUpWanted.countingStopsNow(key, feed::catchUpAll);

        // When
        feed.stopCatchUp();
        Throwable thrown = catchThrowable(queuedCatchUp::run);

        // Then
        assertThat(markerExistsCalls).as("calls asking whether the catch-up marker exists").hasValue(0);
        assertThat(thrown).as("what the stopped catch-up threw").isNull();
        assertThat(historyReads).as("reads of the history").hasValue(0);
        assertThat(folded).as("events the projection folded").isEmpty();
        assertThat(feed.isReadyForLiveDelivery()).as("the stopped feed takes live events").isFalse();
    }

    private PositionOrderedReader countingReads(PositionOrderedReader reader) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                historyReads.incrementAndGet();
                return reader.readInPositionOrder(filter, range);
            }

            @Override
            public long currentPosition() {
                return reader.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return reader.writesPosition();
            }
        };
    }

    // Fails like an unreachable store, so a catch-up that touches it shows up as a throw as well as a count
    private CheckpointStorage markerStorageThatFailsEveryCall() {
        return new CheckpointStorage() {
            @Override
            public boolean exists(String subscriptionId) {
                markerExistsCalls.incrementAndGet();
                throw new IllegalStateException("marker storage unreachable");
            }

            @Override
            public Checkpoint read(String subscriptionId) {
                throw new IllegalStateException("marker storage unreachable");
            }

            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                throw new IllegalStateException("marker storage unreachable");
            }

            @Override
            public OptionalLong writeVersion(String subscriptionId) {
                throw new IllegalStateException("marker storage unreachable");
            }

            @Override
            public void delete(String subscriptionId) {
                throw new IllegalStateException("marker storage unreachable");
            }
        };
    }
}
