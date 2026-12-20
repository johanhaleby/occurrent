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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.blocking.internal.CompleteHistoryReads;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelHistoryReadsTest {

    private static final Duration DELIVERY = Duration.ofSeconds(5);
    private static final URI SOURCE = URI.create("urn:occurrent:test");

    private final List<CatchupThenPushSubscriptionModel> models = new ArrayList<>();

    @AfterEach
    void shutdownModels() {
        models.forEach(CatchupThenPushSubscriptionModel::shutdown);
    }

    @Test
    void the_replay_of_a_paired_reader_that_offers_complete_history_reads_is_read_through_them() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        CompleteReadingStore store = new CompleteReadingStore(feed::accept);
        store.write("s1", List.of(cloudEvent("A", "Created"), cloudEvent("B", "Updated")));
        CatchupThenPushSubscriptionModel model = paired(store, feed);
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("A", "B"));
        assertThat(store.completeReads).as("reads through the complete read method").isNotEmpty();
        assertThat(store.plainReads).as("reads through the plain read method").isEmpty();
    }

    @Test
    void the_scan_of_a_paired_reader_that_offers_complete_history_reads_is_read_through_them() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        CompleteReadingStore store = new CompleteReadingStore(feed::accept);
        store.write("s1", List.of(cloudEvent("A", "Created")));
        CatchupThenPushSubscriptionModel model = paired(store, feed);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("A"));
        int readsBeforeTheCommit = store.completeReads.size();

        // When
        store.write("s1", List.of(cloudEvent("B", "Updated")));

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("A", "B"));
        assertThat(store.completeReads.size()).as("complete reads after the commit that only the scan reads").isGreaterThan(readsBeforeTheCommit);
        assertThat(store.plainReads).as("reads through the plain read method").isEmpty();
    }

    @Test
    void the_replay_of_an_unpaired_reader_that_offers_complete_history_reads_is_read_through_them() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore delegate = new InMemoryEventStore(feed::accept);
        delegate.write("s1", List.of(cloudEvent("A", "Created"), cloudEvent("B", "Updated")));
        CompleteReadingReader reader = new CompleteReadingReader(delegate);
        CatchupThenPushSubscriptionModel model = track(new CatchupThenPushSubscriptionModel(reader, feed, null));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("A", "B"));
        assertThat(reader.completeReads).as("reads through the complete read method").isNotEmpty();
        assertThat(reader.plainReads).as("reads through the plain read method").isEmpty();
    }

    @Test
    void the_replay_of_a_reader_without_complete_history_reads_is_read_through_the_plain_read_method() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore delegate = new InMemoryEventStore(feed::accept);
        delegate.write("s1", List.of(cloudEvent("A", "Created"), cloudEvent("B", "Updated")));
        PlainReader reader = new PlainReader(delegate);
        CatchupThenPushSubscriptionModel model = track(new CatchupThenPushSubscriptionModel(reader, feed, null));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("A", "B"));
        assertThat(reader.plainReads).as("reads through the plain read method").isNotEmpty();
    }

    private CatchupThenPushSubscriptionModel paired(InMemoryEventStore store, PushSubscriptionModel feed) {
        CatchupThenPushSubscriptionModel model = track(new CatchupThenPushSubscriptionModel(store, feed, null));
        assertThat(feed.isPairedWith(store)).as("the feed is paired with the store").isTrue();
        return model;
    }

    private CatchupThenPushSubscriptionModel track(CatchupThenPushSubscriptionModel model) {
        models.add(model);
        return model;
    }

    private static PushSubscriptionModel readyFeed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        return feed;
    }

    private static CloudEvent cloudEvent(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(SOURCE).withType(type).build();
    }

    private static class PlainReadingStore extends InMemoryEventStore {
        final List<PositionRange> plainReads = new CopyOnWriteArrayList<>();

        PlainReadingStore(Consumer<List<CloudEvent>> listener) {
            super(listener);
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            plainReads.add(range);
            return super.readInPositionOrder(filter, range);
        }

        Stream<CloudEvent> readWithoutRecording(Filter filter, PositionRange range) {
            return super.readInPositionOrder(filter, range);
        }
    }

    private static final class CompleteReadingStore extends PlainReadingStore implements CompleteHistoryReads {
        final List<PositionRange> completeReads = new CopyOnWriteArrayList<>();

        CompleteReadingStore(Consumer<List<CloudEvent>> listener) {
            super(listener);
        }

        @Override
        public Stream<CloudEvent> readCompleteInPositionOrder(Filter filter, PositionRange range) {
            completeReads.add(range);
            return readWithoutRecording(filter, range);
        }
    }

    private static class PlainReader implements PositionOrderedReader {
        final List<PositionRange> plainReads = new CopyOnWriteArrayList<>();
        final InMemoryEventStore delegate;

        PlainReader(InMemoryEventStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            plainReads.add(range);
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

    private static final class CompleteReadingReader extends PlainReader implements CompleteHistoryReads {
        final List<PositionRange> completeReads = new CopyOnWriteArrayList<>();

        CompleteReadingReader(InMemoryEventStore delegate) {
            super(delegate);
        }

        @Override
        public Stream<CloudEvent> readCompleteInPositionOrder(Filter filter, PositionRange range) {
            completeReads.add(range);
            return delegate.readInPositionOrder(filter, range);
        }
    }
}
