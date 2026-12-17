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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.PreDispatchRefusalException;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.HandoverMessages;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * A write to the in-memory event store reaches a handover that a catch-up stopped before it went live. The event is
 * stored, and a recording projection learns of its append only from the live copy (ADR 137). Dropping that copy while
 * the write returned normally left the append unrecorded, and {@code waitUntilApplied} for it timed out without anyone
 * being told why. Either the write throws, so the caller knows the projection did not see the event live, or it
 * returns and its append is recorded.
 */
@Timeout(30)
@DisplayNameGeneration(ReplaceUnderscores.class)
class RecordingProjectionStoppedHandoverTest {

    private static final String SUBSCRIPTION_ID = "recording-projection";

    @Test
    void a_write_after_a_catch_up_was_given_up_after_failing_on_an_interrupt_throws_instead_of_leaving_its_append_unrecorded() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingOnAnInterruptedThread(store), feed, new InMemoryCheckpointStorage());
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        List<String> applied = new CopyOnWriteArrayList<>();
        RecordingMaterializedView<String> recording = Projections.recordingAppliedAppends(appliedTo(applied), SUBSCRIPTION_ID, appliedAppends);
        model.listenForCatchup(SUBSCRIPTION_ID, recording);
        Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> recording.update(EventMetadata.from(event), event.getId()));
        try {
            // Every read fails on an interrupted thread, so the model retries after 100, 200 and 400 ms and then gives up
            // with the handover stopped, which is the state it is in during each of those waits too
            assertThat(catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)))).as("the catch-up that was given up").hasMessage("read on an interrupted thread");

            // When
            Throwable write = catchThrowable(() -> store.write("stream", List.of(event("written"))));

            // Then
            assertThatTheWriteDidNotDropItsLiveCopy(write, store, appliedAppends);
        } finally {
            model.shutdown();
        }
    }

    /**
     * A replay that a stop interrupted while it waited for {@code liveFeedReady()} never started a catch-up, so its
     * handover is not stopped and buffers the write for the catch-up that the resume launches. This guards against
     * refusing a write that has somewhere to wait.
     */
    @Test
    void a_write_while_a_resumed_catch_up_waits_for_the_live_feed_is_buffered_and_its_append_recorded_once_the_catch_up_goes_live() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerOf(store), feed, new InMemoryCheckpointStorage());
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        List<String> applied = new CopyOnWriteArrayList<>();
        RecordingMaterializedView<String> recording = Projections.recordingAppliedAppends(appliedTo(applied), SUBSCRIPTION_ID, appliedAppends);
        model.listenForCatchup(SUBSCRIPTION_ID, recording);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> recording.update(EventMetadata.from(event), event.getId()));
        try {
            model.stop();
            model.start(false);
            Subscription resumed = model.resumeSubscription(SUBSCRIPTION_ID);

            // When
            Throwable write = catchThrowable(() -> store.write("stream", List.of(event("written"))));
            feed.liveFeedReady();

            // Then
            assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("the resumed catch-up went live").isTrue();
            assertThat(write).as("the write that had a buffer to wait in").isNull();
            assertThatTheWriteDidNotDropItsLiveCopy(write, store, appliedAppends);
            assertThat(applied).as("the catch-up applied the stored event once").containsExactly("written");
        } finally {
            model.shutdown();
        }
    }

    private static void assertThatTheWriteDidNotDropItsLiveCopy(Throwable write, InMemoryEventStore store, AppliedAppendStore appliedAppends) {
        CloudEvent stored = store.read("stream").events().findFirst().orElseThrow();
        AppendId append = AppendId.from(EventMetadata.from(stored)).orElseThrow();
        assertSoftly(softly -> {
            softly.assertThat(stored.getId()).as("the store committed the event before it fed the subscription").isEqualTo("written");
            if (write == null) {
                softly.assertThat(appliedAppends.waitUntilApplied(SUBSCRIPTION_ID, append, Duration.ofMillis(500)))
                        .as("the write returned normally, so the append of its event must be recorded").isTrue();
            } else {
                softly.assertThat(write).as("the write that reached the stopped handover").isInstanceOf(PreDispatchRefusalException.class)
                        .hasMessage(HandoverMessages.stoppedBeforeBuffered("subscription"));
            }
        });
    }

    private static MaterializedView<String> appliedTo(List<String> applied) {
        return new MaterializedView<>() {
            @Override
            public void update(String event) {
                applied.add(event);
            }
        };
    }

    // Interrupts the thread and throws on every read, as the MongoDB driver does when its connection pool lock is interrupted
    private static PositionOrderedReader failingOnAnInterruptedThread(InMemoryEventStore store) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("read on an interrupted thread");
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
    }

    // A reader that is not the store keeps the model fed by the push feed
    private static PositionOrderedReader readerOf(InMemoryEventStore store) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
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
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
