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
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * A recording projection learns of an append the replay applied only from the live copy of its event, which the drain
 * reports to it (ADR 137). An event fed while the subscription is stopped, or buffered while a replay runs, has no
 * other live copy, so when the buffer is given up for a replay from the beginning the drain after that replay still
 * owes the projection the report. Without it {@code waitUntilApplied} times out for the append with no failure.
 */
@Timeout(30)
@DisplayNameGeneration(ReplaceUnderscores.class)
class RecordingProjectionGivenUpHeldEventsTest {

    private static final String SUBSCRIPTION_ID = "recording-projection";

    @Test
    void appends_of_events_held_while_stopped_that_overflowed_the_buffer_are_recorded_once_the_subscription_runs_again() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        subscribeRecording(model, appliedAppends, ignored -> {});
        write(store, "L1");
        model.stop();
        // S3 finds the buffer of two full and gives up S1 and S2, which were held for the stopped subscription
        write(store, "S1", "S2", "S3");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                for (String id : List.of("S1", "S2")) {
                    softly.assertThat(appliedAppends.waitUntilApplied(SUBSCRIPTION_ID, appendIdOf(store, id), Duration.ofSeconds(2)))
                            .as("the append of %s, held while stopped and given up by the overflow, recorded with no later traffic", id).isTrue();
                }
            });
        } finally {
            model.shutdown();
        }
    }

    @Test
    void appends_buffered_before_a_given_up_event_are_recorded_once_the_replacement_replay_goes_live() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        CountDownLatch inFirstGivenUp = new CountDownLatch(1);
        CountDownLatch releaseFirstGivenUp = new CountDownLatch(1);
        CountDownLatch inReplacementReplay = new CountDownLatch(1);
        CountDownLatch releaseReplacementReplay = new CountDownLatch(1);
        subscribeRecording(model, appliedAppends, id -> {
            if (id.equals("S1") && inFirstGivenUp.getCount() > 0) {
                inFirstGivenUp.countDown();
                await(releaseFirstGivenUp);
            } else if (id.equals("eX") && inReplacementReplay.getCount() > 0) {
                inReplacementReplay.countDown();
                await(releaseReplacementReplay);
            }
        });
        write(store, "L1", "L2");
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            model.start(true);
            assertThat(inFirstGivenUp.await(5, TimeUnit.SECONDS)).as("the overflow replay start(true) launched is delivering S1").isTrue();
            model.stop();
            write(store, "eX");
            model.start(true);
            // Buffered while the first replay runs, filling the buffer of two, and given up when the replacement replay starts
            write(store, "eY", "eZ");
            releaseFirstGivenUp.countDown();
            assertThat(inReplacementReplay.await(5, TimeUnit.SECONDS)).as("the replay that replaced the first one is delivering eX").isTrue();

            // When
            releaseReplacementReplay.countDown();
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replacement replay").isTrue();
                for (String id : List.of("eY", "eZ")) {
                    softly.assertThat(appliedAppends.waitUntilApplied(SUBSCRIPTION_ID, appendIdOf(store, id), Duration.ofSeconds(2)))
                            .as("the append of %s, buffered before the replacement replay, recorded with no later traffic", id).isTrue();
                }
            });
        } finally {
            releaseFirstGivenUp.countDown();
            releaseReplacementReplay.countDown();
            model.shutdown();
        }
    }

    // Records the append of every event the subscription delivers, after the given hook has seen its id
    private static void subscribeRecording(CatchupThenPushSubscriptionModel model, AppliedAppendStore appliedAppends, Consumer<String> beforeUpdate) {
        MaterializedView<String> view = new MaterializedView<>() {
            @Override
            public void update(String event) {
                beforeUpdate.accept(event);
            }
        };
        RecordingMaterializedView<String> recording = Projections.recordingAppliedAppends(view, SUBSCRIPTION_ID, appliedAppends);
        model.listenForCatchup(SUBSCRIPTION_ID, recording);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> recording.update(EventMetadata.from(event), event.getId())).waitUntilStarted();
    }

    private static AppendId appendIdOf(InMemoryEventStore store, String id) {
        CloudEvent stored = store.read("stream").events().filter(event -> event.getId().equals(id)).findFirst().orElseThrow();
        return AppendId.from(EventMetadata.from(stored)).orElseThrow();
    }

    // Returns at the deadline either way, so the assertions that follow report what was recorded
    private static void waitUntilLive(CatchupThenPushSubscriptionModel model) {
        waitUntil(() -> model.isReadyForLiveDelivery(SUBSCRIPTION_ID));
    }

    private static void waitUntil(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void write(InMemoryEventStore store, String... ids) {
        for (String id : ids) {
            store.write("stream", List.of(event(id)));
        }
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
