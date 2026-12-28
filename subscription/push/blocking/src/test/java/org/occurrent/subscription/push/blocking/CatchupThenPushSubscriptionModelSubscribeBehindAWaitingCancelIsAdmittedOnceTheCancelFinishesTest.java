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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("CatchupThenPushSubscriptionModelSubscribeBehindAWaitingCancelIsAdmittedOnceTheCancelFinishes")
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelSubscribeBehindAWaitingCancelIsAdmittedOnceTheCancelFinishesTest {

    @Test
    void a_subscribe_for_another_id_made_while_a_cancel_waits_on_a_marker_write_replays_its_history_once_the_write_returns() throws Exception {
        // Given
        MarkerWithHeldSave marker = new MarkerWithHeldSave("cancelled");
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        model.subscribe("cancelled", null, StartAt.subscriptionModelDefault(), ce -> {
        });
        assertThat(marker.saving.await(2, SECONDS)).isTrue();

        Thread cancel = Thread.ofPlatform().start(() -> model.cancelSubscription("cancelled"));
        CountDownLatch otherReplayed = new CountDownLatch(1);
        CompletableFuture<Subscription> otherSubscribed = new CompletableFuture<>();
        Thread other = null;
        try {
            // Parked on the marker lock of the cancelled subscription, which its held marker write owns
            await().atMost(Duration.ofSeconds(2)).until(() -> cancel.getState() == Thread.State.WAITING);
            other = Thread.ofPlatform().start(() -> {
                try {
                    otherSubscribed.complete(model.subscribe("other", null, StartAt.subscriptionModelDefault(), ce -> otherReplayed.countDown()));
                } catch (Throwable t) {
                    otherSubscribed.completeExceptionally(t);
                }
            });
            Thread subscribing = other;
            await().atMost(Duration.ofSeconds(2)).until(() -> subscribing.getState() == Thread.State.BLOCKED || otherSubscribed.isDone());

            // When
            marker.releaseSave.countDown();

            // Then
            assertAll(
                    () -> assertThat(otherSubscribed).succeedsWithin(Duration.ofSeconds(2)),
                    () -> assertThat(otherReplayed.await(2, SECONDS)).isTrue()
            );
        } finally {
            marker.releaseSave.countDown();
            cancel.join(Duration.ofSeconds(2));
            if (other != null) {
                other.join(Duration.ofSeconds(2));
            }
        }
    }

    // Holds the first marker write of one subscription until the test releases it
    private static final class MarkerWithHeldSave extends InMemoryCheckpointStorage {
        private final String heldSubscriptionId;
        private final CountDownLatch saving = new CountDownLatch(1);
        private final CountDownLatch releaseSave = new CountDownLatch(1);

        private MarkerWithHeldSave(String heldSubscriptionId) {
            this.heldSubscriptionId = heldSubscriptionId;
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (subscriptionId.equals(heldSubscriptionId) && saving.getCount() > 0) {
                saving.countDown();
                awaitRelease();
            }
            return super.save(subscriptionId, checkpoint, condition);
        }

        // Longer than the test's own 2 second waits, so the write is still held while they run
        private void awaitRelease() {
            try {
                if (!releaseSave.await(5, SECONDS)) {
                    throw new IllegalStateException("the held marker write was not released within 5 seconds");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private static CloudEvent cloudEvent(String id, String type) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType(type)
                .build();
    }
}
