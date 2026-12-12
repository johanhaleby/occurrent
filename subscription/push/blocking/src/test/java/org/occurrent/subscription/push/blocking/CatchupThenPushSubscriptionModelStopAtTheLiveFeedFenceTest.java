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
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@link CatchupThenPushSubscriptionModel#stop()} that ends a catch-up waiting for {@code liveFeedReady()} leaves its
 * handover taking live events, for the catch-up {@code start(true)} launches again.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelStopAtTheLiveFeedFenceTest {

    private static final String SUBSCRIPTION_ID = "projection";

    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
    private final InMemoryEventStore store = new InMemoryEventStore(liveFeed::accept);
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, liveFeed, marker);
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @AfterEach
    void shutDown() {
        model.shutdown();
    }

    @Test
    void an_event_written_after_a_stop_at_the_live_feed_fence_reaches_a_subscription_already_caught_up_once_it_is_started_again() {
        // Given
        marker.save(SUBSCRIPTION_ID, GlobalCheckpoint.of(0));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up while the live feed is not ready").isTrue();
        model.stop();
        await("the catch-up to leave the fence").atMost(10, SECONDS).until(() -> !model.isCatchingUp(SUBSCRIPTION_ID));
        model.start(true);
        assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up again after the start").isTrue();

        // When
        store.write("stream", List.of(event("E")));
        liveFeed.liveFeedReady();

        // Then
        await("the subscription to go live").atMost(10, SECONDS).until(() -> model.isReadyForLiveDelivery(SUBSCRIPTION_ID));
        assertThat(handled).as("events the handler received").containsExactly("E");
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
