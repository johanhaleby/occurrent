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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * What a user has after a source's {@code liveFeedReady()} was refused on a {@link CatchupThenPushSubscriptionModel}:
 * source A was ready and the catch-up read the store, then B was built and refused. The event stored after the read and
 * routed only to B's queue never reaches the model's live feed, so it is the interval the recovery has to get back.
 * <p>
 * The live feed of the owner whose B was refused is never handed the interval's event, which is how an event only B's
 * queue would have delivered looks to it. A recovered owner is handed an event as a live source would.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelRefusedSourceRecoveryTest {

    private static final String SUBSCRIPTION_ID = "projection";

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final List<Owner> owners = new ArrayList<>();

    @AfterEach
    void shutDown() {
        owners.forEach(owner -> owner.model.shutdown());
    }

    @Test
    void a_fresh_owner_with_both_sources_built_first_and_the_old_id_with_its_marker_stored_delivers_none_of_the_interval() {
        // Given
        refusedOwnerWhoseCatchUpFolded();
        Owner fresh = owner(marker);
        fresh.liveFeed.liveFeedReady();
        fresh.liveFeed.liveFeedReady();

        // When
        fresh.model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), fresh::handle).waitUntilStarted();
        fresh.liveFeed.accept(event("live"));

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(fresh.handled).as("events the fresh owner received").containsExactly("live"));
    }

    @Test
    void a_fresh_owner_built_without_marker_storage_replays_the_history_and_the_interval_under_the_old_id() {
        // Given
        refusedOwnerWhoseCatchUpFolded();
        Owner fresh = owner(null);
        fresh.liveFeed.liveFeedReady();
        fresh.liveFeed.liveFeedReady();

        // When
        fresh.model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), fresh::handle).waitUntilStarted();

        // Then
        assertThat(fresh.handled).as("events the fresh owner received").containsExactly("history", "interval");
    }

    @Test
    void a_fresh_owner_replays_the_history_and_the_interval_under_the_old_id_once_the_marker_was_removed() {
        // Given
        refusedOwnerWhoseCatchUpFolded();
        marker.delete(SUBSCRIPTION_ID);
        Owner fresh = owner(marker);
        fresh.liveFeed.liveFeedReady();
        fresh.liveFeed.liveFeedReady();

        // When
        fresh.model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), fresh::handle).waitUntilStarted();

        // Then
        assertThat(fresh.handled).as("events the fresh owner received").containsExactly("history", "interval");
    }

    @Test
    void a_new_id_on_the_fresh_owner_replays_the_history_and_the_interval_while_the_marker_of_the_old_id_stays() {
        // Given
        refusedOwnerWhoseCatchUpFolded();
        Owner fresh = owner(marker);
        fresh.liveFeed.liveFeedReady();
        fresh.liveFeed.liveFeedReady();

        // When
        fresh.model.subscribe("projection-v2", null, StartAt.subscriptionModelDefault(), fresh::handle).waitUntilStarted();

        // Then
        assertThat(fresh.handled).as("events the fresh owner received").containsExactly("history", "interval");
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker of the old id").isTrue();
    }

    @Test
    void cancelling_and_subscribing_again_on_the_old_owner_replays_the_interval_but_not_what_only_the_refused_source_would_deliver_afterwards() {
        // Given
        Owner old = refusedOwnerWhoseCatchUpFolded();

        // When
        old.model.cancelSubscription(SUBSCRIPTION_ID);
        List<String> handledAgain = new CopyOnWriteArrayList<>();
        old.model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> handledAgain.add(event.getId())).waitUntilStarted();
        store.write("later", List.of(event("routed-only-to-b-afterwards")));

        // Then
        assertThat(handledAgain).as("events the second subscription received").containsExactly("history", "interval");
        assertThatThrownBy(old.liveFeed::liveFeedReady).as("liveFeedReady() of B on the old owner").isExactlyInstanceOf(IllegalStateException.class);
    }

    // Source A is ready and the catch-up folded the history. The interval's event is then stored, and B's ready is refused
    private Owner refusedOwnerWhoseCatchUpFolded() {
        Owner old = owner(marker);
        store.write("history", List.of(event("history")));
        old.liveFeed.liveFeedReady();
        old.model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), old::handle).waitUntilStarted();
        assertThat(old.handled).as("premise: events the old owner's catch-up folded").containsExactly("history");
        store.write("interval", List.of(event("interval")));
        assertThatThrownBy(old.liveFeed::liveFeedReady).as("premise: liveFeedReady() of B").isExactlyInstanceOf(IllegalStateException.class);
        return old;
    }

    private Owner owner(@Nullable CheckpointStorage catchupMarker) {
        Owner owner = new Owner(catchupMarker);
        owners.add(owner);
        return owner;
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    private final class Owner {
        final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        final CatchupThenPushSubscriptionModel model;
        final List<String> handled = new CopyOnWriteArrayList<>();

        Owner(@Nullable CheckpointStorage catchupMarker) {
            model = new CatchupThenPushSubscriptionModel(store, liveFeed, catchupMarker);
        }

        void handle(CloudEvent event) {
            handled.add(event.getId());
        }
    }
}
