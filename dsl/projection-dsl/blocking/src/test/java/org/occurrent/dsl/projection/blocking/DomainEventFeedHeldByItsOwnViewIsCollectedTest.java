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
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.lang.ref.WeakReference;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A registration's stop counter is kept in a static map keyed weakly on the registration. A counter that reached the
 * projection's view kept a view that holds its own feed, and so the feed and the key, reachable for good.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DomainEventFeedHeldByItsOwnViewIsCollectedTest {

    private static final int GC_ROUNDS = 50;

    record Counted(String eventId) {
    }

    @Test
    void a_feed_whose_view_holds_the_feed_is_collected_once_nothing_else_reaches_it() {
        // Given
        WeakReference<DomainEventFeed<Counted>> feed = aRegisteredFeedThatItsOwnViewHolds();

        // When
        for (int round = 0; round < GC_ROUNDS && !feed.refersTo(null); round++) {
            System.gc();
            allocate();
        }

        // Then
        assertThat(feed.refersTo(null)).as("feed whose view holds it collected once only a weak reference reaches it").isTrue();
    }

    // No local of the caller's frame reaches the feed once this returns
    private static WeakReference<DomainEventFeed<Counted>> aRegisteredFeedThatItsOwnViewHolds() {
        DomainEventFeed<Counted> feed = new DomainEventFeed<>(new InMemoryEventStore(),
                new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test")).idMapper(Counted::eventId).build(),
                Counted::eventId);
        AtomicReference<DomainEventFeed<Counted>> heldByTheView = new AtomicReference<>();
        Map<String, Integer> states = new ConcurrentHashMap<>();
        feed.register("held-by-its-view", Projection.<Integer, Counted, String>builder(0)
                .id(event -> "counter")
                .on(Counted.class, (state, event) -> state + 1)
                .build(), ViewStateRepository.<Integer, String>create(id -> {
            heldByTheView.get();
            return states.get(id);
        }, states::put));
        heldByTheView.set(feed);
        return new WeakReference<>(feed);
    }

    private static void allocate() {
        byte[][] garbage = new byte[64][];
        for (int i = 0; i < garbage.length; i++) {
            garbage[i] = new byte[64 * 1024];
        }
        assertThat(garbage[garbage.length - 1]).hasSize(64 * 1024);
    }
}
