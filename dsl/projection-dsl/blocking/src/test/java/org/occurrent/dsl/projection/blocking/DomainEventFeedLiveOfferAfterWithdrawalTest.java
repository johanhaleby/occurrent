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
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Once the registration of a live projection is withdrawn, the feed admits no fold of a live event, whichever way it
 * is offered.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedLiveOfferAfterWithdrawalTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(new InMemoryEventStore(), converter, Counted::eventId);
    private final List<String> applied = new CopyOnWriteArrayList<>();

    @Test
    void throws_IllegalStateException_and_folds_nothing_for_an_event_accepted_and_waited_on_after_the_withdrawal_of_a_live_registration() {
        // Given
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", event -> applied.add(event.eventId()), Filter.all()));
        feed.liveFeedReady();
        feed.catchUp("counter");
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isTrue();
        CatchUpWanted.withdraw(key);

        // When
        Throwable thrown = catchThrowable(() -> feed.acceptAndWait(new Counted("A")));

        // Then
        assertThat(applied).as("events the view applied").isEmpty();
        assertThat(thrown).as("what acceptAndWait threw for an event offered after the withdrawal").isInstanceOf(IllegalStateException.class);
    }

    @Test
    void defers_and_folds_nothing_for_an_event_accepted_without_waiting_after_the_withdrawal_of_a_live_registration() {
        // Given
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", event -> applied.add(event.eventId()), Filter.all()));
        feed.liveFeedReady();
        feed.catchUp("counter");
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isTrue();
        CatchUpWanted.withdraw(key);

        // When
        RoutingOutcome outcome = feed.acceptOrDefer(new Counted("A"));

        // Then
        assertThat(applied).as("events the view applied").isEmpty();
        assertThat(outcome).as("what acceptOrDefer answered for an event offered after the withdrawal").isEqualTo(RoutingOutcome.DEFERRED);
    }
}
