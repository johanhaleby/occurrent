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

package org.occurrent.subscription.blocking.durable.catchup;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A time replay hands over to live delivery while a writer is still appending matching events, without waiting for the
 * writer to stop.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamTimeCatchupDoesNotChaseASustainedWriterTest {

    // Caps a writer that would otherwise never stop, so a replay that chases it still ends
    private static final int WRITER_CAP = 50;

    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private LocalDateTime time;

    @BeforeEach
    void create_instances() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        time = LocalDateTime.now();
    }

    @AfterEach
    void shutdown() {
        inMemorySubscriptionModel.shutdown();
    }

    @Test
    @Timeout(30)
    void a_time_replay_hands_over_while_a_writer_keeps_appending_a_matching_event_for_every_event_it_delivers() throws InterruptedException {
        // Given
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemorySubscriptionModel).withoutStreamPosition();
        write(eventStore, nameDefined("history"));
        AtomicInteger appended = new AtomicInteger();
        AtomicInteger appendedAtHandover = new AtomicInteger(-1);
        CountDownLatch handedOver = new CountDownLatch(1);
        LiveStartLosingSubscriptionModel liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, false, false, () -> {
        }).neverLosingAnOpen().beforeTheFirstOpen(() -> {
            appendedAtHandover.set(appended.get());
            handedOver.countDown();
        });
        StreamCatchupSubscriptionModel catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, new CatchupSubscriptionModelConfig(1000));

        try {
            // When every event the replay delivers makes the writer append another one until the live open starts
            catchup.subscribe("subscription", StartAtTime.beginningOfTime(), (CloudEvent event) -> {
                if (handedOver.getCount() == 1 && appended.get() < WRITER_CAP) {
                    appended.incrementAndGet();
                    write(eventStore, nameDefined("appended" + appended.get()));
                }
            });

            // Then
            assertThat(handedOver.await(2, TimeUnit.SECONDS)).as("the replay handed over to live delivery").isTrue();
            assertThat(appendedAtHandover.get()).as("events the writer had appended when the replay handed over").isLessThan(WRITER_CAP);
        } finally {
            catchup.shutdown();
        }
    }

    private NameDefined nameDefined(String name) {
        return new NameDefined(UUID.randomUUID().toString(), time, "name", name);
    }

    private void write(InMemoryEventStore eventStore, DomainEvent event) {
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(event));
        eventStore.write(event.eventId(), cloudEvents);
    }
}
