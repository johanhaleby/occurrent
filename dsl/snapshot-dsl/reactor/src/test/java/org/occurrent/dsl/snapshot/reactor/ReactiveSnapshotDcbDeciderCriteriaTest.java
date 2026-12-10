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

package org.occurrent.dsl.snapshot.reactor;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.service.reactor.ReactiveTransactionExecutor;
import org.occurrent.application.service.reactor.dcb.GenericDcbApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.dsl.snapshot.DcbSnapshotKeys;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.dsl.snapshot.SnapshotOptions;
import org.occurrent.dsl.snapshot.SnapshotPolicy;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.synchronous.reactor.SynchronousSubscriptionModel;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReactiveSnapshotDcbDeciderCriteriaTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Tag TAG = Tag.of("name", "acct");

    private final LocalDateTime time = LocalDateTime.now();
    private final CloudEventConverter<DomainEvent> converter = new JacksonCloudEventConverter.Builder<DomainEvent>(
            new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
    private final DcbCriteria criteria = DcbCriteria.type(converter.getCloudEventType(NameDefined.class)).tags(TAG);
    private final String key = DcbSnapshotKeys.canonicalKey(criteria);
    private final ReactiveSnapshotStore<String> store = ReactiveSnapshotStore.inMemory();

    @Test
    void a_decision_outside_the_criteria_does_not_change_the_next_decisions_starting_state() {
        List<String> startingStates = new ArrayList<>();
        var decider = recordingDecider(startingStates);
        var service = serviceWithSeededBoundary();
        var withSnapshots = ReactiveSnapshotDcbDecider.from(decider, store, SnapshotOptions.of(1, SnapshotPolicy.always()));

        var log = (Logger) LoggerFactory.getLogger(ReactiveSnapshotDcbDeciderApplicationService.class);
        var logAppender = new ListAppender<ILoggingEvent>();
        logAppender.start();
        log.addAppender(logAppender);
        try {
            service.execute(false, withSnapshots).block(TIMEOUT);
        } finally {
            log.detachAppender(logAppender);
            logAppender.stop();
        }
        Optional<Snapshot<String>> firstSnapshot = store.findLatest(key).blockOptional(TIMEOUT);
        service.execute(true, withSnapshots).block(TIMEOUT);

        var replayService = serviceWithSeededBoundary();
        var withoutSnapshots = ReactiveSnapshotDcbDecider.from(decider, ReactiveSnapshotStore.inMemory(), SnapshotOptions.of(1, SnapshotPolicy.never()));
        replayService.execute(false, withoutSnapshots).block(TIMEOUT);
        replayService.execute(true, withoutSnapshots).block(TIMEOUT);

        assertAll(
                () -> assertThat(startingStates.get(1)).as("second decision's starting state").isEqualTo(startingStates.get(3)),
                () -> assertThat(firstSnapshot).as("snapshot after the first decision").isEmpty(),
                () -> assertThat(logAppender.list).filteredOn(event -> event.getLevel() == Level.WARN)
                        .extracting(ILoggingEvent::getFormattedMessage).singleElement().asString()
                        .contains(key, "the appended events could not be verified to match the read criteria")
        );
    }

    @Test
    void a_decision_inside_the_criteria_saves_a_snapshot() {
        var service = serviceWithSeededBoundary();
        var spec = ReactiveSnapshotDcbDecider.from(recordingDecider(new ArrayList<>()), store, SnapshotOptions.of(1, SnapshotPolicy.always()));

        service.execute(true, spec).block(TIMEOUT);

        assertThat(store.findLatest(key).blockOptional(TIMEOUT)).hasValueSatisfying(snapshot -> assertThat(snapshot.state()).isEqualTo("inside"));
    }

    @Test
    void a_synchronous_subscription_over_the_in_memory_store_is_dispatched_to_with_no_transaction() {
        InMemoryEventStore eventStore = new InMemoryEventStore();
        SynchronousSubscriptionModel subscriptions = new SynchronousSubscriptionModel();
        List<CloudEvent> seenBySubscription = new CopyOnWriteArrayList<>();
        subscriptions.subscribe("names", event -> {
            seenBySubscription.add(event);
            return Mono.empty();
        });
        var service = new ReactiveSnapshotDcbDeciderApplicationService<>(GenericDcbApplicationService.builder(new ReactiveEventStore(eventStore), converter)
                .tagGenerator((DomainEvent event) -> Set.of(TAG))
                .synchronousSubscriptions(subscriptions)
                .transactionExecutor(ReactiveTransactionExecutor.noTransaction())
                .build());
        var spec = ReactiveSnapshotDcbDecider.from(recordingDecider(new ArrayList<>()), store, SnapshotOptions.of(1, SnapshotPolicy.always()));

        Throwable thrown = service.execute(true, spec).then(Mono.<Throwable>empty()).onErrorResume(Mono::just).block(TIMEOUT);

        assertAll(
                () -> assertThat(thrown).as("what execute threw, since only a MongoDB store needs an executor that opens a transaction").isNull(),
                () -> assertThat(eventStore.read(criteria).events()).as("events in the boundary").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").hasSize(1)
        );
    }

    private ReactiveSnapshotDcbDeciderApplicationService<DomainEvent> serviceWithSeededBoundary() {
        InMemoryEventStore eventStore = new InMemoryEventStore();
        DomainEvent seed = new NameDefined(UUID.randomUUID().toString(), time, "name", "seed");
        eventStore.append(List.of(DcbCloudEvents.withTags(converter.toCloudEvent(seed), Set.of(TAG))));
        return new ReactiveSnapshotDcbDeciderApplicationService<>(new GenericDcbApplicationService<>(
                new ReactiveEventStore(eventStore), converter, event -> Set.of(TAG), GenericDcbApplicationService.defaultRetry()));
    }

    private DcbDecider<Boolean, String, DomainEvent> recordingDecider(List<String> startingStates) {
        Decider<Boolean, String, DomainEvent> decider = new Decider<>() {
            @Override
            public String initialState() {
                return "";
            }

            @Override
            public List<DomainEvent> decide(Boolean withinCriteria, String state) {
                startingStates.add(state);
                String eventId = UUID.randomUUID().toString();
                return withinCriteria
                        ? List.of(new NameDefined(eventId, time, "name", "inside"))
                        : List.of(new NameWasChanged(eventId, time, "name", "outside"));
            }

            @Override
            public String evolve(String state, DomainEvent event) {
                return event.name();
            }
        };
        return DcbDecider.from(decider, command -> criteria, event -> Set.of(TAG));
    }
}
