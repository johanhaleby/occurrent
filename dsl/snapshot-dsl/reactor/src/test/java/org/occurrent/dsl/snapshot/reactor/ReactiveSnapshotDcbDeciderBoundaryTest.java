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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.service.reactor.dcb.DcbApplicationService;
import org.occurrent.application.service.reactor.dcb.DcbExecuteOptions;
import org.occurrent.application.service.reactor.dcb.GenericDcbApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.dcb.DecisionBoundary;
import org.occurrent.dsl.dcb.EventSelector;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.dsl.snapshot.DcbSnapshotKeys;
import org.occurrent.dsl.snapshot.SnapshotOptions;
import org.occurrent.dsl.snapshot.SnapshotPolicy;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.URI;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReactiveSnapshotDcbDeciderBoundaryTest {

    private static final String ACCOUNT = "acct";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private ReactorMongoEventStore eventStore;
    private CloudEventConverter<DomainEvent> converter;
    private DcbApplicationService<DomainEvent> applicationService;
    private ReactiveSnapshotDcbDeciderApplicationService<DomainEvent> service;
    private ReactiveSnapshotStore<String> store;
    private LocalDateTime time;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactivesnapshotdcbboundary");
        MongoClient mongoClient = MongoClients.create(connectionString);
        ReactiveMongoTemplate mongoTemplate = new ReactiveMongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase())));
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
        eventStore = new ReactorMongoEventStore(mongoTemplate, config);
        converter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        applicationService = new GenericDcbApplicationService<>(eventStore, converter, (DomainEvent event) -> Set.of(tag()), GenericDcbApplicationService.defaultRetry());
        service = new ReactiveSnapshotDcbDeciderApplicationService<>(applicationService);
        store = ReactiveSnapshotStore.inMemory();
        time = LocalDateTime.now();
    }

    @Test
    void execute_with_a_raw_boundary_keys_the_snapshot_by_the_canonical_key_of_that_criteria() {
        seed();

        service.execute(new Define("A"), snapshotDecider(rawDcbDecider())).block();

        assertThat(store.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).blockOptional()).hasValueSatisfying(snapshot -> assertThat(snapshot.state()).isEqualTo("A"));
    }

    @Test
    void execute_with_a_raw_boundary_keys_the_snapshot_without_asking_the_application_service_for_a_type() {
        seed();
        var nonForwarding = new ReactiveSnapshotDcbDeciderApplicationService<>(new NonForwardingService(applicationService));

        nonForwarding.execute(new Define("A"), snapshotDecider(rawDcbDecider())).block();

        assertThat(store.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).blockOptional()).hasValueSatisfying(snapshot -> assertThat(snapshot.state()).isEqualTo("A"));
    }

    @Test
    void execute_with_a_boundary_that_names_event_classes_keys_the_snapshot_by_the_criteria_the_converter_resolves() {
        EventSelector<DomainEvent> boundary = classBasedBoundary();
        seed();

        service.execute(new Define("A"), snapshotDecider(classBasedDcbDecider())).block();

        String expectedKey = DcbSnapshotKeys.canonicalKey(boundary.toCriteria(type -> converter.getCloudEventType(type)));
        assertThat(store.findLatest(expectedKey).blockOptional()).hasValueSatisfying(snapshot -> assertThat(snapshot.state()).isEqualTo("A"));
    }

    @Test
    void execute_with_a_boundary_that_names_event_classes_does_not_key_the_snapshot_by_the_raw_tags_criteria() {
        seed();

        service.execute(new Define("A"), snapshotDecider(classBasedDcbDecider())).block();

        assertThat(store.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).blockOptional()).isEmpty();
    }

    @Test
    void second_execute_with_a_boundary_that_names_event_classes_resumes_from_the_snapshot_it_saved() {
        seed();
        var decider = snapshotDecider(classBasedDcbDecider());
        service.execute(new Define("A"), decider).block();

        DcbAppendResult second = service.execute(new Change("B"), decider).block();

        String key = DcbSnapshotKeys.canonicalKey(classBasedBoundary().toCriteria(type -> converter.getCloudEventType(type)));
        assertAll(
                () -> assertThat(second).isNotNull(),
                () -> assertThat(store.findLatest(key).blockOptional()).hasValueSatisfying(snapshot -> assertThat(snapshot.state()).isEqualTo("B"))
        );
    }

    @Test
    void execute_with_a_boundary_that_names_event_classes_over_a_service_that_does_not_forward_getCloudEventType_fails_inside_the_Mono_naming_the_service() {
        seed();
        var nonForwarding = new ReactiveSnapshotDcbDeciderApplicationService<>(new NonForwardingService(applicationService));

        Mono<DcbAppendResult> result = nonForwarding.execute(new Define("A"), snapshotDecider(classBasedDcbDecider()));

        StepVerifier.create(result)
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(UnsupportedOperationException.class)
                        .hasMessageContaining(NonForwardingService.class.getName())
                        .hasMessageContaining("forward getCloudEventType(Class)"))
                .verify();
    }

    private ReactiveSnapshotDcbDecider<Cmd, String, DomainEvent> snapshotDecider(DcbDecider<Cmd, String, DomainEvent> dcbDecider) {
        return ReactiveSnapshotDcbDecider.from(dcbDecider, store, SnapshotOptions.of(1, SnapshotPolicy.always()));
    }

    private DcbDecider<Cmd, String, DomainEvent> rawDcbDecider() {
        return DcbDecider.from(decider(), command -> criteria(), event -> Set.of(tag()));
    }

    private DcbDecider<Cmd, String, DomainEvent> classBasedDcbDecider() {
        return DcbDecider.fromBoundary(decider(), (Cmd command) -> classBasedBoundary(), event -> Set.of(tag()));
    }

    private static EventSelector<DomainEvent> classBasedBoundary() {
        return DecisionBoundary.<DomainEvent>events(NameDefined.class, NameWasChanged.class).taggedWith(tag());
    }

    private Decider<Cmd, String, DomainEvent> decider() {
        return Decider.create(
                "",
                (Cmd command, String state) -> switch (command) {
                    case Define define -> List.of(new NameDefined(UUID.randomUUID().toString(), time, "name", define.name()));
                    case Change change -> List.of(new NameWasChanged(UUID.randomUUID().toString(), time, "name", change.name()));
                },
                (state, event) -> event.name()
        );
    }

    private void seed() {
        var cloudEvents = converter.toCloudEvents(List.of((DomainEvent) new NameDefined(UUID.randomUUID().toString(), time, "name", "seed"))).stream()
                .map(event -> DcbCloudEvents.withTags(event, List.of(tag())))
                .toList();
        eventStore.append(cloudEvents).block();
    }

    private static DcbCriteria criteria() {
        return DcbCriteria.tags(tag());
    }

    private static Tag tag() {
        return Tag.of("name", ACCOUNT);
    }

    private sealed interface Cmd {
    }

    private record Define(String name) implements Cmd {
    }

    private record Change(String name) implements Cmd {
    }

    private static final class NonForwardingService implements DcbApplicationService<DomainEvent> {
        private final DcbApplicationService<DomainEvent> delegate;

        NonForwardingService(DcbApplicationService<DomainEvent> delegate) {
            this.delegate = delegate;
        }

        @Override
        public Mono<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<DomainEvent> options, Function<List<DomainEvent>, List<DomainEvent>> functionThatCallsDomainModel) {
            return delegate.execute(criteria, options, functionThatCallsDomainModel);
        }

        @Override
        public Mono<Boolean> isAppendConfirmed(DcbAppendResult appendResult) {
            return delegate.isAppendConfirmed(appendResult);
        }
    }
}
