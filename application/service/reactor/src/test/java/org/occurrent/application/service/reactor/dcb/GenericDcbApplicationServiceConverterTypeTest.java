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

package org.occurrent.application.service.reactor.dcb;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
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
import reactor.test.StepVerifier;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class GenericDcbApplicationServiceConverterTypeTest {

    private static final Tag TAG = Tag.parse("order:1");

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_reactive_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".dcbconvertertype");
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
    }

    @Test
    void refuses_to_append_when_the_converter_writes_another_type_than_getCloudEventType_returns_and_writes_nothing() {
        var applicationService = serviceWith(new TypeConverter(true));
        AtomicInteger decisions = new AtomicInteger();

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> {
                    decisions.incrementAndGet();
                    return List.of(new OrderPlaced("1"));
                }))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(OrderPlaced.class.getName())
                        .hasMessageContaining("\"" + OrderPlaced.class.getName() + "\"")
                        .hasMessageContaining("\"OrderPlaced\"")
                        .hasMessageContaining("Nothing was written"))
                .verify();

        assertThat(decisions).hasValue(1);
        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    @Test
    void appends_when_the_converter_writes_the_type_getCloudEventType_returns() {
        var applicationService = serviceWith(new TypeConverter(false));

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> List.of(new OrderPlaced("1"))))
                .assertNext(result -> assertThat(result.eventCount()).isEqualTo(1))
                .verifyComplete();

        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).extracting(CloudEvent::getType).containsExactly(OrderPlaced.class.getName());
        assertThat(requireNonNull(eventStore.read(DcbCriteria.type(OrderPlaced.class.getName())).block()).events()).hasSize(1);
    }

    @Test
    void refuses_to_append_when_the_converter_writes_a_type_with_whitespace_around_it_and_writes_nothing() {
        var applicationService = serviceWith(new FixedTypeConverter("OrderPlaced "));
        AtomicInteger decisions = new AtomicInteger();

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> {
                    decisions.incrementAndGet();
                    return List.of(new OrderPlaced("1"));
                }))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("\"OrderPlaced \"")
                        .hasMessageContaining("whitespace around it")
                        .hasMessageContaining("Nothing was written"))
                .verify();

        assertThat(decisions).hasValue(1);
        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    @Test
    void refuses_to_append_when_the_converter_writes_a_blank_type_and_writes_nothing() {
        var applicationService = serviceWith(new FixedTypeConverter(""));
        AtomicInteger decisions = new AtomicInteger();

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> {
                    decisions.incrementAndGet();
                    return List.of(new OrderPlaced("1"));
                }))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("\"\"")
                        .hasMessageContaining("which is blank")
                        .hasMessageContaining("Nothing was written"))
                .verify();

        assertThat(decisions).hasValue(1);
        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    @Test
    void appends_when_the_converter_writes_a_type_without_whitespace_around_it() {
        var applicationService = serviceWith(new FixedTypeConverter("OrderPlaced"));

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> List.of(new OrderPlaced("1"))))
                .assertNext(result -> assertThat(result.eventCount()).isEqualTo(1))
                .verifyComplete();

        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).extracting(CloudEvent::getType).containsExactly("OrderPlaced");
    }

    @Test
    void refuses_to_append_when_the_converter_returns_another_number_of_cloud_events_than_domain_events_and_writes_nothing() {
        var applicationService = serviceWith(new TypeConverter(false) {
            @Override
            public List<CloudEvent> toCloudEvents(List<OrderPlaced> events) {
                List<CloudEvent> cloudEvents = new ArrayList<>(super.toCloudEvents(events));
                cloudEvents.addAll(super.toCloudEvents(events));
                return cloudEvents;
            }
        });

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> List.of(new OrderPlaced("1"))))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("returned 2 CloudEvents for 1 domain events"))
                .verify();

        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    @Test
    void refuses_to_append_when_only_a_later_event_is_converted_to_another_type_than_getCloudEventType_returns_and_writes_nothing() {
        var applicationService = orderEventServiceWith(new PerClassTypeConverter("OrderShipped", OrderShipped.class.getName()));
        AtomicInteger decisions = new AtomicInteger();

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> {
                    decisions.incrementAndGet();
                    return List.of(new OrderPlaced("1"), new OrderShipped("1"));
                }))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(OrderShipped.class.getName())
                        .hasMessageNotContaining(OrderPlaced.class.getName())
                        .hasMessageContaining("\"OrderShipped\"")
                        .hasMessageContaining("Nothing was written"))
                .verify();

        assertThat(decisions).hasValue(1);
        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    @Test
    void refuses_to_append_when_only_a_later_event_is_converted_to_a_blank_type_and_writes_nothing() {
        var applicationService = orderEventServiceWith(new PerClassTypeConverter("", ""));
        AtomicInteger decisions = new AtomicInteger();

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> {
                    decisions.incrementAndGet();
                    return List.of(new OrderPlaced("1"), new OrderShipped("1"));
                }))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(OrderShipped.class.getName())
                        .hasMessageNotContaining(OrderPlaced.class.getName())
                        .hasMessageContaining("which is blank")
                        .hasMessageContaining("Nothing was written"))
                .verify();

        assertThat(decisions).hasValue(1);
        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    @Test
    void refuses_to_append_when_only_a_later_event_is_converted_to_a_type_with_whitespace_around_it_and_writes_nothing() {
        var applicationService = orderEventServiceWith(new PerClassTypeConverter("OrderShipped ", "OrderShipped "));
        AtomicInteger decisions = new AtomicInteger();

        StepVerifier.create(applicationService.execute(DcbCriteria.tags(TAG), events -> {
                    decisions.incrementAndGet();
                    return List.of(new OrderPlaced("1"), new OrderShipped("1"));
                }))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(OrderShipped.class.getName())
                        .hasMessageNotContaining(OrderPlaced.class.getName())
                        .hasMessageContaining("whitespace around it")
                        .hasMessageContaining("Nothing was written"))
                .verify();

        assertThat(decisions).hasValue(1);
        assertThat(requireNonNull(eventStore.read(DcbCriteria.all()).block()).events()).isEmpty();
    }

    private GenericDcbApplicationService<OrderEvent> orderEventServiceWith(CloudEventConverter<OrderEvent> converter) {
        return new GenericDcbApplicationService<>(eventStore, converter, event -> Set.of(TAG));
    }

    private GenericDcbApplicationService<OrderPlaced> serviceWith(CloudEventConverter<OrderPlaced> converter) {
        return new GenericDcbApplicationService<>(eventStore, converter, event -> Set.of(TAG));
    }

    private interface OrderEvent {
        String orderId();
    }

    private record OrderPlaced(String orderId) implements OrderEvent {
    }

    private record OrderShipped(String orderId) implements OrderEvent {
    }

    // Always writes the fully qualified class name as type, and gives the simple name from getCloudEventType when asked to
    private static class TypeConverter implements CloudEventConverter<OrderPlaced> {
        private final boolean givesSimpleName;

        TypeConverter(boolean givesSimpleName) {
            this.givesSimpleName = givesSimpleName;
        }

        @Override
        public CloudEvent toCloudEvent(OrderPlaced event) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(event.getClass().getName())
                    .withData(event.orderId().getBytes(UTF_8))
                    .build();
        }

        @Override
        public OrderPlaced toDomainEvent(CloudEvent cloudEvent) {
            return new OrderPlaced(new String(cloudEvent.getData().toBytes(), UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends OrderPlaced> type) {
            return givesSimpleName ? type.getSimpleName() : type.getName();
        }
    }

    // Writes the given type and gives the same type from getCloudEventType
    private static class FixedTypeConverter implements CloudEventConverter<OrderPlaced> {
        private final String type;

        FixedTypeConverter(String type) {
            this.type = type;
        }

        @Override
        public CloudEvent toCloudEvent(OrderPlaced event) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(type)
                    .withData(event.orderId().getBytes(UTF_8))
                    .build();
        }

        @Override
        public OrderPlaced toDomainEvent(CloudEvent cloudEvent) {
            return new OrderPlaced(new String(cloudEvent.getData().toBytes(), UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends OrderPlaced> type) {
            return this.type;
        }
    }

    // Writes and gives the fully qualified class name for OrderPlaced, and the given types for OrderShipped
    private static class PerClassTypeConverter implements CloudEventConverter<OrderEvent> {
        private final String typeWrittenForShipped;
        private final String typeGivenForShipped;

        PerClassTypeConverter(String typeWrittenForShipped, String typeGivenForShipped) {
            this.typeWrittenForShipped = typeWrittenForShipped;
            this.typeGivenForShipped = typeGivenForShipped;
        }

        @Override
        public CloudEvent toCloudEvent(OrderEvent event) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(event instanceof OrderShipped ? typeWrittenForShipped : event.getClass().getName())
                    .withData(event.orderId().getBytes(UTF_8))
                    .build();
        }

        @Override
        public OrderEvent toDomainEvent(CloudEvent cloudEvent) {
            return new OrderPlaced(new String(cloudEvent.getData().toBytes(), UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends OrderEvent> type) {
            return type == OrderShipped.class ? typeGivenForShipped : type.getName();
        }
    }
}
