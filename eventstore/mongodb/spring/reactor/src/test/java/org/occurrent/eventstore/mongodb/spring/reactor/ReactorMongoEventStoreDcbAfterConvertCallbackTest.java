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
package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.reactivestreams.Publisher;
import org.springframework.data.mapping.callback.ReactiveEntityCallbacks;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.mapping.event.ReactiveAfterConvertCallback;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB read uses the document returned by the template's {@code ReactiveAfterConvertCallback}.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbAfterConvertCallbackTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String DEPOSITED_V2 = "DepositedV2";
    private static final String ACCOUNT = "account:a1";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private SimpleReactiveMongoDatabaseFactory databaseFactory;

    @BeforeEach
    void create_a_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, connectionString.getDatabase());
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void a_dcb_read_returns_the_event_type_from_the_after_convert_callback() {
        ReactiveMongoTemplate template = new ReactiveMongoTemplate(databaseFactory);
        template.setEntityCallbacks(ReactiveEntityCallbacks.create(new TypeUpcastingCallback()));
        ReactorMongoEventStore store = new ReactorMongoEventStore(template, config());
        store.append(List.of(taggedEventWithId("deposited", DEPOSITED, ACCOUNT))).block(TIMEOUT);

        List<CloudEvent> events = store.read(DcbCriteria.all()).block(TIMEOUT).events();

        assertThat(events).as("Events a DCB read returned")
                .singleElement()
                .satisfies(event -> {
                    assertThat(event.getId()).isEqualTo("deposited");
                    assertThat(event.getType()).as("Type of the event after the callback upcast it").isEqualTo(DEPOSITED_V2);
                });
    }

    private EventStoreConfig config() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class TypeUpcastingCallback implements ReactiveAfterConvertCallback<Document> {
        @Override
        public Publisher<Document> onAfterConvert(Document entity, Document document, String collection) {
            if (!EVENTS.equals(collection) || !DEPOSITED.equals(entity.get("type"))) {
                return Mono.just(entity);
            }
            Document upcast = new Document(entity);
            upcast.put("type", DEPOSITED_V2);
            return Mono.just(upcast);
        }
    }
}
