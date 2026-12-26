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

package org.occurrent.subscription.reactor.durable;

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModelConfig;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import reactor.core.publisher.Mono;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A subscription from a dynamic start position that answers {@code StartAt.now()}, or from the subscription-model
 * default, over a {@link ReactorMongoSubscriptionModel} whose reply to {@code hello} has no {@code localTime}, and a
 * restart after lost history over the same kind of model. Needs no MongoDB, since that reply and a change stream that
 * fails with 286 are all the model asks MongoDB for.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelWithoutServerClockTest {

    private static final Duration FAILS_WITHIN = Duration.ofSeconds(5);
    private static final String SUBSCRIPTION_ID = "someSubscription";

    private final ReactorMongoSubscriptionModel mongoModel = new ReactorMongoSubscriptionModel(answeringHelloWithoutAClock(), "events",
            TimeRepresentation.RFC_3339_STRING);

    @AfterEach
    void shutdown() {
        mongoModel.shutdown();
    }

    @Test
    void a_dynamic_now_fails_the_start_when_mongodb_gives_no_position() {
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(mongoModel, new InMemoryCheckpointStorage());

        try {
            assertThat(model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(StartAt::now), cloudEvent -> Mono.empty()).waitUntilStarted().toFuture())
                    .as("waiting for the start of the subscription")
                    .failsWithin(FAILS_WITHIN).withThrowableOfType(ExecutionException.class).havingCause()
                    .isInstanceOf(IllegalStateException.class)
                    .withMessageContaining("answered nothing when asked where its feed was when subscribe(..) was called");
        } finally {
            model.shutdown();
        }
    }

    @Test
    void a_dynamic_now_configured_to_start_anyway_fails_the_start_as_in_0_34_0_when_mongodb_gives_no_position() {
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(mongoModel, new InMemoryCheckpointStorage(),
                new ReactorDurableSubscriptionModelConfig(1).startWhenNoStartPositionCanBeRecorded(true));

        try {
            assertThat(model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(StartAt::now), cloudEvent -> Mono.empty()).waitUntilStarted().toFuture())
                    .as("waiting for the start of the subscription")
                    .failsWithin(FAILS_WITHIN).withThrowableOfType(ExecutionException.class).havingCause()
                    .withMessageContaining("has no localTime");
        } finally {
            model.shutdown();
        }
    }

    @ParameterizedTest(name = "startWhenNoStartPositionCanBeRecorded={0}")
    @ValueSource(booleans = {false, true})
    void a_subscription_from_the_model_default_with_nothing_stored_fails_the_start_when_mongodb_gives_no_position(boolean startAnyway) {
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(mongoModel, new InMemoryCheckpointStorage(),
                new ReactorDurableSubscriptionModelConfig(1).startWhenNoStartPositionCanBeRecorded(startAnyway));

        try {
            assertThat(model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), cloudEvent -> Mono.empty()).waitUntilStarted().toFuture())
                    .as("waiting for the start of the subscription")
                    .failsWithin(FAILS_WITHIN).withThrowableOfType(ExecutionException.class).havingCause()
                    .withMessageContaining(startAnyway ? "has no localTime" : "answered nothing when asked for the current position");
        } finally {
            model.shutdown();
        }
    }

    @Test
    void a_restart_after_lost_history_that_cannot_read_the_present_leaves_the_lost_checkpoint_stored() {
        // Given
        AtomicInteger commandsAfterTheLoss = new AtomicInteger();
        ReactorMongoSubscriptionModel losingItsHistory = new ReactorMongoSubscriptionModel(answeringHelloWithoutAClock(true, commandsAfterTheLoss), "events",
                TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.ofMillis(20), Duration.ofMillis(200)).restartSubscriptionsOnChangeStreamHistoryLost(true));
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        Checkpoint lost = new MongoOperationTimeCheckpoint(new BsonTimestamp(1, 0));
        storage.save(SUBSCRIPTION_ID, lost).block(FAILS_WITHIN);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(losingItsHistory, storage);

        try {
            // When
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), cloudEvent -> Mono.empty()).waitUntilStarted().block(FAILS_WITHIN);

            // Then
            await().atMost(FAILS_WITHIN).untilAsserted(() -> assertThat(commandsAfterTheLoss).as("commands asked once the history was lost").hasPositiveValue());
            assertThat(storage.read(SUBSCRIPTION_ID).block(FAILS_WITHIN)).as("checkpoint stored after the restart without a clock").isEqualTo(lost);
        } finally {
            model.shutdown();
        }
    }

    private static ReactiveMongoOperations answeringHelloWithoutAClock() {
        return answeringHelloWithoutAClock(false, new AtomicInteger());
    }

    // Answers every command with a reply that has no localTime and refuses every other call, so a test fails when the
    // model asks MongoDB for more than its clock. With losesTheHistory, every change stream fails with 286 as it opens,
    // and each command after that is counted
    private static ReactiveMongoOperations answeringHelloWithoutAClock(boolean losesTheHistory, AtomicInteger commandsAfterTheLoss) {
        AtomicBoolean historyLost = new AtomicBoolean();
        return (ReactiveMongoOperations) Proxy.newProxyInstance(ReactiveMongoOperations.class.getClassLoader(), new Class<?>[]{ReactiveMongoOperations.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("executeCommand") && method.getParameterCount() == 1 && args[0] instanceof Document) {
                        if (historyLost.get()) {
                            commandsAfterTheLoss.incrementAndGet();
                        }
                        return Mono.just(new Document("ok", 1.0));
                    }
                    if (losesTheHistory && method.getName().equals("getCollection")) {
                        historyLost.set(true);
                        return Mono.error(new MongoCommandException(new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(286))
                                .append("codeName", new BsonString("ChangeStreamHistoryLost")), new ServerAddress()));
                    }
                    return switch (method.getName()) {
                        case "toString" -> "ReactiveMongoOperations answering hello without a clock";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException(method.toString());
                    };
                });
    }
}
