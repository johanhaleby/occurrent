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

package org.occurrent.subscription.mongodb.spring.blocking;

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.RFC_3339_STRING;

class SpringMongoSubscriptionModelDynamicTokenRetryTest {

    @Test
    void a_new_token_after_a_refusal_is_never_sent_when_retries_are_off() {
        assertThat(openingsWithFreshTokens(RetryStrategy.none())).hasSize(1);
    }

    @Test
    void each_new_token_waits_for_the_backoff_and_counts_towards_the_attempt_limit() {
        Duration backoff = Duration.ofMillis(100);
        List<Long> openings = openingsWithFreshTokens(RetryStrategy.fixed(backoff).maxAttempts(3));

        assertThat(openings).hasSize(3);
        for (int i = 1; i < openings.size(); i++) {
            assertThat(openings.get(i) - openings.get(i - 1)).isGreaterThanOrEqualTo(backoff.toNanos());
        }
    }

    @SuppressWarnings("unchecked")
    private List<Long> openingsWithFreshTokens(RetryStrategy strategy) {
        ExecutorService executor = mock(ExecutorService.class);
        MongoDatabase database = mock(MongoDatabase.class);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        ChangeStreamIterable<Document> stream = mock(ChangeStreamIterable.class, RETURNS_SELF);
        Document present = new Document("operationTime", new BsonTimestamp(100, 1));
        MongoTemplate template = mock(MongoTemplate.class);
        when(template.executeCommand(any(Document.class))).thenReturn(present);
        when(template.getDb()).thenReturn(database);
        when(database.getCollection("events")).thenReturn(collection);
        when(collection.watch(Document.class)).thenReturn(stream);
        var config = SpringMongoSubscriptionModelConfig.withConfig("events", RFC_3339_STRING).executor(executor).retryStrategy(strategy);
        var model = new SpringMongoSubscriptionModel(template, config);

        List<Long> openings = new ArrayList<>();
        when(stream.cursor()).thenAnswer(call -> {
            openings.add(System.nanoTime());
            // A different error after 4 refusals ends the test even if the model ignores the retry limit for 280.
            int code = openings.size() <= 4 ? 280 : 9;
            throw new MongoCommandException(new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code))
                    .append("errmsg", new BsonString("error " + code)), new ServerAddress());
        });
        AtomicInteger calls = new AtomicInteger();
        StartAt start = StartAt.dynamic(context -> {
            String data = "8200000001%08X".formatted(calls.incrementAndGet());
            return StartAt.checkpoint(new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString(data))));
        });
        model.subscribe("orders", null, start, event -> {});
        ArgumentCaptor<Runnable> task = ArgumentCaptor.forClass(Runnable.class);
        verify(executor).execute(task.capture());
        task.getValue().run();
        return openings;
    }
}
