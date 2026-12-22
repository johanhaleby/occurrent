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

package org.occurrent.subscription.mongodb.spring.reactor;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoSubscriptionModelStartPositionTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_dynamic_checkpoint_string_with_a_null_operation_time_is_refused_without_opening_a_change_stream(boolean named) {
        List<String> mongoCalls = new CopyOnWriteArrayList<>();
        ReactiveMongoOperations mongo = (ReactiveMongoOperations) Proxy.newProxyInstance(
                ReactiveMongoOperations.class.getClassLoader(), new Class<?>[]{ReactiveMongoOperations.class},
                (proxy, method, args) -> {
                    mongoCalls.add(method.getName());
                    throw new UnsupportedOperationException(method.getName());
                });
        Duration retryDelay = Duration.ofMillis(1);
        ReactorMongoSubscriptionModel model = new ReactorMongoSubscriptionModel(mongo, "events", TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(retryDelay, retryDelay));

        StartAt answered = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        StartAt refusedOnRetry = StartAt.checkpoint(GlobalCheckpoint.of(1));
        AtomicInteger asked = new AtomicInteger();
        StartAt dynamic = StartAt.dynamic(ctx -> asked.incrementAndGet() == 1 ? answered : refusedOnRetry);

        try {
            Duration retryWindow = Duration.ofMillis(10);
            StepVerifier.withVirtualTime(() -> {
                        Mono<?> outcome = named ? model.subscribe("test", dynamic, event -> Mono.empty()).waitUntilStarted() : model.subscribe(dynamic).next();
                        return outcome.take(retryWindow);
                    })
                    .expectSubscription()
                    .thenAwait(retryWindow)
                    .expectErrorSatisfies(throwable -> {
                        assertThat(asked).as("times the position was resolved").hasValue(1);
                        assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class);
                        assertThat(((UnsupportedStartAtException) throwable).startAt()).isSameAs(answered);
                    })
                    .verify(Duration.ofSeconds(5));

            assertThat(mongoCalls).as("MongoDB calls").isEmpty();
        } finally {
            model.shutdown();
        }
    }
}
