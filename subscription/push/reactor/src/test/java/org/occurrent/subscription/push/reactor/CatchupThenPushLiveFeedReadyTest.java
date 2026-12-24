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

package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("CatchupThenPushLiveFeedReady")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class CatchupThenPushLiveFeedReadyTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final InMemoryReactivePositionOrderedReader store = new InMemoryReactivePositionOrderedReader();
    private final CountDownLatch historyRead = new CountDownLatch(1);
    private final AtomicInteger reads = new AtomicInteger();
    private final PositionOrderedReader reader = observed(store);
    private final PushSubscriptionModel feed = new PushSubscriptionModel();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, marker);
    private final List<String> delivered = new CopyOnWriteArrayList<>();

    @Test
    void an_event_stored_after_the_subscribe_and_before_the_feeder_runs_is_delivered_exactly_once() throws InterruptedException {
        // Given
        Subscription subscription = subscribe();
        // Gives a catch-up that does not wait for its feeder the time to read the history before the event is stored.
        // A catch-up that waits reads nothing, so this runs out.
        historyRead.await(2, TimeUnit.SECONDS);
        store.append(List.of(event("stored-before-the-feeder-ran")));

        // When
        feed.liveFeedReady();
        subscription.waitUntilStarted().block(TIMEOUT);
        store.append(List.of(event("fed")));
        feed.accept(event("fed")).block(TIMEOUT);

        // Then
        assertThat(delivered).as("events delivered to the subscription").containsExactly("stored-before-the-feeder-ran", "fed");
    }

    @Test
    void throws_IllegalStateException_when_liveFeedReady_is_called_after_the_catch_up_read_the_event_store() {
        // Given
        feed.liveFeedReady();
        subscribe().waitUntilStarted().block(TIMEOUT);

        // When
        Throwable thrown = catchThrowable(feed::liveFeedReady);

        // Then
        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("liveFeedReady()");
    }

    @Test
    void a_stop_while_waiting_for_the_live_feed_ends_the_catch_up_without_reading_the_event_store() {
        // Given
        store.append(List.of(event("history")));
        Subscription subscription = subscribe();

        // When
        model.stop();
        subscription.waitUntilStarted().block(TIMEOUT);

        // Then
        assertAll(
                () -> assertThat(reads).as("reads of the head and the history").hasValue(0),
                () -> assertThat(delivered).isEmpty(),
                () -> assertThat(marker.read("sub").blockOptional(TIMEOUT)).as("catch-up marker").isEmpty(),
                () -> assertThat(catchThrowable(feed::liveFeedReady)).as("a feeder becoming ready after the stop").isNull()
        );
    }

    private Subscription subscribe() {
        return model.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> Mono.fromRunnable(() -> delivered.add(e.getId())));
    }

    private PositionOrderedReader observed(PositionOrderedReader delegate) {
        return new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return delegate.readInPositionOrder(filter, range)
                        .doOnSubscribe(__ -> reads.incrementAndGet())
                        .doOnComplete(historyRead::countDown);
            }

            @Override
            public Mono<Long> currentPosition() {
                return delegate.currentPosition().doOnSubscribe(__ -> reads.incrementAndGet());
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
