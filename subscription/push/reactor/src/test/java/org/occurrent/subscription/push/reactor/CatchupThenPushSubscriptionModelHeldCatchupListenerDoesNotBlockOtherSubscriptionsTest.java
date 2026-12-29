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
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A catch-up listener of one subscription that is still inside {@code historyRead} must not keep a lifecycle call for
 * another subscription on the same model from returning.
 * <p>
 * The live feed takes one subscription at a time, so the two only overlap once the first is cancelled while its
 * replay is held in the handler of its last event. That replay still reaches the end of its history after the second
 * subscription was registered.
 */
class CatchupThenPushSubscriptionModelHeldCatchupListenerDoesNotBlockOtherSubscriptionsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    @Test
    void a_listener_held_in_history_read_for_a_cancelled_subscription_does_not_keep_the_next_subscription_from_being_paused() throws Exception {
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(), ReadyFeeds.pushModel(), new InMemoryCheckpointStorage());
        CountDownLatch historyReadEntered = new CountDownLatch(1);
        CountDownLatch releaseHistoryRead = new CountDownLatch(1);
        CountDownLatch lastEventReached = new CountDownLatch(1);
        CountDownLatch releaseLastEvent = new CountDownLatch(1);
        CountDownLatch nextReceivedItsEvent = new CountDownLatch(1);
        CountDownLatch nextPaused = new CountDownLatch(1);
        model.listenForCatchup("cancelled", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
                historyReadEntered.countDown();
                awaitRelease(releaseHistoryRead);
            }
        });
        Thread pauseNext = new Thread(() -> {
            model.pauseSubscription("next");
            nextPaused.countDown();
        }, "pause-next");
        try {
            model.subscribe("cancelled", null, StartAt.subscriptionModelDefault(), ce -> Mono.fromRunnable(() -> {
                lastEventReached.countDown();
                awaitRelease(releaseLastEvent);
            }));
            assertThat(lastEventReached.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the first subscription is replaying its last event").isTrue();
            model.cancelSubscription("cancelled").block(TIMEOUT);
            model.subscribe("next", null, StartAt.subscriptionModelDefault(), ce -> Mono.fromRunnable(nextReceivedItsEvent::countDown));
            assertThat(nextReceivedItsEvent.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the next subscription replays its event").isTrue();

            releaseLastEvent.countDown();
            assertThat(historyReadEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the cancelled subscription's listener is inside historyRead").isTrue();
            pauseNext.start();

            assertThat(nextPaused.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("pauseSubscription for the next subscription returns while the cancelled subscription's listener is still inside historyRead")
                    .isTrue();
        } finally {
            releaseLastEvent.countDown();
            releaseHistoryRead.countDown();
            pauseNext.join(TIMEOUT.toMillis());
            model.shutdown();
        }
    }

    @Test
    void a_listener_that_unregisters_itself_in_the_history_read_of_an_unfinished_catch_up_hears_no_start_for_the_next_one() throws Exception {
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(), ReadyFeeds.pushModel(), new InMemoryCheckpointStorage());
        AtomicInteger catchupsStarted = new AtomicInteger();
        AtomicInteger historiesRead = new AtomicInteger();
        CountDownLatch firstReachedHistory = new CountDownLatch(1);
        CountDownLatch nextReceivedItsEvent = new CountDownLatch(1);
        model.listenForCatchup("rebuilt", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                catchupsStarted.incrementAndGet();
            }

            @Override
            public void historyRead(Object episode) {
                historiesRead.incrementAndGet();
                model.stopListeningForCatchup("rebuilt", this);
            }
        });
        try {
            // A handler that never completes keeps the first catch-up from reaching the end of its history
            model.subscribe("rebuilt", null, StartAt.subscriptionModelDefault(), ce -> Mono.<Void>never()
                    .doOnSubscribe(__ -> firstReachedHistory.countDown()));
            assertThat(firstReachedHistory.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the first catch-up is reading its history").isTrue();
            model.cancelSubscription("rebuilt").block(TIMEOUT);

            model.subscribe("rebuilt", null, StartAt.subscriptionModelDefault(), ce -> Mono.fromRunnable(nextReceivedItsEvent::countDown));
            assertThat(nextReceivedItsEvent.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the next catch-up replays its event").isTrue();

            assertThat(catchupsStarted).as("catchupStarted calls").hasValue(1);
            assertThat(historiesRead).as("historyRead calls").hasValue(1);
        } finally {
            model.shutdown();
        }
    }

    // Twice the test's own wait, so the assertion above gives up before a listener the model calls under its monitor returns
    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(TIMEOUT.toMillis() * 2, TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("The test never released the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the latch", e);
        }
    }

    private static PositionOrderedReader reader() {
        return new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Flux.just(cloudEvent());
            }

            @Override
            public Mono<Long> currentPosition() {
                return Mono.just(1L);
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1()
                .withId("1")
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Created")
                .build();
    }
}
