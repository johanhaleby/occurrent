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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

/**
 * A {@code start(true)} runs the replay of x that a stop parked again. A {@code resumeSubscription(x)} or a nested
 * {@code start(true)} made while that start runs, from inside the live delegate's start(false) or from the listener
 * of the replay of x, asks for the same replay. The call must return without waiting for the start it is made from, and
 * x must be opened in the live delegate once, by the one replay that hands it over, so it gets each event once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupReentrantResumeOfAParkedReplayTest {

    private static final String X = "x";

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private final List<String> receivedByX = new CopyOnWriteArrayList<>();
    private final AtomicBoolean armed = new AtomicBoolean();
    private final CountDownLatch callReturned = new CountDownLatch(1);
    private final AtomicReference<@Nullable Throwable> callThrew = new AtomicReference<>();
    private SubscriptionModel model;

    enum Call {
        RESUME_OF_X, START_TRUE
    }

    static Stream<Arguments> modelsAndCalls() {
        return Stream.of("stream", "dispatcher").flatMap(kind -> Stream.of(Call.values()).map(call -> Arguments.of(kind, call)));
    }

    @AfterEach
    void release_and_shut_down() throws Exception {
        history.gate.countDown();
        if (model != null) {
            CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("modelsAndCalls")
    void a_call_made_from_inside_the_live_start_that_asks_for_the_parked_replay_of_x_returns_and_x_is_opened_once(String kind, Call call) throws Exception {
        // Given a replay of x that a stop parked, and a live start that makes the call
        model = create(kind);
        givenAParkedReplayOfX();
        int opensBefore = live.opensOf(X);
        live.afterTheStartWithoutResuming = () -> {
            if (armed.compareAndSet(true, false)) {
                make(call);
            }
        };

        // When the model is started, and the replay of x it runs again is held before its handover
        assertThatTheCallReturnsAndXIsOpenedOnceOnceTheReplayIsReleased(opensBefore);
    }

    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("modelsAndCalls")
    void a_call_made_from_the_listener_of_the_replay_of_x_run_again_returns_and_x_is_opened_once(String kind, Call call) throws Exception {
        // Given a replay of x that a stop parked, whose listener makes the call when the replay starts
        model = create(kind);
        CatchupListener listener = new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (armed.compareAndSet(true, false)) {
                    make(call);
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        };
        assertThat(((ReplayAwareSubscriptions) model).listenForCatchup(X, listener)).as("whether the listener of x was taken").isTrue();
        givenAParkedReplayOfX();
        int opensBefore = live.opensOf(X);

        // When the model is started, and the replay of x it runs again is held before its handover
        assertThatTheCallReturnsAndXIsOpenedOnceOnceTheReplayIsReleased(opensBefore);
    }

    private void assertThatTheCallReturnsAndXIsOpenedOnceOnceTheReplayIsReleased(int opensBefore) throws InterruptedException {
        history.gate = new CountDownLatch(1);
        armed.set(true);
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));

        // Then the call returns, and nothing opens x while its replay is held
        assertThat(callReturned.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the call returned").isTrue();
        assertThat(callThrew.get()).as("what the call threw").isNull();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> history.readsInFlight.get() > 0);
        assertThat(live.opensOf(X) - opensBefore).as("the opens of x in the live delegate while its replay is held").isZero();

        // And once the replay is released, x is opened once and gets each event once
        history.gate.countDown();
        assertThat(start).as("the start once the replay of x was released").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(live.isRunning(X)).as("whether x runs in the live delegate").isTrue();
            assertThat(receivedByX).as("the history x got").containsExactly("1", "2");
        });
        live.publish(cloudEvent("3"));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(receivedByX).as("the events x got").containsExactly("1", "2", "3"));
        assertThat(live.opensOf(X) - opensBefore).as("the opens of x in the live delegate since the start").isOne();
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
    }

    private void givenAParkedReplayOfX() {
        history.gate = new CountDownLatch(1);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> receivedByX.add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> history.readsInFlight.get() > 0);
        model.stop();
        history.gate.countDown();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isPaused(X)).as("whether the replay of x parked").isTrue());
        assertThat(receivedByX).as("the events x got before its replay parked").isEmpty();
    }

    private void make(Call call) {
        try {
            switch (call) {
                case RESUME_OF_X -> model.resumeSubscription(X);
                case START_TRUE -> model.start(true);
            }
        } catch (Throwable e) {
            callThrew.set(e);
        } finally {
            callReturned.countDown();
        }
    }

    private SubscriptionModel create(String kind) {
        return kind.equals("stream") ? new StreamCatchupSubscriptionModel(live, history, new CatchupSubscriptionModelConfig(1000)) : new CatchupSubscriptionModel(live, history);
    }
}
