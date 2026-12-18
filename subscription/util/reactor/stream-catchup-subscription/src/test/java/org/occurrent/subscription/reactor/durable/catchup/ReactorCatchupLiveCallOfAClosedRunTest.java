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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.LosingLiveStartModel;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A call of the live action that the wrapped model makes for a run it closed since, which the catch-up runs no action
 * for and leaves pending, so the wrapped model neither moves its position past the event nor stores it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupLiveCallOfAClosedRunTest {
    private static final String ID = "sub";

    private final List<String> called = new CopyOnWriteArrayList<>();
    private ReactorStreamCatchupSubscriptionModel catchup;
    private Function<CloudEvent, Mono<Void>> liveAction;

    @BeforeEach
    void subscribeStraightToLive() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ScriptedReader());
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(new StringBasedCheckpoint("straight")),
                cloudEvent -> Mono.fromRunnable(() -> called.add(cloudEvent.getId()))).waitUntilStarted().block(Duration.ofSeconds(5));
        liveAction = wrapped.actionOf(ID);
    }

    @AfterEach
    void shutdown() {
        catchup.shutdown();
    }

    @Test
    void a_call_for_a_closed_run_runs_no_action_and_neither_completes_nor_fails() {
        // When the wrapped model calls the live action for a run that is closed
        AtomicBoolean ended = new AtomicBoolean();
        Mono<Void> call = liveAction.apply(event("live-1")).contextWrite(context -> context.put(NativeRun.CONTEXT_KEY, run(false)))
                .doOnTerminate(() -> ended.set(true));

        // Then the call stays pending until the wrapped model disposes it, and the caller's action is not called
        StepVerifier.create(call)
                .expectSubscription()
                .expectNoEvent(Duration.ofMillis(300))
                .thenCancel()
                .verify(Duration.ofSeconds(5));
        assertAll(
                () -> assertThat(ended).as("whether the call completed or failed").isFalse(),
                () -> assertThat(called).as("the events the caller's action got").isEmpty()
        );
    }

    @Test
    void a_call_for_an_open_run_after_one_for_a_closed_run_runs_the_action_and_completes() {
        // Given a call for a closed run that the wrapped model disposed
        StepVerifier.create(liveAction.apply(event("live-1")).contextWrite(context -> context.put(NativeRun.CONTEXT_KEY, run(false))))
                .expectSubscription()
                .thenCancel()
                .verify(Duration.ofSeconds(5));

        // When the wrapped model calls the live action for a run that is open
        Mono<Void> call = liveAction.apply(event("live-2")).contextWrite(context -> context.put(NativeRun.CONTEXT_KEY, run(true)));

        // Then the caller's action gets the event and the call completes
        StepVerifier.create(call).expectComplete().verify(Duration.ofSeconds(5));
        assertThat(called).as("the events the caller's action got").containsExactly("live-2");
    }

    private static NativeRun run(boolean open) {
        return () -> open;
    }

    private static CloudEvent event(String id) {
        return OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").build(), 4);
    }
}
