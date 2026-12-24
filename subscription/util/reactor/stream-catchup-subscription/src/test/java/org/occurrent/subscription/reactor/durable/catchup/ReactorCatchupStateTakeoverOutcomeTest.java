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

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

// What the wait on a replay's start answers when a takeover registers while the replay's own result is being picked.
// The window is too narrow to open through the subscription model, so the state is driven directly
class ReactorCatchupStateTakeoverOutcomeTest {
    private static final Duration DEADLINE = Duration.ofSeconds(10);

    @Test
    void a_takeover_registered_before_the_own_start_answers_wins_the_wait() throws Exception {
        // Given a takeover that registers after the wait began and before the own start answers
        Object replay = newState();
        Object takeover = newState();
        Mono<Void> own = Mono.defer(() -> {
            follow(replay, takeover);
            return Mono.empty();
        });
        IllegalStateException failure = new IllegalStateException("the takeover fails");

        // When
        CompletableFuture<Void> waiter = outcome(replay, own).toFuture();
        boolean pendingBeforeTheTakeoverAnswered = !waiter.isDone();
        startedOf(takeover).tryEmitError(failure);

        // Then
        assertAll(
                () -> assertThat(pendingBeforeTheTakeoverAnswered).as("whether the wait was pending before the takeover answered").isTrue(),
                () -> assertThat(waiter).as("the wait, which the takeover answers").failsWithin(DEADLINE)
                        .withThrowableThat().havingCause().isSameAs(failure)
        );
    }

    @Test
    void a_wait_with_no_takeover_answers_the_own_start() throws Exception {
        // Given a replay that nothing takes over
        Object replay = newState();

        // When
        CompletableFuture<Void> waiter = outcome(replay, Mono.empty()).toFuture();

        // Then
        assertThat(waiter).succeedsWithin(DEADLINE);
    }

    private static Class<?> stateClass() {
        return Arrays.stream(NamedCatchupSupport.class.getDeclaredClasses())
                .filter(type -> type.getSimpleName().equals("CatchupState"))
                .findFirst()
                .orElseThrow();
    }

    private static Object newState() throws Exception {
        Constructor<?> constructor = stateClass().getDeclaredConstructors()[0];
        constructor.setAccessible(true);
        return constructor.newInstance(new Object[]{null});
    }

    private static void follow(Object state, Object takeover) {
        try {
            Method follow = stateClass().getDeclaredMethod("follow", stateClass());
            follow.setAccessible(true);
            follow.invoke(state, takeover);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Mono<Void> outcome(Object state, Mono<Void> own) throws Exception {
        Method outcome = stateClass().getDeclaredMethod("outcome", Mono.class);
        outcome.setAccessible(true);
        return (Mono<Void>) outcome.invoke(state, own);
    }

    @SuppressWarnings("unchecked")
    private static Sinks.Empty<Void> startedOf(Object state) throws Exception {
        Field started = stateClass().getDeclaredField("started");
        started.setAccessible(true);
        return (Sinks.Empty<Void>) started.get(state);
    }
}
