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

package org.occurrent.broker.rabbitmq.blocking.internal;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqAdmissionGateTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final ExecutorService executor = Executors.newCachedThreadPool();

    @AfterEach
    void shutDown() {
        executor.shutdownNow();
    }

    @Test
    void a_pending_gate_holds_a_waiting_poll_until_it_is_admitted_and_then_answers_true() throws Exception {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
        Future<Boolean> poll = executor.submit(gate::awaitDecision);
        await().atMost(TIMEOUT).until(gate::hasWaitingThread);

        // When
        assertThat(poll.isDone()).as("the poll returned before the gate was decided").isFalse();
        gate.admit();

        // Then
        assertThat(poll.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the poll's answer").isTrue();
        assertThat(gate.isAdmitted()).as("admitted").isTrue();
    }

    @Test
    void an_abandoned_gate_ends_a_waiting_poll_with_false_and_every_later_poll_too() throws Exception {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
        Future<Boolean> waiting = executor.submit(gate::awaitDecision);
        await().atMost(TIMEOUT).until(gate::hasWaitingThread);

        // When
        gate.abandon();

        // Then
        assertThat(waiting.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the waiting poll's answer").isFalse();
        assertThat(gate.awaitDecision()).as("a later poll's answer").isFalse();
        assertThat(gate.isAdmitted()).as("admitted").isFalse();
    }

    @Test
    void every_thread_waiting_at_the_gate_is_released_by_one_decision() throws Exception {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
        List<Future<Boolean>> polls = new ArrayList<>();
        Queue<Thread> pollThreads = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < 3; i++) {
            polls.add(executor.submit(() -> {
                pollThreads.add(Thread.currentThread());
                return gate.awaitDecision();
            }));
        }
        await().atMost(TIMEOUT).until(() -> pollThreads.size() == 3 && pollThreads.stream().allMatch(thread -> thread.getState() == Thread.State.WAITING));

        // When
        gate.admit();

        // Then
        for (Future<Boolean> poll : polls) {
            assertThat(poll.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("a waiting poll's answer").isTrue();
        }
    }

    @Test
    void the_first_decision_wins_when_the_gate_is_admitted_and_then_abandoned() {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
        gate.admit();

        // When
        gate.abandon();

        // Then
        assertThat(gate.awaitDecision()).as("answer after an admit that an abandon followed").isTrue();
        assertThat(gate.isAdmitted()).as("admitted").isTrue();
    }

    @Test
    void the_first_decision_wins_when_the_gate_is_abandoned_and_then_admitted() {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
        gate.abandon();

        // When
        gate.admit();

        // Then
        assertThat(gate.awaitDecision()).as("answer after an abandon that an admit followed").isFalse();
        assertThat(gate.isAdmitted()).as("admitted").isFalse();
    }

    @Test
    void an_already_admitted_gate_answers_at_once_and_has_no_waiting_thread() {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.admitted();

        // When
        boolean answer = gate.awaitDecision();

        // Then
        assertThat(answer).as("answer").isTrue();
        assertThat(gate.isAdmitted()).as("admitted").isTrue();
        assertThat(gate.hasWaitingThread()).as("a thread waiting").isFalse();
    }

    @Test
    void an_interrupt_ends_the_wait_with_false_and_sets_the_interrupt_status_again_without_deciding_the_gate() throws Exception {
        // Given
        RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
        AtomicReference<Thread> pollThread = new AtomicReference<>();
        Future<List<Boolean>> result = executor.submit(() -> {
            pollThread.set(Thread.currentThread());
            boolean answer = gate.awaitDecision();
            return List.of(answer, Thread.currentThread().isInterrupted());
        });
        await().atMost(TIMEOUT).until(gate::hasWaitingThread);

        // When
        pollThread.get().interrupt();

        // Then
        List<Boolean> outcome = result.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        assertThat(outcome.get(0)).as("the interrupted poll's answer").isFalse();
        assertThat(outcome.get(1)).as("the poll's interrupt status afterwards").isTrue();
        gate.admit();
        assertThat(gate.awaitDecision()).as("the gate was still pending, so the next poll sees the admit").isTrue();
    }
}
