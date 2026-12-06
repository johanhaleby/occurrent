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

package org.occurrent.broker.kafka.blocking.internal;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class KafkaAdmissionGateTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final ExecutorService waiters = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "gate-waiter");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void releaseEveryWaiter() {
        waiters.shutdownNow();
    }

    @Test
    void a_new_gate_is_not_admitted_and_has_no_waiting_thread() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();

        // Then
        assertThat(gate.isAdmitted()).as("admitted").isFalse();
        assertThat(gate.hasWaitingThread()).as("has a waiting thread").isFalse();
    }

    @Test
    void a_pending_gate_parks_its_caller_until_the_build_admits() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        CompletableFuture<Boolean> decision = CompletableFuture.supplyAsync(gate::awaitDecision, waiters);
        awaitWaiting(gate);

        // When
        gate.admit();

        // Then
        assertThat(decisionOf(decision)).as("decision the waiter was woken with").isTrue();
        assertThat(gate.isAdmitted()).as("admitted").isTrue();
        assertThat(gate.hasWaitingThread()).as("has a waiting thread after the admit").isFalse();
    }

    @Test
    void a_pending_gate_parks_its_caller_until_the_build_abandons() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        CompletableFuture<Boolean> decision = CompletableFuture.supplyAsync(gate::awaitDecision, waiters);
        awaitWaiting(gate);

        // When
        gate.abandon();

        // Then
        assertThat(decisionOf(decision)).as("decision the waiter was woken with").isFalse();
        assertThat(gate.isAdmitted()).as("admitted").isFalse();
        assertThat(gate.hasWaitingThread()).as("has a waiting thread after the abandon").isFalse();
    }

    @Test
    void every_waiting_thread_is_woken_by_the_one_decision() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        int waiterCount = 3;
        List<Thread> threads = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Boolean>> decisions = new ArrayList<>();
        for (int i = 0; i < waiterCount; i++) {
            decisions.add(CompletableFuture.supplyAsync(() -> {
                threads.add(Thread.currentThread());
                return gate.awaitDecision();
            }, waiters));
        }
        await().atMost(TIMEOUT).until(() -> threads.size() == waiterCount && threads.stream().allMatch(KafkaAdmissionGateTest::isParkedInTheGate));

        // When
        gate.admit();

        // Then
        for (CompletableFuture<Boolean> decision : decisions) {
            assertThat(decisionOf(decision)).as("decision a waiter was woken with").isTrue();
        }
    }

    @Test
    void the_first_decision_wins_when_the_build_admits_and_then_abandons() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        gate.admit();

        // When
        gate.abandon();

        // Then
        assertThat(gate.isAdmitted()).as("admitted").isTrue();
        assertThat(gate.awaitDecision()).as("decision").isTrue();
    }

    @Test
    void the_first_decision_wins_when_the_build_abandons_and_then_admits() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        gate.abandon();

        // When
        gate.admit();

        // Then
        assertThat(gate.isAdmitted()).as("admitted").isFalse();
        assertThat(gate.awaitDecision()).as("decision").isFalse();
    }

    @Test
    void a_decided_gate_does_not_park_a_loop_that_arrives_later() {
        // Given
        KafkaAdmissionGate admitted = KafkaAdmissionGate.pending();
        admitted.admit();
        KafkaAdmissionGate abandoned = KafkaAdmissionGate.pending();
        abandoned.abandon();

        // Then
        assertThat(admitted.awaitDecision()).as("decision of the admitted gate").isTrue();
        assertThat(abandoned.awaitDecision()).as("decision of the abandoned gate").isFalse();
        assertThat(admitted.hasWaitingThread()).as("the admitted gate has a waiting thread").isFalse();
        assertThat(abandoned.hasWaitingThread()).as("the abandoned gate has a waiting thread").isFalse();
    }

    @Test
    void a_thread_that_arrives_interrupted_still_waits_for_the_decision_and_keeps_its_interrupt_flag() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        AtomicBoolean flagAfterTheWait = new AtomicBoolean();
        CompletableFuture<Boolean> decision = CompletableFuture.supplyAsync(() -> {
            Thread.currentThread().interrupt();
            boolean admitted = gate.awaitDecision();
            flagAfterTheWait.set(Thread.currentThread().isInterrupted());
            return admitted;
        }, waiters);
        // A thread that returned at once could not be a waiter, so this is the proof that the interrupt did not end the wait
        awaitWaiting(gate);

        // When
        gate.admit();

        // Then
        assertThat(decisionOf(decision)).as("decision").isTrue();
        assertThat(flagAfterTheWait).as("the interrupt flag is still set").isTrue();
    }

    @Test
    void a_waiting_thread_that_is_interrupted_is_still_woken_with_the_decision_and_keeps_its_interrupt_flag() {
        // Given
        KafkaAdmissionGate gate = KafkaAdmissionGate.pending();
        AtomicBoolean flagAfterTheWait = new AtomicBoolean();
        CompletableFuture<Thread> waiterThread = new CompletableFuture<>();
        CompletableFuture<Boolean> decision = CompletableFuture.supplyAsync(() -> {
            waiterThread.complete(Thread.currentThread());
            boolean admitted = gate.awaitDecision();
            flagAfterTheWait.set(Thread.currentThread().isInterrupted());
            return admitted;
        }, waiters);
        awaitWaiting(gate);

        // When
        waiterThread.join().interrupt();
        gate.admit();

        // Then
        assertThat(decisionOf(decision)).as("decision").isTrue();
        assertThat(flagAfterTheWait).as("the interrupt flag is still set").isTrue();
    }

    private static boolean isParkedInTheGate(Thread thread) {
        return thread.getState() == Thread.State.WAITING && Arrays.stream(thread.getStackTrace())
                .anyMatch(frame -> frame.getClassName().equals(KafkaAdmissionGate.class.getName()) && frame.getMethodName().equals("awaitDecision"));
    }

    private static boolean decisionOf(CompletableFuture<Boolean> decision) {
        return decision.orTimeout(TIMEOUT.toSeconds(), TimeUnit.SECONDS).join();
    }

    private static void awaitWaiting(KafkaAdmissionGate gate) {
        await().atMost(TIMEOUT).until(gate::hasWaitingThread);
    }
}
