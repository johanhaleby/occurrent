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
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.occurrent.retry.RetryStrategy;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqBuildHolderTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String SOURCE_NAME = "RabbitMqCloudEventSource on queue \"q\"";

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final RabbitMqBuildHolder<String> holder = new RabbitMqBuildHolder<>(SOURCE_NAME, source -> null);

    @AfterEach
    void shutDown() {
        executor.shutdownNow();
    }

    @Test
    void serial_calls_run_the_attempt_once_and_hand_the_admitted_source_to_every_later_call() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> "source-" + attempts.incrementAndGet());

        // When
        String first = supplier.get();
        String second = supplier.get();

        // Then
        assertThat(first).as("first call").isEqualTo("source-1");
        assertThat(second).as("second call").isSameAs(first);
        assertThat(attempts).as("attempts that ran").hasValue(1);
    }

    @Test
    void a_failed_attempt_leaves_the_next_call_to_run_the_attempt_again() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("expected, the first attempt fails");
            }
            return "second";
        });
        catchThrowable(supplier::get);

        // When
        String built = supplier.get();

        // Then
        assertThat(built).as("source of the second call").isEqualTo("second");
        assertThat(attempts).as("attempts that ran").hasValue(2);
    }

    @Test
    void a_call_after_the_build_ended_throws_and_opens_nothing() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> "built-" + attempts.incrementAndGet());
        holder.end(supplier);

        // When
        Throwable thrown = catchThrowable(supplier::get);

        // Then
        assertThat(thrown).as("what the late call threw").isExactlyInstanceOf(IllegalStateException.class).hasMessageContainingAll(SOURCE_NAME, "has ended");
        assertThat(attempts).as("attempts that ran").hasValue(1);
    }

    @Test
    void a_late_call_after_the_build_ended_without_a_source_throws_and_opens_nothing() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> "built-" + attempts.incrementAndGet());
        catchThrowable(() -> holder.end(() -> null));

        // When
        Throwable thrown = catchThrowable(supplier::get);

        // Then
        assertThat(thrown).as("what the late call threw").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("has ended");
        assertThat(attempts).as("attempts that ran").hasValue(0);
    }

    @Test
    void the_terminal_failure_is_thrown_by_every_later_call_and_the_attempt_never_runs_again() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        IllegalStateException terminal = new IllegalStateException("expected, the ready was refused");
        Supplier<String> supplier = holder.supplier(() -> {
            attempts.incrementAndGet();
            throw holder.terminal(terminal);
        });
        Throwable first = catchThrowable(supplier::get);

        // When
        Throwable second = catchThrowable(supplier::get);
        Throwable third = catchThrowable(supplier::get);

        // Then
        assertThat(first).as("first call").isSameAs(terminal);
        assertThat(second).as("second call").isSameAs(terminal);
        assertThat(third).as("third call").isSameAs(terminal);
        assertThat(attempts).as("attempts that ran").hasValue(1);
    }

    @Test
    void the_retry_predicate_refuses_the_terminal_failure_by_identity_and_nothing_else() {
        // Given
        IllegalStateException terminal = new IllegalStateException("expected, same message");
        IllegalStateException lookalike = new IllegalStateException("expected, same message");
        holder.terminal(terminal);

        // When
        boolean retryTheTerminal = holder.retryWhileNotTerminal().test(terminal);
        boolean retryTheLookalike = holder.retryWhileNotTerminal().test(lookalike);

        // Then
        assertThat(retryTheTerminal).as("retry the terminal failure").isFalse();
        assertThat(retryTheLookalike).as("retry a failure equal to it").isTrue();
    }

    @Test
    void a_terminal_failure_stops_a_retry_strategy_after_the_attempt_that_stored_it() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        IllegalStateException terminal = new IllegalStateException("expected, the ready was refused");
        Supplier<String> supplier = holder.supplier(() -> {
            attempts.incrementAndGet();
            throw holder.terminal(terminal);
        });
        RetryStrategy retry = RetryStrategy.fixed(1).infiniteAttempts();

        // When
        Throwable thrown = catchThrowable(() -> holder.end(() -> retry.execute(supplier, holder.retryWhileNotTerminal())));

        // Then
        assertThat(thrown).as("what end threw").isSameAs(terminal);
        assertThat(thrown.getSuppressed()).as("suppressed on it").isEmpty();
        assertThat(attempts).as("attempts that ran").hasValue(1);
    }

    @Test
    void other_failures_are_retried_until_an_attempt_returns_a_source() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> {
            if (attempts.incrementAndGet() < 3) {
                throw new IllegalStateException("expected, attempt " + attempts.get() + " fails");
            }
            return "third";
        });
        RetryStrategy retry = RetryStrategy.fixed(1).infiniteAttempts();

        // When
        String built = holder.end(() -> retry.execute(supplier, holder.retryWhileNotTerminal()));

        // Then
        assertThat(built).as("what end returned").isEqualTo("third");
        assertThat(attempts).as("attempts that ran").hasValue(3);
    }

    @Test
    void end_returns_the_admitted_source_and_never_the_value_the_retry_returned() {
        // Given
        Supplier<String> supplier = holder.supplier(() -> "built");

        // When
        String returned = holder.end(() -> {
            supplier.get();
            return "made up by a retry strategy outside Occurrent";
        });

        // Then
        assertThat(returned).as("what end returned").isEqualTo("built");
    }

    @Test
    void end_throws_when_a_retry_strategy_returns_without_calling_the_supplier() {
        // Given
        // (no supplier is ever handed out)

        // When
        Throwable thrown = catchThrowable(() -> holder.end(() -> "made up, the supplier was never called"));

        // Then
        assertThat(thrown).as("what end threw").isExactlyInstanceOf(RabbitMqSourceException.class)
                .hasMessage(SOURCE_NAME + ": the retry strategy returned without a built source.");
    }

    @Test
    void end_throws_what_leaves_the_retry_as_it_is_when_no_failure_was_stored() {
        // Given
        IOException checked = new IOException("expected, thrown by a retry strategy");

        // When
        Throwable thrown = catchThrowable(() -> holder.end(() -> {
            throw sneaky(checked);
        }));

        // Then
        assertThat(thrown).as("what end threw").isSameAs(checked);
    }

    @Test
    void a_stored_failure_wins_over_what_leaves_the_retry_and_that_is_attached_as_suppressed() {
        // Given
        IllegalStateException stored = new IllegalStateException("expected, stored");
        RuntimeException leftRetry = new RuntimeException("expected, left the retry");
        holder.terminal(stored);

        // When
        Throwable thrown = catchThrowable(() -> holder.end(() -> {
            throw leftRetry;
        }));

        // Then
        assertThat(thrown).as("what end threw").isSameAs(stored);
        assertThat(thrown.getSuppressed()).as("suppressed on it").containsExactly(leftRetry);
    }

    @Test
    void a_stored_failure_is_thrown_when_the_retry_returns_normally() {
        // Given
        IllegalStateException stored = new IllegalStateException("expected, stored");
        holder.terminal(stored);

        // When
        Throwable thrown = catchThrowable(() -> holder.end(() -> "returned normally"));

        // Then
        assertThat(thrown).as("what end threw").isSameAs(stored);
        assertThat(thrown.getSuppressed()).as("suppressed on it").isEmpty();
    }

    @Test
    void a_source_held_as_admitted_is_returned_to_the_next_call_without_running_the_attempt() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> {
            attempts.incrementAndGet();
            return "built";
        });
        holder.holdAdmitted("admitted, then the attempt failed");

        // When
        String returned = supplier.get();

        // Then
        assertThat(returned).as("what the call returned").isEqualTo("admitted, then the attempt failed");
        assertThat(attempts).as("attempts that ran").hasValue(0);
    }

    @Test
    void an_admitted_source_known_to_be_stopped_throws_the_stopped_failure_for_every_later_call_and_from_end() {
        // Given
        IllegalStateException stopped = new IllegalStateException("expected, closed for good");
        RabbitMqBuildHolder<String> stoppingHolder = new RabbitMqBuildHolder<>(SOURCE_NAME, source -> source.equals("dead") ? stopped : null);
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = stoppingHolder.supplier(() -> {
            attempts.incrementAndGet();
            return "dead";
        });
        supplier.get();

        // When
        Throwable fromCall = catchThrowable(supplier::get);
        Throwable third = catchThrowable(supplier::get);
        Throwable fromEnd = catchThrowable(() -> stoppingHolder.end(() -> null));

        // Then
        assertThat(fromCall).as("second call").isSameAs(stopped);
        assertThat(third).as("third call").isSameAs(stopped);
        assertThat(fromEnd).as("end").isSameAs(stopped);
        assertThat(stoppingHolder.retryWhileNotTerminal().test(stopped)).as("retry the stopped failure").isFalse();
        assertThat(attempts).as("attempts that ran").hasValue(1);
    }

    @Test
    void a_second_call_waits_for_the_attempt_in_flight_and_then_gets_its_source() throws Exception {
        // Given
        CountDownLatch insideAttempt = new CountDownLatch(1);
        CountDownLatch releaseAttempt = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> supplier = holder.supplier(() -> {
            attempts.incrementAndGet();
            insideAttempt.countDown();
            awaitLatch(releaseAttempt);
            return "built";
        });
        Future<String> first = executor.submit(supplier::get);
        assertThat(insideAttempt.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the first call is inside its attempt").isTrue();
        Thread[] secondThread = new Thread[1];
        Future<String> second = executor.submit(() -> {
            secondThread[0] = Thread.currentThread();
            return supplier.get();
        });
        await().atMost(TIMEOUT).until(() -> secondThread[0] != null && secondThread[0].getState() == Thread.State.WAITING);

        // When
        assertThat(attempts).as("attempts running while the second call waits").hasValue(1);
        releaseAttempt.countDown();

        // Then
        assertThat(first.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("first call").isEqualTo("built");
        assertThat(second.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("second call").isEqualTo("built");
        assertThat(attempts).as("attempts that ran").hasValue(1);
    }

    @Test
    void end_waits_for_an_attempt_in_flight_and_returns_the_source_that_attempt_admitted() throws Exception {
        // Given
        CountDownLatch insideAttempt = new CountDownLatch(1);
        CountDownLatch releaseAttempt = new CountDownLatch(1);
        Supplier<String> supplier = holder.supplier(() -> {
            insideAttempt.countDown();
            awaitLatch(releaseAttempt);
            return "built by the call in flight";
        });
        Future<String> inFlight = executor.submit(supplier::get);
        assertThat(insideAttempt.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the call is inside its attempt").isTrue();
        Thread[] endThread = new Thread[1];
        Future<String> end = executor.submit(() -> {
            endThread[0] = Thread.currentThread();
            return holder.end(() -> "the retry strategy returned while a call was still in flight");
        });
        await().atMost(TIMEOUT).until(() -> endThread[0] != null && endThread[0].getState() == Thread.State.WAITING);

        // When
        assertThat(end.isDone()).as("end returned while the attempt was in flight").isFalse();
        releaseAttempt.countDown();

        // Then
        assertThat(end.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("what end returned").isEqualTo("built by the call in flight");
        assertThat(inFlight.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("what the call in flight returned").isEqualTo("built by the call in flight");
    }

    @Test
    void a_null_attempt_a_null_source_name_and_a_null_stopped_failure_are_refused() {
        // Given / When / Then
        assertThat(catchThrowable(() -> holder.supplier(null))).as("null attempt").isInstanceOf(NullPointerException.class);
        assertThat(catchThrowable(() -> new RabbitMqBuildHolder<String>(null, source -> null))).as("null name").isInstanceOf(NullPointerException.class);
        assertThat(catchThrowable(() -> new RabbitMqBuildHolder<String>(SOURCE_NAME, null))).as("null stopped failure").isInstanceOf(NullPointerException.class);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                throw new AssertionError("the latch was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> RuntimeException sneaky(Throwable failure) throws T {
        throw (T) failure;
    }
}
