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
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class KafkaBuildTeardownTest {

    private static final Duration LONG_TIMEOUT = Duration.ofHours(1);

    @AfterEach
    void clearTheInterruptFlag() {
        Thread.interrupted();
    }

    @Test
    void a_close_that_returns_adds_nothing_to_the_failure() {
        // Given
        Throwable primary = new IllegalStateException("refused");

        // When
        KafkaBuildTeardown.closeSuppressing(primary, () -> {
        });

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").isEmpty();
    }

    @Test
    void a_close_that_throws_is_added_to_the_failure_as_suppressed() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        RuntimeException closeFailure = new RuntimeException("close failed");

        // When
        KafkaBuildTeardown.closeSuppressing(primary, () -> {
            throw closeFailure;
        });

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").containsExactly(closeFailure);
    }

    @Test
    void a_close_that_throws_an_error_is_added_to_the_failure_as_suppressed_and_nothing_escapes() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        Error closeFailure = new AssertionError("close failed hard");

        // When
        KafkaBuildTeardown.closeSuppressing(primary, () -> {
            throw closeFailure;
        });

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").containsExactly(closeFailure);
    }

    @Test
    void a_close_that_throws_the_failure_itself_does_not_make_the_failure_suppress_itself() {
        // Given
        RuntimeException primary = new RuntimeException("the failure the build was failing with");

        // When
        KafkaBuildTeardown.closeSuppressing(primary, () -> {
            throw primary;
        });

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").isEmpty();
    }

    @Test
    void close_failures_are_suppressed_in_the_order_the_closes_ran() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        RuntimeException consumerFailure = new RuntimeException("consumer close failed");
        Error producerFailure = new AssertionError("producer close failed");

        // When
        KafkaBuildTeardown.closeSuppressing(primary, () -> {
            throw consumerFailure;
        });
        KafkaBuildTeardown.closeSuppressing(primary, () -> {
            throw producerFailure;
        });

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure, in order").containsExactly(consumerFailure, producerFailure);
    }

    @Test
    void a_reported_close_that_returned_adds_nothing_to_the_failure() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        CompletableFuture<Optional<Throwable>> report = CompletableFuture.completedFuture(Optional.empty());

        // When
        KafkaBuildTeardown.awaitConsumerClose(primary, report, LONG_TIMEOUT, "loop-1");

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").isEmpty();
        assertThat(Thread.currentThread().isInterrupted()).as("the calling thread is interrupted").isFalse();
    }

    @Test
    void a_reported_close_failure_is_added_to_the_failure_as_suppressed() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        RuntimeException closeFailure = new RuntimeException("close failed");
        CompletableFuture<Optional<Throwable>> report = CompletableFuture.completedFuture(Optional.of(closeFailure));

        // When
        KafkaBuildTeardown.awaitConsumerClose(primary, report, LONG_TIMEOUT, "loop-1");

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").containsExactly(closeFailure);
    }

    @Test
    void a_close_that_is_not_reported_within_closeTimeout_adds_a_note_that_names_the_thread_that_holds_the_consumer() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        CompletableFuture<Optional<Throwable>> neverReported = new CompletableFuture<>();
        Duration closeTimeout = Duration.ofMillis(5);

        // When
        KafkaBuildTeardown.awaitConsumerClose(primary, neverReported, closeTimeout, "loop-1");

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").singleElement().satisfies(note -> {
            assertThat(note).isExactlyInstanceOf(IllegalStateException.class);
            assertThat(note).hasMessage("The consumer close was not reported within closeTimeout (" + closeTimeout + "), thread \"loop-1\" holds the consumer.");
        });
        assertThat(Thread.currentThread().isInterrupted()).as("the calling thread is interrupted").isFalse();
    }

    @Test
    void a_wait_that_is_interrupted_adds_a_note_that_the_close_was_not_waited_for_and_sets_the_interrupt_flag_again() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        CompletableFuture<Optional<Throwable>> neverReported = new CompletableFuture<>();
        Thread.currentThread().interrupt();

        // When
        KafkaBuildTeardown.awaitConsumerClose(primary, neverReported, LONG_TIMEOUT, "loop-1");

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").singleElement().satisfies(note -> {
            assertThat(note).isExactlyInstanceOf(IllegalStateException.class);
            assertThat(note).hasMessage("The build was interrupted while it waited for thread \"loop-1\" to close the consumer, so the close was not waited for.");
            assertThat(note).hasCauseInstanceOf(InterruptedException.class);
        });
        assertThat(Thread.currentThread().isInterrupted()).as("the calling thread is interrupted").isTrue();
    }

    @Test
    void a_report_that_itself_failed_is_added_to_the_failure_and_nothing_escapes() {
        // Given
        Throwable primary = new IllegalStateException("refused");
        CompletableFuture<Optional<Throwable>> report = new CompletableFuture<>();
        RuntimeException reportFailure = new RuntimeException("the report failed");
        report.completeExceptionally(reportFailure);

        // When
        KafkaBuildTeardown.awaitConsumerClose(primary, report, LONG_TIMEOUT, "loop-1");

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").singleElement().satisfies(suppressed -> {
            assertThat(suppressed).isInstanceOf(ExecutionException.class);
            assertThat(suppressed).hasCause(reportFailure);
        });
    }

    @Test
    void a_reported_close_failure_that_is_the_failure_itself_does_not_make_the_failure_suppress_itself() {
        // Given
        RuntimeException primary = new RuntimeException("the failure the build was failing with");
        CompletableFuture<Optional<Throwable>> report = CompletableFuture.completedFuture(Optional.of(primary));

        // When
        KafkaBuildTeardown.awaitConsumerClose(primary, report, LONG_TIMEOUT, "loop-1");

        // Then
        assertThat(primary.getSuppressed()).as("suppressed on the failure").isEmpty();
    }
}
