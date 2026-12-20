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

package org.occurrent.subscription.mongodb.blocking.changestream.internal;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.retry.internal.RetryExecution;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.notMadeOnceStopped;

@DisplayName("ChangeStreamSubscriptions notMadeOnceStopped")
class ChangeStreamSubscriptionsNotMadeOnceStoppedTest {

    @Test
    void does_not_make_the_first_attempt_when_stopped_before_it() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> attempt = notMadeOnceStopped(() -> {
            attempts.incrementAndGet();
            return "pinged";
        }, () -> true);

        // When
        Throwable throwable = catchThrowable(attempt::get);

        // Then
        assertThat(throwable).isInstanceOf(AttemptNotMade.class);
        assertThat(attempts).hasValue(0);
    }

    @Test
    void makes_the_attempt_and_returns_its_result_when_not_stopped() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> attempt = notMadeOnceStopped(() -> {
            attempts.incrementAndGet();
            return "pinged";
        }, () -> false);

        // When
        String result = attempt.get();

        // Then
        assertThat(result).isEqualTo("pinged");
        assertThat(attempts).hasValue(1);
    }

    @Test
    void does_not_make_a_later_attempt_when_stopped_after_an_earlier_one() {
        // Given
        AtomicBoolean stopped = new AtomicBoolean(false);
        AtomicInteger attempts = new AtomicInteger();
        Supplier<String> attempt = notMadeOnceStopped(() -> {
            attempts.incrementAndGet();
            return "pinged";
        }, stopped::get);
        attempt.get();

        // When
        stopped.set(true);
        Throwable throwable = catchThrowable(attempt::get);

        // Then
        assertThat(throwable).isInstanceOf(AttemptNotMade.class);
        assertThat(attempts).hasValue(1);
    }

    @Test
    void a_retry_stopped_before_its_first_attempt_makes_no_attempt_and_reports_no_error() {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        List<Throwable> reportedErrors = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.fixed(1).maxAttempts(3).onError((Throwable t) -> reportedErrors.add(t));
        Supplier<String> attempt = RetryExecution.executeWithRetry(notMadeOnceStopped(() -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("ping failed");
        }, () -> true), throwable -> false, retryStrategy);

        // When
        assertThatThrownBy(attempt::get).isInstanceOf(AttemptNotMade.class);

        // Then
        assertThat(attempts).hasValue(0);
        assertThat(reportedErrors).isEmpty();
    }
}
