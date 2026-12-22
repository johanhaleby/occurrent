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
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.PresentAtSubscribe;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.notMadeOnceStopped;

@DisplayName("ChangeStreamSubscriptions PresentAtSubscribe askedOnce")
class ChangeStreamSubscriptionsPresentAtSubscribeTest {

    @Test
    void a_subscribe_at_a_fixed_position_that_is_stopped_before_its_ping_ends_as_a_cancel_without_throwing() {
        // Given
        AtomicInteger pings = new AtomicInteger();
        List<RuntimeException> failures = new ArrayList<>();
        PresentAtSubscribe present = new PresentAtSubscribe(StartAt.now(), LoggerFactory.getLogger(getClass()), (askedAt, cancelled) -> {
        }, true);

        // When
        Throwable throwable = catchThrowable(() -> present.askedOnce(() -> notMadeOnceStopped(() -> {
            pings.incrementAndGet();
            return null;
        }, () -> true).get(), failures::add));

        // Then
        assertThat(throwable).isNull();
        assertThat(pings).hasValue(0);
        assertThat(failures).isEmpty();
        assertThat(present.isCancelled()).isTrue();
    }

    @Test
    void a_subscribe_at_a_fixed_position_whose_ping_fails_still_throws_to_the_caller() {
        // Given
        List<RuntimeException> failures = new ArrayList<>();
        PresentAtSubscribe present = new PresentAtSubscribe(StartAt.now(), LoggerFactory.getLogger(getClass()), (askedAt, cancelled) -> {
        }, true);

        // When
        Throwable throwable = catchThrowable(() -> present.askedOnce(() -> notMadeOnceStopped(() -> {
            throw new IllegalStateException("ping failed");
        }, () -> false).get(), failures::add));

        // Then
        assertThat(throwable).isInstanceOf(IllegalStateException.class).hasMessage("ping failed");
        assertThat(failures).isEmpty();
        assertThat(present.isCancelled()).isTrue();
    }
}
