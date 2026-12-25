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

package org.occurrent.subscription.api.blocking.internal;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("StartRefusalListeners")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StartRefusalListenersTest {

    private final StartRefusalListener first = new Plain();
    private final StartRefusalListener second = new Plain();
    private final StartRefusalListener third = new Plain();

    @Nested
    @DisplayName("when adding a listener")
    class When_adding_a_listener {

        @Test
        void one_that_is_told_first_goes_before_the_listeners_added_earlier_and_the_others_keep_their_order() {
            // Given
            List<StartRefusalListener> listeners = new ArrayList<>();
            StartRefusalListener toldFirst = new PlainToldFirst();

            // When
            StartRefusalListeners.add(listeners, first);
            StartRefusalListeners.add(listeners, second);
            StartRefusalListeners.add(listeners, toldFirst);
            StartRefusalListeners.add(listeners, third);

            // Then
            assertThat(listeners).containsExactly(toldFirst, first, second, third);
        }

        @Test
        void listeners_that_are_told_first_keep_the_order_they_were_added_in_among_themselves() {
            // Given
            List<StartRefusalListener> listeners = new ArrayList<>();
            StartRefusalListener toldFirst1 = new PlainToldFirst();
            StartRefusalListener toldFirst2 = new PlainToldFirst();

            // When
            StartRefusalListeners.add(listeners, first);
            StartRefusalListeners.add(listeners, toldFirst1);
            StartRefusalListeners.add(listeners, toldFirst2);

            // Then
            assertThat(listeners).containsExactly(toldFirst1, toldFirst2, first);
        }
    }

    @Nested
    @DisplayName("when telling each listener")
    class When_telling_each_listener {

        private final List<StartRefusalListener> told = new ArrayList<>();
        private final List<Throwable> failures = new ArrayList<>();

        @Test
        void a_listener_that_throws_a_RuntimeException_is_reported_and_neither_stops_the_others_nor_reaches_the_caller() {
            // Given
            RuntimeException failure = new IllegalStateException("first listener");

            // When
            Throwable thrown = catchThrowable(() -> tellEachThrowing(Map.of(first, failure)));

            // Then
            assertAll(
                    () -> assertThat(thrown).isNull(),
                    () -> assertThat(told).containsExactly(first, second, third),
                    () -> assertThat(failures).containsExactly(failure));
        }

        @Test
        void throws_Error_the_first_one_thrown_after_every_listener_has_been_told() {
            // Given
            Error firstError = new AssertionError("first listener");
            Error laterError = new AssertionError("second listener");

            // When
            Throwable thrown = catchThrowable(() -> tellEachThrowing(Map.of(first, firstError, second, laterError)));

            // Then
            assertAll(
                    () -> assertThat(thrown).isSameAs(firstError),
                    () -> assertThat(told).containsExactly(first, second, third),
                    () -> assertThat(failures).containsExactly(firstError, laterError));
        }

        private void tellEachThrowing(Map<StartRefusalListener, Throwable> throwing) {
            StartRefusalListeners.tellEach(List.of(first, second, third), listener -> {
                told.add(listener);
                Throwable failure = throwing.get(listener);
                if (failure instanceof Error error) {
                    throw error;
                } else if (failure instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
            }, failures::add);
        }
    }

    private static class Plain implements StartRefusalListener {
        @Override
        public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
        }

        @Override
        public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
        }

        @Override
        public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
        }

        @Override
        public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
        }
    }

    private static final class PlainToldFirst extends Plain implements StartRefusalListeners.ToldFirst {
    }
}
