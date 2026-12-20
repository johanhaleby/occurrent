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

package org.occurrent.eventstore.api.blocking.internal;

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayName("CompleteHistoryRead")
class CompleteHistoryReadTest {

    private final CompleteHistoryRead completeHistoryRead = new CompleteHistoryRead();
    private final List<Boolean> markedWhenClosed = new ArrayList<>();

    @Nested
    @DisplayName("when building the returned stream fails after the read returned a stream")
    class WhenBuildingTheReturnedStreamFails {

        @Test
        void closes_source_stream_under_the_mark_and_rethrows_the_original_failure_when_spliterator_of_source_throws() {
            // Given
            Stream<CloudEvent> consumedSource = Stream.<CloudEvent>empty().onClose(recordMarkWhenClosed());
            consumedSource.forEach(event -> {
            });

            // When
            Throwable failure = catchThrowable(() -> completeHistoryRead.around(() -> consumedSource));

            // Then
            assertThat(failure).isInstanceOf(IllegalStateException.class).hasNoSuppressedExceptions();
            assertThat(markedWhenClosed).containsExactly(true);
            assertThat(completeHistoryRead.isActive()).isFalse();
        }

        @Test
        void closes_source_stream_under_the_mark_and_rethrows_the_original_failure_when_characteristics_of_source_spliterator_throw() {
            // Given
            IllegalArgumentException characteristicsFailure = new IllegalArgumentException("characteristics");
            Stream<CloudEvent> source = StreamSupport.stream(new CharacteristicsThrowing(characteristicsFailure), false)
                    .onClose(recordMarkWhenClosed());

            // When
            Throwable failure = catchThrowable(() -> completeHistoryRead.around(() -> source));

            // Then
            assertThat(failure).isSameAs(characteristicsFailure).hasNoSuppressedExceptions();
            assertThat(markedWhenClosed).containsExactly(true);
            assertThat(completeHistoryRead.isActive()).isFalse();
        }

        @Test
        void rethrows_the_original_failure_with_the_close_failure_suppressed_when_closing_the_source_stream_also_fails() {
            // Given
            IllegalArgumentException characteristicsFailure = new IllegalArgumentException("characteristics");
            IllegalStateException closeFailure = new IllegalStateException("close");
            Stream<CloudEvent> source = StreamSupport.stream(new CharacteristicsThrowing(characteristicsFailure), false)
                    .onClose(() -> {
                        markedWhenClosed.add(completeHistoryRead.isActive());
                        throw closeFailure;
                    });

            // When
            Throwable failure = catchThrowable(() -> completeHistoryRead.around(() -> source));

            // Then
            assertThat(failure).isSameAs(characteristicsFailure);
            assertThat(failure.getSuppressed()).containsExactly(closeFailure);
            assertThat(markedWhenClosed).containsExactly(true);
            assertThat(completeHistoryRead.isActive()).isFalse();
        }

        @Test
        void rethrows_the_original_failure_without_suppressing_it_when_closing_the_source_stream_throws_the_same_instance() {
            // Given
            IllegalArgumentException sharedFailure = new IllegalArgumentException("shared");
            Stream<CloudEvent> source = StreamSupport.stream(new CharacteristicsThrowing(sharedFailure), false)
                    .onClose(() -> {
                        markedWhenClosed.add(completeHistoryRead.isActive());
                        throw sharedFailure;
                    });

            // When
            Throwable failure = catchThrowable(() -> completeHistoryRead.around(() -> source));

            // Then
            assertThat(failure).isSameAs(sharedFailure).hasNoSuppressedExceptions();
            assertThat(markedWhenClosed).containsExactly(true);
            assertThat(completeHistoryRead.isActive()).isFalse();
        }
    }

    @Test
    void closes_source_stream_under_the_mark_when_the_returned_stream_is_closed() {
        // Given
        Stream<CloudEvent> source = Stream.<CloudEvent>empty().onClose(recordMarkWhenClosed());
        Stream<CloudEvent> returned = completeHistoryRead.around(() -> source);
        assertThat(markedWhenClosed).isEmpty();

        // When
        returned.close();

        // Then
        assertThat(markedWhenClosed).containsExactly(true);
        assertThat(completeHistoryRead.isActive()).isFalse();
    }

    private Runnable recordMarkWhenClosed() {
        return () -> markedWhenClosed.add(completeHistoryRead.isActive());
    }

    // Building a stream from a spliterator reads its characteristics once, so it only throws from the second read
    private static final class CharacteristicsThrowing extends Spliterators.AbstractSpliterator<CloudEvent> {
        private final RuntimeException failure;
        private int reads;

        private CharacteristicsThrowing(RuntimeException failure) {
            super(0, 0);
            this.failure = failure;
        }

        @Override
        public boolean tryAdvance(Consumer<? super CloudEvent> action) {
            return false;
        }

        @Override
        public int characteristics() {
            if (reads++ > 0) {
                throw failure;
            }
            return 0;
        }
    }
}
