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

package org.occurrent.subscription.internal;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;

import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class NewerCheckpointRefusalTest {

    private static final String SUBSCRIPTION_ID = "sub";
    private static final CheckpointWriteCondition ATTEMPTED = CheckpointWriteCondition.notOlderThan(5);

    @Nested
    class Refuses {

        @ParameterizedTest
        @ValueSource(longs = {6L, Long.MAX_VALUE})
        void a_refusal_of_the_attempted_save_by_a_newer_stored_version(long storedVersion) {
            // Given
            Throwable error = refusal(SUBSCRIPTION_ID, OptionalLong.of(storedVersion), ATTEMPTED);

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ATTEMPTED);

            // Then
            assertThat(refuses).isTrue();
        }

        @ParameterizedTest
        @ValueSource(longs = {5L, 4L, 0L})
        void not_a_refusal_by_a_stored_version_the_attempted_save_allows(long storedVersion) {
            // Given
            Throwable error = refusal(SUBSCRIPTION_ID, OptionalLong.of(storedVersion), ATTEMPTED);

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ATTEMPTED);

            // Then
            assertThat(refuses).isFalse();
        }

        @Test
        void not_a_refusal_with_no_stored_version() {
            // Given
            Throwable error = refusal(SUBSCRIPTION_ID, OptionalLong.empty(), ATTEMPTED);

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ATTEMPTED);

            // Then
            assertThat(refuses).isFalse();
        }

        @Test
        void not_a_refusal_of_another_subscription_id() {
            // Given
            Throwable error = refusal("another", OptionalLong.of(6), ATTEMPTED);

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ATTEMPTED);

            // Then
            assertThat(refuses).isFalse();
        }

        @Test
        void not_a_refusal_of_a_condition_other_than_the_attempted_one() {
            // Given
            Throwable error = refusal(SUBSCRIPTION_ID, OptionalLong.of(9), CheckpointWriteCondition.notOlderThan(7));

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ATTEMPTED);

            // Then
            assertThat(refuses).isFalse();
        }

        @Test
        void not_a_refusal_of_a_save_attempted_under_any() {
            // Given
            CheckpointWriteCondition any = CheckpointWriteCondition.any();
            Throwable error = refusal(SUBSCRIPTION_ID, OptionalLong.of(6), any);

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, any);

            // Then
            assertThat(refuses).isFalse();
        }

        @Test
        void not_a_refusal_of_a_save_attempted_under_if_absent() {
            // Given
            CheckpointWriteCondition ifAbsent = CheckpointWriteCondition.ifAbsent();
            Throwable error = refusal(SUBSCRIPTION_ID, OptionalLong.of(6), ifAbsent);

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ifAbsent);

            // Then
            assertThat(refuses).isFalse();
        }

        @Test
        void not_an_error_of_another_type() {
            // Given
            Throwable error = new IllegalStateException("Condition was NotOlderThan[writeVersion=5] but stored version was 6");

            // When
            boolean refuses = NewerCheckpointRefusal.refuses(error, SUBSCRIPTION_ID, ATTEMPTED);

            // Then
            assertThat(refuses).isFalse();
        }
    }

    @Nested
    class IsIn {

        @Test
        void finds_a_refusal_raised_as_the_cause_of_another_error() {
            // Given
            NewerCheckpointRefusal refusal = NewerCheckpointRefusal.of(refusal(SUBSCRIPTION_ID, OptionalLong.of(6), ATTEMPTED));
            Throwable error = new RuntimeException("delivery failed", refusal);

            // When
            boolean found = NewerCheckpointRefusal.isIn(error);

            // Then
            assertThat(found).isTrue();
        }

        @Test
        void does_not_find_one_in_the_refusal_a_storage_raised_unmapped() {
            // Given
            Throwable error = new RuntimeException("handler failed", refusal(SUBSCRIPTION_ID, OptionalLong.of(6), ATTEMPTED));

            // When
            boolean found = NewerCheckpointRefusal.isIn(error);

            // Then
            assertThat(found).isFalse();
        }
    }

    private static CheckpointWriteConditionNotFulfilledException refusal(String subscriptionId, OptionalLong storedVersion, CheckpointWriteCondition condition) {
        return new CheckpointWriteConditionNotFulfilledException(subscriptionId, storedVersion, condition);
    }
}
