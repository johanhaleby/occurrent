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

package org.occurrent.subscription.mongodb.spring.reactor;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel.Run;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A run that a pause, a cancel or a shutdown took off its subscription reads as closed to a wrapper before the model
 * closes it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoRunDetachTest {

    @Test
    void a_run_the_model_detached_reads_as_closed_before_it_is_closed() {
        // Given
        Run run = new Run();

        // When
        run.detach();

        // Then
        assertThat(run.isOpen()).as("whether a detached run that is not closed yet is open").isFalse();
    }

    @Test
    void a_run_that_is_neither_detached_nor_closed_reads_as_open() {
        // Given
        Run run = new Run();

        // When
        boolean open = run.isOpen();

        // Then
        assertThat(open).as("whether a run that is neither detached nor closed is open").isTrue();
    }
}
