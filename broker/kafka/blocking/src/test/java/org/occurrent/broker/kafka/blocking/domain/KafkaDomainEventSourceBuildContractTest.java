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

package org.occurrent.broker.kafka.blocking.domain;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.occurrent.broker.kafka.blocking.AbstractKafkaSourceBuildContract;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract;

/**
 * The build contract of {@link KafkaDomainEventSource} on a {@code DomainEventFeed} that catches up from an in-memory
 * event store, against a real broker.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class KafkaDomainEventSourceBuildContractTest extends AbstractKafkaSourceBuildContract {

    @Override
    protected KafkaSourceContract.Owner newOwner() {
        return new KafkaDomainEventSourceContractOwner();
    }
}
