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

package org.occurrent.eventstore.mongodb.spring.reactor;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.dcb.DcbStreamIdGenerator;
import org.occurrent.eventstore.api.dcb.PartitionedDcbStreamIdGenerator;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;

import java.lang.reflect.Proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayNameGeneration(ReplaceUnderscores.class)
class EventStoreConfigDcbCollectionBaseNameTest {

    private static final TransactionalOperator TRANSACTIONS = TransactionalOperator.create(neverStartedTransactions());
    private static final DcbStreamIdGenerator STREAM_IDS = new PartitionedDcbStreamIdGenerator();

    @Test
    void takes_the_event_collection_name_as_the_dcb_collection_base_name_by_default() {
        assertThat(builder().build().dcbCollectionBaseName).isEqualTo("events");
    }

    @Test
    void keeps_the_dcb_collection_base_name_it_was_given() {
        assertThat(builder().dcbCollectionBaseName("orders").build().dcbCollectionBaseName).isEqualTo("orders");
    }

    @Test
    void does_not_change_the_event_collection_name_when_it_is_given_a_dcb_collection_base_name() {
        assertThat(builder().dcbCollectionBaseName("orders").build().eventStoreCollectionName).isEqualTo("events");
    }

    @Test
    void two_configs_that_differ_only_in_the_dcb_collection_base_name_are_not_equal() {
        EventStoreConfig first = builder().dcbCollectionBaseName("orders").build();
        EventStoreConfig second = builder().dcbCollectionBaseName("invoices").build();

        assertThat(first).isNotEqualTo(second);
    }

    @Test
    void a_config_with_a_dcb_collection_base_name_differs_from_one_that_defaults_it() {
        assertThat(builder().dcbCollectionBaseName("orders").build()).isNotEqualTo(builder().build());
    }

    @Test
    void two_configs_with_the_same_dcb_collection_base_name_are_equal_and_have_the_same_hash_code() {
        EventStoreConfig first = builder().dcbCollectionBaseName("orders").build();
        EventStoreConfig second = builder().dcbCollectionBaseName("orders").build();

        assertThat(first).isEqualTo(second);
        assertThat(first.hashCode()).isEqualTo(second.hashCode());
    }

    @Test
    void two_configs_that_differ_only_in_the_dcb_collection_base_name_have_different_to_strings() {
        String first = builder().dcbCollectionBaseName("orders").build().toString();
        String second = builder().dcbCollectionBaseName("invoices").build().toString();

        assertThat(first).contains("orders").isNotEqualTo(second);
        assertThat(second).contains("invoices");
    }

    @Test
    void rejects_a_null_dcb_collection_base_name() {
        assertThatThrownBy(() -> builder().dcbCollectionBaseName(null))
                .isExactlyInstanceOf(NullPointerException.class)
                .hasMessage("DCB collection base name cannot be null");
    }

    private static EventStoreConfig.Builder builder() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(TRANSACTIONS)
                .dcbStreamIdGenerator(STREAM_IDS)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING);
    }

    private static ReactiveTransactionManager neverStartedTransactions() {
        return (ReactiveTransactionManager) Proxy.newProxyInstance(ReactiveTransactionManager.class.getClassLoader(), new Class<?>[]{ReactiveTransactionManager.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "NeverStartedTransactions";
                    default -> throw new UnsupportedOperationException("The config tests never start a transaction");
                });
    }
}
