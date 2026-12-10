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

package org.occurrent.eventstore.mongodb.dcb.internal;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.mongodb.deployment.internal.MongoDeployment;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which transactions a DCB read may read in, whatever the store that reads. A read in a caller's transaction reads the
 * markers, the counter and the events in it, so through a mongos every shard has to be read at one point in time, which
 * only read concern snapshot with write concern majority gives. A replica set needs read concern snapshot too, so every statement of
 * the transaction reads the same snapshot, but not write concern majority.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DcbTokenProvenanceReadableTransactionTest {

    private static final TransactionOptions DEFAULTS = TransactionOptions.builder().build();
    private static final TransactionOptions SNAPSHOT_AND_MAJORITY = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();

    @Test
    void refuses_the_default_transaction_options_through_a_mongos() {
        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(DEFAULTS, MongoDeployment.MONGOS))
                .as("Without read concern snapshot each shard is read at its own point in time")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read concern snapshot")
                .hasMessageContaining("the server default");
    }

    @Test
    void refuses_read_concern_majority_through_a_mongos() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.MAJORITY).writeConcern(WriteConcern.MAJORITY).build();

        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(options, MongoDeployment.MONGOS))
                .as("Majority doesn't read every shard at one point in time, whatever the write concern")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read concern snapshot")
                .hasMessageContaining("majority");
    }

    @Test
    void refuses_read_concern_snapshot_without_write_concern_majority_through_a_mongos() {
        TransactionOptions withoutWriteConcern = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).build();
        TransactionOptions withWriteConcernOne = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.W1).build();

        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(withoutWriteConcern, MongoDeployment.MONGOS))
                .as("Snapshot holds only for a transaction that commits with write concern majority, and none is set")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("write concern majority");
        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(withWriteConcernOne, MongoDeployment.MONGOS))
                .as("Snapshot holds only for a transaction that commits with write concern majority, and this one commits with w:1")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("write concern majority");
    }

    @Test
    void accepts_read_concern_snapshot_with_write_concern_majority_through_a_mongos() {
        assertThatCode(() -> DcbTokenProvenance.requireReadableTransaction(SNAPSHOT_AND_MAJORITY, MongoDeployment.MONGOS))
                .as("Snapshot with majority reads every shard at one point in time")
                .doesNotThrowAnyException();
    }

    @Test
    void refuses_a_secondary_read_preference_through_a_mongos_even_with_snapshot_and_majority() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).readPreference(ReadPreference.secondary()).build();

        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(options, MongoDeployment.MONGOS))
                .as("A transaction that reads from a secondary doesn't see its own writes")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("primary");
    }

    @Test
    void refuses_the_default_transaction_options_on_a_replica_set() {
        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(DEFAULTS, MongoDeployment.REPLICA_SET))
                .as("Without read concern snapshot the markers, the counter and the events are not read at one point in time on a replica set either")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read concern snapshot")
                .hasMessageContaining("the server default")
                .hasMessageEndingWith("Start the transaction with TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build()");
    }

    @Test
    void refuses_read_concern_majority_on_a_replica_set() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.MAJORITY).build();

        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(options, MongoDeployment.REPLICA_SET))
                .as("Majority and local read each statement of the transaction at its own point in time")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read concern snapshot")
                .hasMessageContaining("majority");
    }

    @Test
    void accepts_read_concern_snapshot_without_write_concern_majority_on_a_replica_set() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).build();

        assertThatCode(() -> DcbTokenProvenance.requireReadableTransaction(options, MongoDeployment.REPLICA_SET))
                .as("A replica set needs read concern snapshot but not write concern majority")
                .doesNotThrowAnyException();
    }

    @Test
    void accepts_snapshot_and_majority_on_a_replica_set() {
        assertThatCode(() -> DcbTokenProvenance.requireReadableTransaction(SNAPSHOT_AND_MAJORITY, MongoDeployment.REPLICA_SET))
                .as("The options the refusal tells the caller to start the transaction with are accepted")
                .doesNotThrowAnyException();
    }

    @Test
    void accepts_the_primary_read_preference_with_snapshot_on_a_replica_set() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).readPreference(ReadPreference.primary()).build();

        assertThatCode(() -> DcbTokenProvenance.requireReadableTransaction(options, MongoDeployment.REPLICA_SET))
                .as("Primary is what a transaction reads from unless it says otherwise")
                .doesNotThrowAnyException();
    }

    @Test
    void refuses_a_secondary_read_preference_with_snapshot_on_a_replica_set() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).readPreference(ReadPreference.secondary()).build();

        assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(options, MongoDeployment.REPLICA_SET))
                .as("A transaction that reads from a secondary doesn't see its own writes")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("primary");
    }
}
