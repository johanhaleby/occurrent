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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.mongodb.deployment.internal.MongoDeployment;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which transactions read every collection, and through a mongos every shard, at one point in time, so a store can ask
 * the events of an append condition in the append's own transaction. That takes read concern snapshot, the primary to
 * read from and, through a mongos only, write concern majority, since snapshot holds there only for a transaction that
 * commits with it. A transaction with no read concern of its own runs at the server's default and doesn't.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DcbTokenProvenanceReadsAtOnePointInTimeTest {

    private static final Map<String, ReadConcern> READ_CONCERNS = new LinkedHashMap<>();
    private static final Map<String, ReadPreference> READ_PREFERENCES = new LinkedHashMap<>();
    private static final Map<String, WriteConcern> WRITE_CONCERNS = new LinkedHashMap<>();

    static {
        READ_CONCERNS.put("read concern snapshot", ReadConcern.SNAPSHOT);
        READ_CONCERNS.put("read concern majority", ReadConcern.MAJORITY);
        READ_CONCERNS.put("read concern local", ReadConcern.LOCAL);
        READ_CONCERNS.put("the default read concern", ReadConcern.DEFAULT);
        READ_CONCERNS.put("no read concern", null);
        READ_PREFERENCES.put("no read preference", null);
        READ_PREFERENCES.put("read preference primary", ReadPreference.primary());
        READ_PREFERENCES.put("read preference secondary", ReadPreference.secondary());
        READ_PREFERENCES.put("read preference primaryPreferred", ReadPreference.primaryPreferred());
        WRITE_CONCERNS.put("write concern majority", WriteConcern.MAJORITY);
        WRITE_CONCERNS.put("write concern one", WriteConcern.W1);
        WRITE_CONCERNS.put("write concern three", new WriteConcern(3));
        WRITE_CONCERNS.put("no write concern", null);
    }

    private record Combination(String readConcern, String readPreference, String writeConcern, MongoDeployment deployment) {
        TransactionOptions options() {
            TransactionOptions.Builder builder = TransactionOptions.builder();
            if (READ_CONCERNS.get(readConcern) != null) {
                builder.readConcern(READ_CONCERNS.get(readConcern));
            }
            if (READ_PREFERENCES.get(readPreference) != null) {
                builder.readPreference(READ_PREFERENCES.get(readPreference));
            }
            if (WRITE_CONCERNS.get(writeConcern) != null) {
                builder.writeConcern(WRITE_CONCERNS.get(writeConcern));
            }
            return builder.build();
        }

        // What the transaction has to be for the events to be asked in it, spelled out and not derived from the options
        boolean qualifies() {
            boolean snapshot = readConcern.equals("read concern snapshot");
            boolean primary = readPreference.equals("no read preference") || readPreference.equals("read preference primary");
            boolean commitsWithMajority = writeConcern.equals("write concern majority");
            return snapshot && primary && (deployment != MongoDeployment.MONGOS || commitsWithMajority);
        }

        @Override
        public String toString() {
            return readConcern + ", " + readPreference + ", " + writeConcern + " on " + deployment;
        }
    }

    static Stream<Combination> everyCombination() {
        return READ_CONCERNS.keySet().stream().flatMap(readConcern ->
                READ_PREFERENCES.keySet().stream().flatMap(readPreference ->
                        WRITE_CONCERNS.keySet().stream().flatMap(writeConcern ->
                                Stream.of(MongoDeployment.values()).map(deployment -> new Combination(readConcern, readPreference, writeConcern, deployment)))));
    }

    @Test
    void the_deployments_the_table_covers_are_every_deployment_there_is() {
        assertThat(MongoDeployment.values()).as("a deployment the table doesn't cover would go unchecked").containsExactlyInAnyOrder(MongoDeployment.REPLICA_SET, MongoDeployment.MONGOS, MongoDeployment.OTHER);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("everyCombination")
    void reads_at_one_point_in_time_exactly_when_the_transaction_reads_a_snapshot_from_the_primary_and_through_a_mongos_commits_with_majority(Combination combination) {
        boolean readsAtOnePointInTime = DcbTokenProvenance.readsAtOnePointInTime(combination.options(), combination.deployment());

        assertThat(readsAtOnePointInTime).as("whether the transaction reads at one point in time").isEqualTo(combination.qualifies());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("everyCombination")
    void accepts_a_readable_transaction_exactly_when_it_reads_at_one_point_in_time(Combination combination) {
        if (combination.qualifies()) {
            assertThatCode(() -> DcbTokenProvenance.requireReadableTransaction(combination.options(), combination.deployment()))
                    .as("a transaction that reads at one point in time is readable")
                    .doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> DcbTokenProvenance.requireReadableTransaction(combination.options(), combination.deployment()))
                    .as("a transaction that doesn't read at one point in time is not readable")
                    .isExactlyInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void reads_at_one_point_in_time_with_read_concern_snapshot_on_the_primary_and_write_concern_majority_through_a_mongos() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();

        assertThat(DcbTokenProvenance.readsAtOnePointInTime(options, MongoDeployment.MONGOS)).as("the options the store tells a caller to start the transaction with").isTrue();
    }

    @Test
    void does_not_read_at_one_point_in_time_with_the_default_read_concern_though_it_is_set_explicitly() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.DEFAULT).writeConcern(WriteConcern.MAJORITY).build();

        assertThat(DcbTokenProvenance.readsAtOnePointInTime(options, MongoDeployment.REPLICA_SET)).as("the server default can be any level, so the transaction can read each statement at its own point in time").isFalse();
    }

    @Test
    void does_not_read_at_one_point_in_time_with_read_concern_snapshot_and_write_concern_one_through_a_mongos() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.W1).build();

        assertThat(DcbTokenProvenance.readsAtOnePointInTime(options, MongoDeployment.MONGOS)).as("snapshot holds through a mongos only for a transaction that commits with majority").isFalse();
        assertThat(DcbTokenProvenance.readsAtOnePointInTime(options, MongoDeployment.REPLICA_SET)).as("a replica set needs no write concern majority for it").isTrue();
    }

    @Test
    void does_not_read_at_one_point_in_time_with_read_concern_snapshot_from_a_secondary() {
        TransactionOptions options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).readPreference(ReadPreference.secondary()).build();

        assertThat(DcbTokenProvenance.readsAtOnePointInTime(options, MongoDeployment.MONGOS)).as("a transaction that reads from a secondary doesn't see its own writes").isFalse();
    }
}
