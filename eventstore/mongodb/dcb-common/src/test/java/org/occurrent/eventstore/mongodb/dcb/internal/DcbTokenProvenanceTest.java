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
import com.mongodb.session.ClientSession;
import com.mongodb.session.ServerSession;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.occurrent.mongodb.deployment.internal.MongoDeployment.MONGOS;
import static org.occurrent.mongodb.deployment.internal.MongoDeployment.REPLICA_SET;

class DcbTokenProvenanceTest {
    private final DcbConsistencyToken token = DcbConsistencyToken.of(DcbCriteria.all(), 1);
    private final DcbEventStream stream = new DcbEventStream(List.of(), 1, token);

    @Test
    void a_token_is_usable_only_in_the_transaction_that_read_it() {
        AtomicLong transactionNumber = new AtomicLong(3L);
        ClientSession session = session(transactionNumber);
        var generation = DcbTokenProvenance.Generation.of(session);
        var stamped = DcbTokenProvenance.stamped(stream, generation, DcbTokenProvenance.Generation.of(session));

        assertThatCode(() -> DcbTokenProvenance.requireUsable(stamped.consistencyToken(), generation))
                .doesNotThrowAnyException();
        assertThatIllegalStateException().isThrownBy(() -> DcbTokenProvenance.requireUsable(stamped.consistencyToken(), null));

        // Another client session can reuse the same server session id and transaction number.
        ClientSession differentSession = session(transactionNumber);
        assertThatIllegalStateException().isThrownBy(() -> DcbTokenProvenance.requireUsable(
                stamped.consistencyToken(), DcbTokenProvenance.Generation.of(differentSession)));

        transactionNumber.incrementAndGet();
        var next = DcbTokenProvenance.Generation.of(session);
        assertThatIllegalStateException().isThrownBy(() -> DcbTokenProvenance.requireUsable(stamped.consistencyToken(), next));
        assertThatIllegalStateException().isThrownBy(() -> DcbTokenProvenance.stamped(stream, generation, next));
    }

    @Test
    void a_replay_without_a_decision_snapshot_cannot_supply_a_token_for_an_append() {
        assertThatIllegalStateException().isThrownBy(() -> DcbTokenProvenance.requireUsable(
                DcbTokenProvenance.replayOnly(stream).consistencyToken(), null));
        assertThatCode(() -> DcbTokenProvenance.requireUsable(token, null)).doesNotThrowAnyException();
    }

    @Test
    void the_transaction_needs_a_primary_snapshot_and_mongos_also_needs_a_majority_commit() {
        var snapshot = DcbTokenProvenance.snapshotReadOptions();
        assertThat(DcbTokenProvenance.readsAtOnePointInTime(snapshot, MONGOS)).isTrue();
        assertThat(DcbTokenProvenance.readsAtOnePointInTime(
                TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).readPreference(ReadPreference.secondary()).build(),
                REPLICA_SET)).isFalse();
        assertThat(DcbTokenProvenance.readsAtOnePointInTime(
                TransactionOptions.builder().readConcern(ReadConcern.MAJORITY).build(), REPLICA_SET)).isFalse();
        assertThat(DcbTokenProvenance.readsAtOnePointInTime(
                TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.W1).build(),
                MONGOS)).isFalse();
    }

    private static ClientSession session(AtomicLong transactionNumber) {
        ServerSession serverSession = (ServerSession) Proxy.newProxyInstance(
                ServerSession.class.getClassLoader(), new Class<?>[]{ServerSession.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getIdentifier" -> new BsonDocument("id", new BsonInt32(1));
                    case "getTransactionNumber" -> transactionNumber.get();
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        return (ClientSession) Proxy.newProxyInstance(ClientSession.class.getClassLoader(),
                new Class<?>[]{ClientSession.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getServerSession")) {
                        return serverSession;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
