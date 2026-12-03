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

package org.occurrent.mongodb.deployment.internal;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoSocketReadTimeoutException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoTransientFailureTest {

    private static final ServerAddress ADDRESS = new ServerAddress();

    @Test
    void a_command_failure_with_a_code_that_passes_on_its_own_is_transient() {
        // 133 is FailedToSatisfyReadPreference, 63 StaleShardVersion, 150 StaleEpoch and 13388 StaleConfig
        for (int code : new int[]{133, 63, 150, 13388}) {
            assertThat(MongoTransientFailure.isTransient(new MongoCommandException(commandFailure(code), ADDRESS)))
                    .as("error code %d", code)
                    .isTrue();
        }
    }

    @Test
    void a_command_failure_with_a_code_the_driver_retries_a_read_on_is_transient() {
        for (int code : new int[]{6, 7, 89, 91, 134, 189, 262, 9001, 10107, 11600, 11602, 13435, 13436}) {
            assertThat(MongoTransientFailure.isTransient(new MongoCommandException(commandFailure(code), ADDRESS)))
                    .as("error code %d", code)
                    .isTrue();
        }
    }

    @Test
    void a_command_failure_with_a_permanent_code_is_not_transient() {
        // 13 is Unauthorized, 18 AuthenticationFailed and 286 ChangeStreamHistoryLost
        for (int code : new int[]{2, 13, 18, 286}) {
            assertThat(MongoTransientFailure.isTransient(new MongoCommandException(commandFailure(code), ADDRESS)))
                    .as("error code %d", code)
                    .isFalse();
        }
    }

    @Test
    void a_command_failure_with_a_code_that_passes_on_its_own_is_transient_when_it_is_the_cause_of_a_wrapper() {
        RuntimeException wrapper = new IllegalStateException("outer", new RuntimeException("translated", new MongoCommandException(commandFailure(133), ADDRESS)));

        assertThat(MongoTransientFailure.isTransient(wrapper)).isTrue();
    }

    @Test
    void a_permanent_command_failure_is_not_transient_when_it_is_the_cause_of_a_wrapper() {
        RuntimeException wrapper = new RuntimeException("translated", new MongoCommandException(commandFailure(13), ADDRESS));

        assertThat(MongoTransientFailure.isTransient(wrapper)).isFalse();
    }

    @Test
    void a_plain_runtime_exception_is_not_transient() {
        assertThat(MongoTransientFailure.isTransient(new RuntimeException("boom", new IllegalArgumentException("root")))).isFalse();
    }

    @Test
    void a_server_selection_timeout_that_names_a_failed_connection_is_transient() {
        // The shape of a timeout while the server is unreachable. The same failure passes once the server is back
        MongoTimeoutException timeout = new MongoTimeoutException("Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. "
                + "Client view of cluster state is {type=UNKNOWN, servers=[{address=localhost:27017, type=UNKNOWN, state=CONNECTING, "
                + "exception={com.mongodb.MongoSocketOpenException: Exception opening socket}, caused by {java.net.ConnectException: Connection refused}}]");

        assertThat(MongoTransientFailure.isTransient(timeout)).isTrue();
    }

    @Test
    void a_server_selection_timeout_whose_connection_the_server_ended_during_a_tls_handshake_is_transient() {
        // Captured from a client with tls=true against a server without TLS. The message cannot tell that from a server
        // that restarts mid-handshake, so it stays transient and the retry strategy's own limit ends it
        MongoTimeoutException timeout = new MongoTimeoutException("Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. "
                + "Client view of cluster state is {type=UNKNOWN, servers=[{address=localhost:37121, type=UNKNOWN, state=CONNECTING, "
                + "exception={com.mongodb.MongoSocketWriteException: Exception sending message}, caused by {javax.net.ssl.SSLHandshakeException: Remote host terminated the handshake}, "
                + "caused by {java.io.EOFException: SSL peer shut down incorrectly}}]");

        assertThat(MongoTransientFailure.isTransient(timeout)).isTrue();
    }

    @Test
    void a_socket_open_failure_is_transient() {
        assertThat(MongoTransientFailure.isTransient(new MongoSocketOpenException("open", ADDRESS, new IOException("refused")))).isTrue();
    }

    @Test
    void a_failed_authentication_is_not_transient() {
        // Captured from a client with the wrong password. The driver throws it at once and it is not a timeout, so no
        // marker is involved: neither it nor its cause, error 18, is on the list
        MongoCredential credential = MongoCredential.createCredential("root", "admin", "secret".toCharArray());
        MongoSecurityException failure = new MongoSecurityException(credential, "Exception authenticating " + credential,
                new MongoCommandException(commandFailure(18), ADDRESS));

        assertThat(MongoTransientFailure.isTransient(failure)).isFalse();
    }

    @Test
    void a_server_selection_timeout_that_names_a_security_failure_is_not_transient() {
        // Wrong credentials are the same on every attempt, even when the driver reports them inside a timeout
        MongoTimeoutException timeout = serverSelectionTimeoutWith("exception={com.mongodb.MongoSecurityException: Exception authenticating MongoCredential{mechanism=SCRAM-SHA-256, userName='root'}}");

        assertThat(MongoTransientFailure.isTransient(timeout)).isFalse();
    }

    @Test
    void a_server_selection_timeout_that_names_an_untrusted_certificate_is_not_transient() {
        // A certificate the client does not trust is the same on every attempt
        MongoTimeoutException pkix = serverSelectionTimeoutWith("exception={com.mongodb.MongoSocketWriteException: Exception sending message}, caused by {javax.net.ssl.SSLHandshakeException: PKIX path building failed}");
        MongoTimeoutException noPath = serverSelectionTimeoutWith("exception={com.mongodb.MongoSocketWriteException: Exception sending message}, caused by {sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target}");

        assertThat(MongoTransientFailure.isTransient(pkix)).as("PKIX path").isFalse();
        assertThat(MongoTransientFailure.isTransient(noPath)).as("unable to find valid certification path").isFalse();
    }

    @Test
    void a_server_selection_timeout_that_names_a_certificate_for_another_host_is_not_transient() {
        // A certificate that names another host is the same on every attempt
        MongoTimeoutException peerUnverified = serverSelectionTimeoutWith("exception={com.mongodb.MongoSocketOpenException: Exception opening socket}, caused by {javax.net.ssl.SSLPeerUnverifiedException: Certificate does not match}");
        MongoTimeoutException noSubjectAlternative = serverSelectionTimeoutWith("exception={com.mongodb.MongoSocketWriteException: Exception sending message}, caused by {javax.net.ssl.SSLHandshakeException: No subject alternative DNS name matching localhost found.}");

        assertThat(MongoTransientFailure.isTransient(peerUnverified)).as("SSLPeerUnverifiedException").isFalse();
        assertThat(MongoTransientFailure.isTransient(noSubjectAlternative)).as("No subject alternative").isFalse();
    }

    @Test
    void a_permanent_server_selection_timeout_is_not_transient_when_it_is_the_cause_of_a_wrapper() {
        RuntimeException wrapper = new RuntimeException("translated", serverSelectionTimeoutWith("caused by {javax.net.ssl.SSLHandshakeException: PKIX path building failed}"));

        assertThat(MongoTransientFailure.isTransient(wrapper)).isFalse();
    }

    @Test
    void a_permanent_server_selection_timeout_is_not_transient_even_when_a_transient_failure_sits_above_it() {
        MongoSocketOpenException transientAbove = new MongoSocketOpenException("open", ADDRESS, serverSelectionTimeoutWith("caused by {javax.net.ssl.SSLHandshakeException: PKIX path building failed}"));

        assertThat(MongoTransientFailure.isTransient(transientAbove)).isFalse();
    }

    @Test
    void an_operation_timeout_is_not_transient() {
        // It extends MongoTimeoutException, which on its own is transient
        assertThat(MongoTransientFailure.isTransient(new MongoOperationTimeoutException("Operation exceeded the timeout limit"))).isFalse();
    }

    @Test
    void an_operation_timeout_is_not_transient_when_it_is_the_cause_of_a_wrapper() {
        RuntimeException wrapper = new RuntimeException("translated", new MongoOperationTimeoutException("Operation exceeded the timeout limit"));

        assertThat(MongoTransientFailure.isTransient(wrapper)).isFalse();
    }

    @Test
    void an_operation_timeout_caused_by_a_socket_read_timeout_is_not_transient() {
        // A socket read timeout is transient on its own, but not when the timeoutMS ran out while waiting for it
        MongoSocketReadTimeoutException socketTimeout = new MongoSocketReadTimeoutException("Timeout while receiving message", ADDRESS, new IOException("Read timed out"));
        assertThat(MongoTransientFailure.isTransient(socketTimeout)).as("the socket read timeout alone").isTrue();

        assertThat(MongoTransientFailure.isTransient(new MongoOperationTimeoutException("Operation exceeded the timeout limit", socketTimeout))).isFalse();
    }

    @Test
    void an_operation_timeout_is_transient_when_the_operation_timeout_counts() {
        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(new MongoOperationTimeoutException("Operation exceeded the timeout limit"))).isTrue();
    }

    @Test
    void an_operation_timeout_is_transient_when_the_operation_timeout_counts_and_it_is_the_cause_of_a_wrapper() {
        RuntimeException wrapper = new RuntimeException("translated", new MongoOperationTimeoutException("Operation exceeded the timeout limit"));

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(wrapper)).isTrue();
    }

    @Test
    void an_operation_timeout_caused_by_a_socket_read_timeout_is_transient_when_the_operation_timeout_counts() {
        MongoSocketReadTimeoutException socketTimeout = new MongoSocketReadTimeoutException("Timeout while receiving message", ADDRESS, new IOException("Read timed out"));

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(new MongoOperationTimeoutException("Operation exceeded the timeout limit", socketTimeout))).isTrue();
    }

    @Test
    void a_server_selection_operation_timeout_is_transient_when_the_operation_timeout_counts() {
        // With timeoutMS set on the client the driver throws this for a server selection timeout, with the message of a plain one
        MongoOperationTimeoutException timeout = new MongoOperationTimeoutException("Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. "
                + "Client view of cluster state is {type=UNKNOWN, servers=[{address=localhost:27017, type=UNKNOWN, state=CONNECTING, "
                + "exception={com.mongodb.MongoSocketOpenException: Exception opening socket}, caused by {java.net.ConnectException: Connection refused}}]");

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(timeout)).isTrue();
        assertThat(MongoTransientFailure.isTransient(timeout)).as("isTransient").isFalse();
    }

    @Test
    void an_operation_timeout_that_names_a_security_failure_is_not_transient_when_the_operation_timeout_counts() {
        // Wrong credentials fail every attempt, whichever of the two timeout types names them
        MongoOperationTimeoutException timeout = operationTimeoutWith("exception={com.mongodb.MongoSecurityException: Exception authenticating MongoCredential{mechanism=SCRAM-SHA-256, userName='root'}}");

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(timeout)).isFalse();
    }

    @Test
    void an_operation_timeout_that_names_an_untrusted_certificate_is_not_transient_when_the_operation_timeout_counts() {
        // A certificate the client does not trust is the same on every attempt
        MongoOperationTimeoutException timeout = operationTimeoutWith("exception={com.mongodb.MongoSocketWriteException: Exception sending message}, caused by {javax.net.ssl.SSLHandshakeException: PKIX path building failed}");

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(timeout)).isFalse();
    }

    @Test
    void an_operation_timeout_that_names_a_certificate_for_another_host_is_not_transient_when_the_operation_timeout_counts() {
        MongoOperationTimeoutException timeout = operationTimeoutWith("exception={com.mongodb.MongoSocketOpenException: Exception opening socket}, caused by {javax.net.ssl.SSLPeerUnverifiedException: Certificate does not match}");

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(timeout)).isFalse();
    }

    @Test
    void a_permanent_operation_timeout_is_not_transient_when_the_operation_timeout_counts_and_it_is_the_cause_of_a_wrapper() {
        RuntimeException wrapper = new RuntimeException("translated", operationTimeoutWith("caused by {javax.net.ssl.SSLHandshakeException: PKIX path building failed}"));

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(wrapper)).isFalse();
    }

    @Test
    void an_operation_timeout_above_a_permanent_server_selection_timeout_is_not_transient_when_the_operation_timeout_counts() {
        MongoOperationTimeoutException above = new MongoOperationTimeoutException("Operation exceeded the timeout limit",
                serverSelectionTimeoutWith("caused by {javax.net.ssl.SSLHandshakeException: PKIX path building failed}"));

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(above)).isFalse();
    }

    @Test
    void everything_but_an_operation_timeout_is_judged_the_same_when_the_operation_timeout_counts() {
        MongoCommandException passesOnItsOwn = new MongoCommandException(commandFailure(133), ADDRESS);
        MongoCommandException permanent = new MongoCommandException(commandFailure(13), ADDRESS);
        MongoTimeoutException serverSelection = serverSelectionTimeoutWith("exception={com.mongodb.MongoSocketOpenException: Exception opening socket}, caused by {java.net.ConnectException: Connection refused}");

        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(passesOnItsOwn)).as("a code that passes on its own").isTrue();
        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(permanent)).as("a permanent code").isFalse();
        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(serverSelection)).as("a server selection timeout").isTrue();
        assertThat(MongoTransientFailure.isTransientIncludingOperationTimeout(new RuntimeException("boom", new IllegalArgumentException("root")))).as("a plain exception").isFalse();
    }

    @Test
    void a_failure_that_is_its_own_cause_ends_the_walk() {
        RuntimeException selfCausing = new RuntimeException("loop") {
            @Override
            public synchronized Throwable getCause() {
                return this;
            }
        };

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertThat(MongoTransientFailure.isTransient(selfCausing)).isFalse());
    }

    @Test
    void a_cause_chain_that_loops_back_to_an_earlier_failure_ends_the_walk() {
        RuntimeException[] second = new RuntimeException[1];
        RuntimeException first = new RuntimeException("first") {
            @Override
            public synchronized Throwable getCause() {
                return second[0];
            }
        };
        second[0] = new RuntimeException("second") {
            @Override
            public synchronized Throwable getCause() {
                return first;
            }
        };

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertThat(MongoTransientFailure.isTransient(first)).isFalse());
    }

    private static MongoTimeoutException serverSelectionTimeoutWith(String serverDescription) {
        return new MongoTimeoutException("Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. "
                + "Client view of cluster state is {type=UNKNOWN, servers=[{address=localhost:27017, type=UNKNOWN, state=CONNECTING, " + serverDescription + "}]");
    }

    private static MongoOperationTimeoutException operationTimeoutWith(String serverDescription) {
        return new MongoOperationTimeoutException("Timed out while waiting for a server that matches ReadPreferenceServerSelector{readPreference=primary}. "
                + "Client view of cluster state is {type=UNKNOWN, servers=[{address=localhost:27017, type=UNKNOWN, state=CONNECTING, " + serverDescription + "}]");
    }

    private static BsonDocument commandFailure(int code) {
        return new BsonDocument("ok", new BsonInt32(0))
                .append("code", new BsonInt32(code))
                .append("errmsg", new BsonString("command failed with code " + code));
    }
}
