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

package org.occurrent.testsupport.mongodb;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.ContainerLaunchException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.testsupport.mongodb.LaggingSecondaryReplicaSet.portWasTaken;

/**
 * Covers how a failed member start is told apart from one that lost its port, without a Docker daemon.
 */
@DisplayName("Lagging secondary replica set")
@DisplayNameGeneration(ReplaceUnderscores.class)
class LaggingSecondaryReplicaSetTest {

    private static final String MONGOD_BIND_FAILURE = """
            {"t":{"$date":"2026-05-01T10:00:00.000+00:00"},"s":"E","c":"CONTROL","msg":"Failed to set up listener","attr":{"error":{"code":9001,"codeName":"SocketException","errmsg":"Address already in use"}}}
            """;

    @Test
    void a_member_whose_container_exited_with_the_net_error_code_lost_its_port_even_without_logs() {
        assertThat(portWasTaken(exitedWithCode(48), "")).isTrue();
    }

    @Test
    void a_member_whose_mongod_logged_a_bind_failure_lost_its_port() {
        assertThat(portWasTaken(exitedWithCode(1), MONGOD_BIND_FAILURE)).isTrue();
    }

    @Test
    void a_missing_log_does_not_hide_the_exit_code() {
        assertThat(portWasTaken(exitedWithCode(48), null)).isTrue();
    }

    @Test
    void a_docker_host_port_binding_failure_lost_its_port() {
        ContainerLaunchException bindFailure = new ContainerLaunchException("Container startup failed for image mongo:8.0",
                new IllegalStateException("driver failed programming external connectivity: listen tcp4 0.0.0.0:40000: bind: address already in use"));

        assertThat(portWasTaken(bindFailure, "")).isTrue();
    }

    @Test
    void a_failure_that_is_not_about_the_port_is_not_retried() {
        ContainerLaunchException pullFailure = new ContainerLaunchException("Container startup failed for image mongo:8.0",
                new IllegalStateException("Could not pull image: manifest for mongo:8.0 not found"));

        assertThat(portWasTaken(pullFailure, "")).isFalse();
    }

    @Test
    void another_exit_code_without_a_bind_failure_in_the_logs_is_not_retried() {
        assertThat(portWasTaken(exitedWithCode(14), "Waiting for connections never logged")).isFalse();
    }

    private static ContainerLaunchException exitedWithCode(int code) {
        ContainerLaunchException timeout = new ContainerLaunchException("Timed out waiting for log output matching '.*Waiting for connections.*'");
        ContainerLaunchException waitFailed = new ContainerLaunchException("Wait strategy failed. Container exited with code " + code, timeout);
        return new ContainerLaunchException("Container startup failed for image mongo:8.0", waitFailed);
    }
}
