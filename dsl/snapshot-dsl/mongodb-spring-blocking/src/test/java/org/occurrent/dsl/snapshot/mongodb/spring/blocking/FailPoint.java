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

package org.occurrent.dsl.snapshot.mongodb.spring.blocking;

import com.mongodb.client.MongoClient;
import org.bson.Document;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;

/**
 * MongoDB's {@code failCommand} fail point, which makes the server fail a named command on purpose. It needs a server
 * started with {@code enableTestCommands}, which {@link #container()} gives.
 */
final class FailPoint {
    static final String ALWAYS_ON = "alwaysOn";

    private FailPoint() {
    }

    /** A single-node replica set that accepts {@code configureFailPoint} */
    static MongoDBContainer container() {
        return ReplicaSetReadyMongoDBContainer.withDefaultVersion().withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    }

    /** The mode that fails the first {@code times} calls */
    static Document times(int times) {
        return new Document("times", times);
    }

    /** Fails {@code command} with {@code errorCode} while {@code mode} lasts */
    static void failing(MongoClient client, String command, Object mode, int errorCode) {
        configure(client, mode, new Document("failCommands", List.of(command)).append("errorCode", errorCode));
    }

    /** Closes the connection {@code command} arrives on, which the driver sees as a lost connection, while {@code mode} lasts */
    static void closingTheConnectionOf(MongoClient client, String command, Object mode) {
        configure(client, mode, new Document("failCommands", List.of(command)).append("closeConnection", true));
    }

    /** Holds {@code command} for {@code blockTimeMillis} before the server answers it, while {@code mode} lasts */
    static void blocking(MongoClient client, String command, Object mode, int blockTimeMillis) {
        configure(client, mode, new Document("failCommands", List.of(command)).append("blockConnection", true).append("blockTimeMS", blockTimeMillis));
    }

    /** Applies {@code command} and then answers it with a write concern error of code {@code errorCode}, while {@code mode} lasts */
    static void answeringWithAWriteConcernError(MongoClient client, String command, Object mode, int errorCode) {
        configure(client, mode, new Document("failCommands", List.of(command)).append("writeConcernError", new Document("code", errorCode).append("errmsg", "failed on purpose")));
    }

    static void off(MongoClient client) {
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
    }

    private static void configure(MongoClient client, Object mode, Document data) {
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", mode).append("data", data));
    }
}
