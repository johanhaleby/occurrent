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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import com.mongodb.MongoCommandException;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.bson.BsonDocument;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Records the change streams a MongoDB client opens and the commands the server refused, so a test can see how often a
 * subscription model opens a change stream and where the server answered with an error. Register it on the client the
 * subscription model uses.
 */
final class CommandLog implements CommandListener {

    private final List<BsonDocument> changeStreamStages = new CopyOnWriteArrayList<>();
    private final List<String> refusals = new CopyOnWriteArrayList<>();

    @Override
    public void commandStarted(CommandStartedEvent event) {
        BsonDocument command = event.getCommand();
        if (event.getCommandName().equals("aggregate") && command.get("pipeline") != null && !command.getArray("pipeline").isEmpty()
                && command.getArray("pipeline").getFirst().isDocument() && command.getArray("pipeline").getFirst().asDocument().containsKey("$changeStream")) {
            changeStreamStages.add(command.getArray("pipeline").getFirst().asDocument().getDocument("$changeStream").clone());
        }
    }

    @Override
    public void commandFailed(CommandFailedEvent event) {
        String code = event.getThrowable() instanceof MongoCommandException e ? " error " + e.getErrorCode() : " " + event.getThrowable();
        refusals.add(event.getCommandName() + code);
    }

    /**
     * @return The {@code $changeStream} stage of every aggregate that opened a change stream, in the order they were sent. One the server refused is among them.
     */
    List<BsonDocument> changeStreamsOpened() {
        return List.copyOf(changeStreamStages);
    }

    /**
     * @return Every command the server failed, as the command name and the error code, in the order they failed. Shows whether error 280 came with the aggregate that opens the stream or with a getMore.
     */
    List<String> refusals() {
        return List.copyOf(refusals);
    }
}
