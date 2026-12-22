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

package org.occurrent.subscription.mongodb.blocking.changestream.internal;

import com.mongodb.client.ChangeStreamIterable;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.Model;
import org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.PresentAtSubscribe;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.notMadeOnceStopped;

// The attempt of a subscribe for the present tests whether the question for it was cancelled just before it asks
// MongoDB. A cancel closes cursors after it published itself, and a close waits for the server, so the question must
// read as cancelled from the moment the cancel is published, not once the close has returned. Nothing lets a test stop
// a subscribing thread between that test and its ask, so this reads the question in the state a cancel is in between
// its publish and its close. A shutdown publishes every cancel through the same method
@DisplayName("ChangeStreamSubscriptions the question for the present of a paused subscribe once a cancel is published")
class ChangeStreamSubscriptionsCancelPublishedBeforeCloseTest {

    @Test
    void a_published_cancel_makes_the_attempt_of_a_paused_subscribe_ask_mongodb_nothing_before_the_close_ran() throws Exception {
        // Given
        AtomicInteger commands = new AtomicInteger();
        ChangeStreamSubscriptions subscriptions = subscribedPausedWithItsAttemptMade(commands);
        int commandsOfTheSubscribe = commands.get();

        // When
        publishTheCancelOf("id", subscriptions);
        Supplier<Document> attempt = notMadeOnceStopped(() -> {
            commands.incrementAndGet();
            return new Document();
        }, presentOf("id", subscriptions)::isCancelled);
        Throwable throwable = catchThrowable(attempt::get);

        // Then
        assertThat(throwable).isInstanceOf(AttemptNotMade.class);
        assertThat(commands).hasValue(commandsOfTheSubscribe);
    }

    private static ChangeStreamSubscriptions subscribedPausedWithItsAttemptMade(AtomicInteger commands) {
        ChangeStreamSubscriptions subscriptions = new ChangeStreamSubscriptions(new Object(), new AnsweringModel(commands), ChangeStreamSubscriptionsCancelPublishedBeforeCloseTest.class,
                LoggerFactory.getLogger(ChangeStreamSubscriptionsCancelPublishedBeforeCloseTest.class), TimeRepresentation.RFC_3339_STRING, RetryStrategy.none(), false, null, null, false);
        subscriptions.subscribe("id", List::of, StartAt.now(), __ -> {
        }, true);
        assertThat(commands).hasValue(1);
        return subscriptions;
    }

    private static final class AnsweringModel implements Model {
        private final AtomicInteger commands;

        private AnsweringModel(AtomicInteger commands) {
            this.commands = commands;
        }

        @Override
        public ChangeStreamIterable<Document> watch(List<Bson> pipeline) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Document runCommand(Document command) {
            commands.incrementAndGet();
            return new Document("operationTime", new BsonTimestamp(1, 1));
        }

        @Override
        public void execute(Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean executorIsShutDown() {
            return false;
        }

        @Override
        public void shutdownExecutor() {
        }

        @Override
        public Subscription subscription(String subscriptionId, CountDownLatch started, Supplier<RuntimeException> startFailure) {
            return null;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
        }
    }

    // The run is private to ChangeStreamSubscriptions, and so is what holds it
    private static PresentAtSubscribe presentOf(String subscriptionId, ChangeStreamSubscriptions subscriptions) throws Exception {
        Object run = runOf(subscriptionId, subscriptions);
        Field present = run.getClass().getDeclaredField("presentAtSubscribe");
        present.setAccessible(true);
        return (PresentAtSubscribe) present.get(run);
    }

    private static void publishTheCancelOf(String subscriptionId, ChangeStreamSubscriptions subscriptions) throws Exception {
        Object run = runOf(subscriptionId, subscriptions);
        Method publishCancel = run.getClass().getDeclaredMethod("publishCancel", String.class);
        publishCancel.setAccessible(true);
        publishCancel.invoke(run, subscriptionId);
    }

    private static Object runOf(String subscriptionId, ChangeStreamSubscriptions subscriptions) throws Exception {
        Field heldField = ChangeStreamSubscriptions.class.getDeclaredField("held");
        heldField.setAccessible(true);
        Object held = ((Map<?, ?>) heldField.get(subscriptions)).get(subscriptionId);
        Method run = held.getClass().getDeclaredMethod("run");
        run.setAccessible(true);
        return run.invoke(held);
    }
}
