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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

@DisplayName("CatchupThenPushSubscriptionModelStoppedReplayDoesNotShareItsModelWithAnotherSubscription")
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelStoppedReplayDoesNotShareItsModelWithAnotherSubscriptionTest {

    @Test
    void throws_IllegalArgumentException_when_another_id_subscribes_while_a_stopped_replay_waits_for_its_relaunch() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, new InMemoryCheckpointStorage());

        CountDownLatch folding = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        AtomicBoolean folded = new AtomicBoolean(false);
        model.subscribe("stopped", null, StartAt.subscriptionModelDefault(), ce -> {
            if (folded.compareAndSet(false, true)) {
                folding.countDown();
                awaitLatch(releaseFold);
            }
        });
        assertThat(folding.await(2, SECONDS)).isTrue();
        model.stop();
        releaseFold.countDown();
        // The id stays catching up until the stopped replay has unwound
        await().atMost(Duration.ofSeconds(2)).until(() -> !model.isCatchingUp("stopped"));

        // When
        Throwable thrown = catchThrowable(() -> model.subscribe("other", null, StartAt.subscriptionModelDefault(), ce -> {
        }));

        // Then
        assertThat(thrown)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("already feeds subscription 'stopped', so 'other' was refused");
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(2, SECONDS)) {
                throw new IllegalStateException("latch was not released within 2 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static CloudEvent cloudEvent(String id, String type) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType(type)
                .build();
    }
}
