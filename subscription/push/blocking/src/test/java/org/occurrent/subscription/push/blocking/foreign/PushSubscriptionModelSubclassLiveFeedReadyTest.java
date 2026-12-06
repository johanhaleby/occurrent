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

package org.occurrent.subscription.push.blocking.foreign;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A feeder that extends {@link PushSubscriptionModel} from another package cannot replace the fence a catch-up waits
 * on, so its {@code liveFeedReady()} call is the one the catch-up waits for and the one that is refused after the read.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class PushSubscriptionModelSubclassLiveFeedReadyTest {

    private final FeederModel feeder = new FeederModel();
    private final InMemoryEventStore store = new InMemoryEventStore(feeder::accept);
    private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feeder, new InMemoryCheckpointStorage());

    @AfterEach
    void shutDown() {
        model.shutdown();
    }

    @Test
    void a_subclass_behind_a_catch_up_model_opens_the_fence_the_catch_up_waits_on_and_is_refused_after_the_read() throws InterruptedException {
        // Given
        store.write("stream", List.of(event("E")));
        feeder.liveFeedReady();
        model.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> {
        });
        assertThat(reader.firstRead.await(10, SECONDS)).as("catch-up read the store").isTrue();

        // When
        // Then
        assertThatThrownBy(feeder::liveFeedReady).as("second liveFeedReady() on the subclass").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void the_methods_that_connect_a_feeder_to_the_fence_a_catch_up_waits_on_are_final() throws NoSuchMethodException {
        // Given
        Method liveFeedFence = PushSubscriptionModel.class.getDeclaredMethod("liveFeedFence");
        Method liveFeedReady = PushSubscriptionModel.class.getDeclaredMethod("liveFeedReady");
        Method isLiveFeedReady = PushSubscriptionModel.class.getDeclaredMethod("isLiveFeedReady");
        Method catchupIsLiveFeedReady = CatchupThenPushSubscriptionModel.class.getDeclaredMethod("isLiveFeedReady");

        // When
        // Then
        assertThat(Modifier.isFinal(liveFeedFence.getModifiers())).as("PushSubscriptionModel.liveFeedFence() final").isTrue();
        assertThat(Modifier.isFinal(liveFeedReady.getModifiers())).as("PushSubscriptionModel.liveFeedReady() final").isTrue();
        assertThat(Modifier.isFinal(isLiveFeedReady.getModifiers())).as("PushSubscriptionModel.isLiveFeedReady() final").isTrue();
        assertThat(Modifier.isFinal(catchupIsLiveFeedReady.getModifiers())).as("CatchupThenPushSubscriptionModel.isLiveFeedReady() final").isTrue();
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    private static final class FeederModel extends PushSubscriptionModel {
    }

    private static final class FirstReadLatchReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        final CountDownLatch firstRead = new CountDownLatch(1);

        FirstReadLatchReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            firstRead.countDown();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            firstRead.countDown();
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
