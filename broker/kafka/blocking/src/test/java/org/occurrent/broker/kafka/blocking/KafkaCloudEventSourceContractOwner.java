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

package org.occurrent.broker.kafka.blocking;

import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Built;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Owner;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Spec;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@link KafkaCloudEventSource} fed by a {@link PushSubscriptionModel} that a {@link CatchupThenPushSubscriptionModel}
 * catches up from an in-memory event store.
 */
public final class KafkaCloudEventSourceContractOwner implements Owner {

    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing());
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, null);
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final List<AutoCloseable> built = new CopyOnWriteArrayList<>();
    private Subscription subscription;

    @Override
    public synchronized void startCatchUp() {
        if (subscription == null) {
            subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), cloudEvent -> handled.add(cloudEvent.getId()));
        }
    }

    @Override
    public void catchUpAndWait() {
        startCatchUp();
        assertThat(subscription.waitUntilStarted(KafkaSourceContract.TIMEOUT)).as("the catch-up reached the live feed").isTrue();
    }

    @Override
    public void readyAndCatchUp() {
        liveFeed.liveFeedReady();
        catchUpAndWait();
    }

    @Override
    public FirstReadLatchReader reader() {
        return reader;
    }

    @Override
    public List<String> handled() {
        return handled;
    }

    @Override
    public boolean isLiveFeedReady() {
        return liveFeed.isLiveFeedReady();
    }

    @Override
    public Built build(Spec spec) {
        KafkaCloudEventSource.Builder builder = KafkaCloudEventSource.builder(spec.consumerConfig(), liveFeed)
                .bindings(spec.topics().stream().map(KafkaDestination::of).collect(Collectors.toSet()))
                .pollTimeout(spec.pollTimeout())
                .closeTimeout(spec.closeTimeout());
        if (spec.loopThreadFactory() != null) {
            builder.loopThreadFactory(spec.loopThreadFactory());
        }
        if (spec.parkingTopic() != null) {
            builder.onDeliveryFailure(DeliveryFailurePolicy.PARK).parkingDestination(KafkaDestination.of(spec.parkingTopic()));
        }
        KafkaCloudEventSource source = builder.build();
        built.add(source);
        return new Built() {
            @Override
            public void close() {
                source.close();
            }

            @Override
            public KafkaAdmissionGate admission() {
                return admissionOf(source);
            }
        };
    }

    @Override
    public String sourceType() {
        return "KafkaCloudEventSource";
    }

    @Override
    public Class<?> sourceClass() {
        return KafkaCloudEventSource.class;
    }

    @Override
    public void shutdown() {
        for (AutoCloseable source : built) {
            try {
                source.close();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
        model.shutdown();
    }

    private static KafkaAdmissionGate admissionOf(KafkaCloudEventSource source) {
        try {
            Field field = KafkaCloudEventSource.class.getDeclaredField("admission");
            field.setAccessible(true);
            return (KafkaAdmissionGate) field.get(source);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
