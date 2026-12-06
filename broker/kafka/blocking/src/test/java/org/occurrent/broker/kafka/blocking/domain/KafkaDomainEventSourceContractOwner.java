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

package org.occurrent.broker.kafka.blocking.domain;

import io.cloudevents.CloudEvent;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.kafka.blocking.FirstReadLatchReader;
import org.occurrent.broker.kafka.blocking.KafkaDestination;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Built;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Owner;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Spec;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@link KafkaDomainEventSource} fed by a {@link DomainEventFeed} that catches up from an in-memory event store.
 */
public final class KafkaDomainEventSourceContractOwner implements Owner {

    private record Placed(String id) {
    }

    private static final class PlacedConverter implements CloudEventConverter<Placed> {

        @Override
        public CloudEvent toCloudEvent(Placed domainEvent) {
            return KafkaSourceContract.event(domainEvent.id());
        }

        @Override
        public Placed toDomainEvent(CloudEvent cloudEvent) {
            byte[] data = cloudEvent.getData() == null ? new byte[0] : cloudEvent.getData().toBytes();
            return new Placed(new String(data, StandardCharsets.UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends Placed> type) {
            return KafkaSourceContract.TYPE;
        }
    }

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
    private final DomainEventFeed<Placed> feed = new DomainEventFeed<>(reader, new PlacedConverter(), Placed::id);
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final List<AutoCloseable> built = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> catchUpFailure = new AtomicReference<>();
    private Thread catchUp;

    @Override
    public synchronized void startCatchUp() {
        if (catchUp != null) {
            return;
        }
        feed.register("proj", placed -> handled.add(placed.id()), Filter.type(KafkaSourceContract.TYPE));
        catchUp = new Thread(() -> {
            try {
                feed.catchUpAll();
            } catch (Throwable t) {
                catchUpFailure.set(t);
            }
        }, "domain-catch-up");
        catchUp.setDaemon(true);
        catchUp.start();
    }

    @Override
    public void catchUpAndWait() {
        startCatchUp();
        try {
            catchUp.join(KafkaSourceContract.TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        assertThat(catchUp.isAlive()).as("the catch-up is still running").isFalse();
        assertThat(catchUpFailure.get()).as("what the catch-up threw").isNull();
    }

    @Override
    public void readyAndCatchUp() {
        feed.liveFeedReady();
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
        return feed.isLiveFeedReady();
    }

    @Override
    public Built build(Spec spec) {
        KafkaDomainEventSource.Builder<Placed> builder = KafkaDomainEventSource.builder(spec.consumerConfig(), feed)
                .bindings(spec.topics().stream().map(KafkaDestination::of).collect(Collectors.toSet()))
                .pollTimeout(spec.pollTimeout())
                .closeTimeout(spec.closeTimeout());
        if (spec.loopThreadFactory() != null) {
            builder.loopThreadFactory(spec.loopThreadFactory());
        }
        if (spec.parkingTopic() != null) {
            builder.onDeliveryFailure(DeliveryFailurePolicy.PARK).parkingDestination(KafkaDestination.of(spec.parkingTopic()));
        }
        KafkaDomainEventSource<Placed> source = builder.build();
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
        return "KafkaDomainEventSource";
    }

    @Override
    public Class<?> sourceClass() {
        return KafkaDomainEventSource.class;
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
        feed.stopCatchUp();
    }

    private static KafkaAdmissionGate admissionOf(KafkaDomainEventSource<?> source) {
        try {
            Field field = KafkaDomainEventSource.class.getDeclaredField("admission");
            field.setAccessible(true);
            return (KafkaAdmissionGate) field.get(source);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
