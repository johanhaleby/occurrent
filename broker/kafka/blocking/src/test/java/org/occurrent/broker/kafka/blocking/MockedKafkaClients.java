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

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doAnswer;

/**
 * Stands in for the {@code KafkaConsumer} and the {@code KafkaProducer} a source builder constructs, so that a test
 * decides what their {@code close()} and {@code subscribe(..)} do without a broker. A source builder owns both, and
 * a test cannot hand it either one. What the stand-ins do is set per kind before {@link #open()}, and what happened
 * to them is read back afterwards. {@link #open()} acts on the calling thread only, and the stand-ins stay mocks
 * for as long as the scope it returned is open.
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public final class MockedKafkaClients {

    /**
     * What a stand-in does when it is asked to close or subscribe. It may throw anything unchecked.
     */
    @FunctionalInterface
    public interface Behaviour {
        void run();
    }

    /**
     * A behaviour that blocks until {@link #release()}, so that a close is a state the test holds and not a timing.
     */
    public static final class Blocker implements Behaviour {

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public void run() {
            entered.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    released.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        public boolean hasEntered() {
            return entered.getCount() == 0;
        }

        public void release() {
            released.countDown();
        }
    }

    private volatile Behaviour onConsumerClose = () -> {
    };
    private volatile Behaviour onProducerClose = () -> {
    };
    private volatile Behaviour onSubscribe = () -> {
    };
    private final List<Thread> consumerClosedOn = new CopyOnWriteArrayList<>();
    private final List<Thread> producerClosedOn = new CopyOnWriteArrayList<>();
    private final List<String> order = new CopyOnWriteArrayList<>();

    public MockedKafkaClients onConsumerClose(Behaviour behaviour) {
        this.onConsumerClose = behaviour;
        return this;
    }

    public MockedKafkaClients onProducerClose(Behaviour behaviour) {
        this.onProducerClose = behaviour;
        return this;
    }

    public MockedKafkaClients onSubscribe(Behaviour behaviour) {
        this.onSubscribe = behaviour;
        return this;
    }

    /**
     * The threads that called {@code close()} on a consumer, in order.
     */
    public List<Thread> consumerClosedOn() {
        return consumerClosedOn;
    }

    /**
     * The threads that called {@code close(..)} on a producer, in order.
     */
    public List<Thread> producerClosedOn() {
        return producerClosedOn;
    }

    /**
     * {@code "consumer close"} and {@code "producer close"}, in the order the calls started.
     */
    public List<String> closeOrder() {
        return order;
    }

    /**
     * Makes every {@code KafkaConsumer} and {@code KafkaProducer} the calling thread constructs a stand-in, until the
     * returned scope is closed.
     */
    public Scope open() {
        MockedConstruction<KafkaConsumer> consumers = Mockito.mockConstruction(KafkaConsumer.class, (consumer, context) -> {
            org.mockito.stubbing.Answer<Object> close = invocation -> {
                consumerClosedOn.add(Thread.currentThread());
                order.add("consumer close");
                onConsumerClose.run();
                return null;
            };
            doAnswer(close).when(consumer).close();
            doAnswer(close).when(consumer).close(any(Duration.class));
            doAnswer(invocation -> {
                onSubscribe.run();
                return null;
            }).when(consumer).subscribe(anyCollection());
        });
        MockedConstruction<KafkaProducer> producers = Mockito.mockConstruction(KafkaProducer.class, (producer, context) ->
                doAnswer(invocation -> {
                    producerClosedOn.add(Thread.currentThread());
                    order.add("producer close");
                    onProducerClose.run();
                    return null;
                }).when(producer).close(any(Duration.class)));
        return () -> {
            producers.close();
            consumers.close();
        };
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
