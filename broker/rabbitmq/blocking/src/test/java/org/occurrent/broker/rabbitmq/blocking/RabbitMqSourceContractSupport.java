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

package org.occurrent.broker.rabbitmq.blocking;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Connection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.retry.RetryStrategy;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * What the contract tests of {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} share. A contract
 * test is written once against {@link Owner}, the model or feed a source feeds with a catch-up in front of it, and run
 * once per source type by a subclass that says how to make an owner and build a source on it. Public like
 * {@link RabbitMqTestSupport}, since the subclasses for the domain source live in another package. The seams of a
 * builder that are package-private, such as the scheduler of the poll, are reached by those subclasses only.
 */
public abstract class RabbitMqSourceContractSupport extends RabbitMqTestSupport {

    /**
     * The type of every event of these tests, and the routing key a queue is bound with unless a test says otherwise.
     */
    public static final String TYPE = "org.occurrent.broker.rabbitmq.test.Placed";
    public static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final List<Owner> owners = new CopyOnWriteArrayList<>();
    private final List<Built> sources = new CopyOnWriteArrayList<>();
    private final List<String> queues = new CopyOnWriteArrayList<>();

    /**
     * A model or feed whose sources are built on it, with a catch-up in front of it that reads the event store
     * through {@link #reader()}. The catch-up waits for the owner's {@code liveFeedReady()} before it reads, and one
     * read is what makes the owner refuse a second ready.
     */
    public interface Owner {
        /**
         * Registers the one projection of the owner and asks for its catch-up without waiting for it.
         */
        void startCatchUp();

        /**
         * Registers the projection if it is not registered, asks for the catch-up and returns when it has read the
         * event store and handed over to the live feed.
         */
        void catchUpAndWait();

        FirstReadLatchReader reader();

        /**
         * Stores an event the replay of the catch-up finds. It is not published to the broker.
         */
        void storeEvent(String id);

        /**
         * The ids the projection's handler was called with, in order.
         */
        List<String> handled();

        /**
         * Runs {@code hook} with the id of an event, at the start of every call of the handler and before the handler
         * records the id.
         */
        void onHandle(Consumer<String> hook);

        /**
         * What a model owner does to pause its subscription, and a feed owner to stop its catch-up.
         */
        void stopTheSubscription();

        boolean isLiveFeedReady();

        Built build(Spec spec);

        void shutdown();
    }

    public interface Built {
        void close();

        RabbitMqSourceStatus status();
    }

    /**
     * What a test varies when it builds a source. Everything else is the default of the builder.
     */
    public static final class Spec {
        public Connection connection;
        public String queue;
        public Set<RabbitMqDestination> bindings;
        public boolean declareTopology = true;
        public RetryStrategy retryStrategy;
        public Supplier<ScheduledExecutorService> pollScheduler;
        public Duration pollInterval = Duration.ofMillis(50);
        public DeliveryFailurePolicy deliveryFailurePolicy;
        public RabbitMqDestination parkingDestination;

        public Spec connection(Connection connection) {
            this.connection = connection;
            return this;
        }

        public Spec bindings(Set<RabbitMqDestination> bindings) {
            this.bindings = bindings;
            return this;
        }

        public Spec declareTopology(boolean declareTopology) {
            this.declareTopology = declareTopology;
            return this;
        }

        public Spec retryStrategy(RetryStrategy retryStrategy) {
            this.retryStrategy = retryStrategy;
            return this;
        }

        public Spec pollScheduler(Supplier<ScheduledExecutorService> pollScheduler) {
            this.pollScheduler = pollScheduler;
            return this;
        }

        public Spec pollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
            return this;
        }

        public Spec parkOnDeliveryFailure(RabbitMqDestination parkingDestination) {
            this.deliveryFailurePolicy = DeliveryFailurePolicy.PARK;
            this.parkingDestination = parkingDestination;
            return this;
        }
    }

    /**
     * An owner for the source type of the subclass. The subclass hands the owner {@link #track(Built)}.
     */
    protected abstract Owner newOwner();

    protected final Owner owner() {
        Owner owner = newOwner();
        owners.add(owner);
        return owner;
    }

    protected final Built track(Built built) {
        sources.add(built);
        return built;
    }

    @AfterEach
    protected void closeWhatTheTestBuilt() {
        // A source on a channel the test broke throws when it closes, which is not what the test is about
        sources.forEach(source -> {
            try {
                source.close();
            } catch (RuntimeException ignored) {
                // Closed again, or already stopped
            }
        });
        owners.forEach(owner -> {
            try {
                owner.shutdown();
            } catch (RuntimeException ignored) {
                // Shut down by the test
            }
        });
        queues.forEach(queue -> {
            try {
                adminChannel.queueDelete(queue);
            } catch (Exception ignored) {
                // The test closed the admin channel with a failed passive declare, or deleted the queue itself
            }
        });
    }

    /**
     * A queue name no other test uses. The queue is deleted when the test ends.
     */
    protected final String newQueue() {
        String queue = "contract-queue-" + UUID.randomUUID();
        queues.add(queue);
        return queue;
    }

    /**
     * A spec on a new queue bound to the test exchange with {@link #TYPE}, on the test's real connection.
     */
    protected final Spec spec() {
        return spec(newQueue());
    }

    protected final Spec spec(String queue) {
        Spec spec = new Spec().connection(connection()).bindings(Set.of(RabbitMqDestination.of(exchange, TYPE))).declareTopology(true);
        spec.queue = queue;
        return spec;
    }

    /**
     * Declares {@code queue} as a source with {@code declareTopology(true)} declares it, durable, bound to the test
     * exchange with each of {@code routingKeys}.
     */
    protected final void declareQueue(String queue, String... routingKeys) throws Exception {
        adminChannel.queueDeclare(queue, true, false, false, null);
        for (String routingKey : routingKeys) {
            adminChannel.queueBind(queue, exchange, routingKey);
        }
    }

    protected final long consumerCount(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getConsumerCount();
    }

    protected final long messageCount(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getMessageCount();
    }

    protected final void awaitConsumerCount(String queue, long expected) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumerCount(queue)).as("consumers of " + queue).isEqualTo(expected));
    }

    protected final void awaitHandled(Owner owner, String... ids) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received").containsExactlyInAnyOrder(ids));
    }

    protected final void publish(String routingKey, String id) throws Exception {
        CloudEvent cloudEvent = event(id);
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        adminChannel.basicPublish(exchange, routingKey, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    public static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType(TYPE)
                .withDataContentType("text/plain")
                .withData(id.getBytes(StandardCharsets.UTF_8))
                .build();
    }

    public static RabbitMqDestination destination(String exchange, String routingKey) {
        return RabbitMqDestination.of(exchange, routingKey);
    }

    /**
     * An Occurrent strategy that retries every throwable, without a bound, after a backoff of one millisecond.
     */
    protected static RetryStrategy.Retry retryEverything() {
        return RetryStrategy.fixed(1).infiniteAttempts();
    }

    /**
     * What a {@link #customStrategy(StrategyBody)} does with the supplier the source gives it.
     */
    public interface StrategyBody {
        Object run(Supplier<Object> supplier) throws Throwable;
    }

    /**
     * A retry strategy implemented outside Occurrent. It ignores the shutdown predicate, as the interface's default
     * does for any strategy that is not an Occurrent one, and does whatever {@code body} says with the supplier.
     */
    protected static RetryStrategy customStrategy(StrategyBody body) {
        return new RetryStrategy() {
            @Override
            @SuppressWarnings("unchecked")
            public <T> T execute(Supplier<T> supplier, Predicate<Throwable> shutdownPredicate) {
                return (T) run(supplier);
            }

            @Override
            @SuppressWarnings("unchecked")
            public <T> T execute(Supplier<T> supplier) {
                return (T) run(supplier);
            }

            @SuppressWarnings("unchecked")
            private Object run(Supplier<?> supplier) {
                try {
                    return body.run((Supplier<Object>) supplier);
                } catch (RuntimeException | Error e) {
                    throw e;
                } catch (Throwable e) {
                    throw new IllegalStateException(e);
                }
            }
        };
    }

    /**
     * The state of {@code thread} a test waits for before it counts a thread as parked on a lock or a latch.
     */
    protected static void awaitParked(Thread thread) {
        await().atMost(TIMEOUT).until(() -> thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.BLOCKED);
    }

    protected static List<String> copyOf(List<String> list) {
        return new ArrayList<>(list);
    }
}
