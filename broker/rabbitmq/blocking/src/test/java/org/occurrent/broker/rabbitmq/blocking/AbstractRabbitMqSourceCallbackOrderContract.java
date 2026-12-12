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

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * What a source does when amqp-client calls its consumer back in an order a connection loss or a broker cancel
 * produces, run against {@link RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} alike, each built with
 * the client's own {@code AutorecoveringConnection}.
 * <p>
 * The source's lifecycle poll asks {@link SourceProbe#poll()} whether to consume, so a test can pause the source,
 * count its polls and park one, and the source hands every attempt to {@link SourceProbe#handle(String)}.
 */
public abstract class AbstractRabbitMqSourceCallbackOrderContract extends RabbitMqClientCallbackOrderTestSupport {

    protected final SourceProbe probe = new SourceProbe();

    /**
     * Builds the source under test on {@link #queue}, without declaring topology, polling every
     * {@link #POLL_INTERVAL}, and wired to {@link #probe}.
     */
    protected abstract AutoCloseable startSource(Connection connection, int prefetchCount) throws Exception;

    /**
     * With topology recovery off nothing registers the source's consumer on the recovered channel, so the source has to
     * register one itself. The consume-ok of its first consumer never reached it, as when the client discards the
     * callbacks of a closed channel it could not run within its shutdown timeout.
     */
    @Test
    void a_source_whose_consume_ok_a_connection_loss_discarded_registers_a_new_consumer_after_the_recovery() throws Exception {
        Gate consumeOk = consumerExecutor.holdNext();

        try (Connection connection = recoveringConnectionFactory(false, 1).newConnection();
             AutoCloseable ignored = startSource(connection, 1)) {
            AtomicInteger recoveries = countRecoveries(connection);
            assertThat(consumeOk.awaitEntered()).as("the client dispatched the consume-ok of the source's consumer").isTrue();
            awaitPolls(2);
            forceCloseAllConnections();
            await("connection recovered").atMost(TIMEOUT).until(() -> recoveries.get() == 1);

            publish("after-the-recovery");

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled").containsExactly("after-the-recovery"));
            assertThat(consumerCount()).as("consumers on the queue").isOne();
        }
    }

    /**
     * The client still holds the broker's cancel of the consumer on the old channel when the connection drops.
     * Recovery registers the same consumer tag on the new channel, the recovered consumer hands over deliveries, and
     * only then the stale cancel runs. The source can't tell it from a cancel of the recovered consumer, so it drops the
     * delivery it holds, handles the ones behind it without acknowledging them, closes the channel and registers on a
     * new one. RabbitMQ then delivers all of them again, so the dropped one is handled after the others, and each is
     * handled at most twice.
     */
    @Test
    void deliveries_the_recovered_consumer_handed_over_before_a_stale_broker_cancel_are_handled_at_least_once_the_held_one_after_the_others_and_one_consumer_remains() throws Exception {
        int prefetch = 5;
        probe.failing("d0");

        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             AutoCloseable ignored = startSource(connection, prefetch)) {
            AtomicInteger recoveries = countRecoveries(connection);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).containsExactly("warm-up"));
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

            Gate staleCancel = consumerExecutor.holdNext();
            deleteQueue();
            assertThat(staleCancel.awaitEntered()).as("the client dispatched the broker's cancel").isTrue();
            declareQueue();
            forceCloseAllConnections();
            await("connection recovered").atMost(TIMEOUT).until(() -> recoveries.get() == 1);
            await("consumer registered again by topology recovery").atMost(TIMEOUT).until(() -> consumerCount() == 1);
            for (int i = 0; i < prefetch; i++) {
                publish("d" + i);
            }
            await("d0 held").atMost(TIMEOUT).until(() -> probe.attempts("d0") >= 1 && ready() == 0);

            staleCancel.release();
            assertThat(staleCancel.awaitRan()).as("the stale cancel ran").isTrue();
            // d0 keeps failing until the ones behind it have been handled, so only a drop can let them go first
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled")
                    .startsWith("warm-up", "d1", "d2", "d3", "d4"));
            probe.succeeding("d0");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled").contains("d0"));
            await().atMost(TIMEOUT).until(() -> ready() == 0 && unacknowledged() == 0);
            await().during(POLL_INTERVAL.multipliedBy(10)).atMost(TIMEOUT).untilAsserted(() -> assertAll(
                    () -> assertThat(ready()).as("ready messages").isZero(),
                    () -> assertThat(unacknowledged()).as("unacknowledged messages").isZero(),
                    () -> assertThat(consumerCount()).as("consumers on the queue").isOne()));
            List<String> handled = probe.applied();
            assertAll(
                    () -> assertThat(handled).as("messages handled").startsWith("warm-up", "d1", "d2", "d3", "d4"),
                    () -> assertThat(handled).as("messages handled").containsOnlyOnce("d0"),
                    () -> assertThat(handled).as("messages handled").containsOnly("warm-up", "d0", "d1", "d2", "d3", "d4"),
                    () -> assertThat(handled).as("messages handled").containsOnlyOnce("warm-up"),
                    () -> assertThat(Stream.of("d0", "d1", "d2", "d3", "d4").filter(id -> Collections.frequency(handled, id) > 2))
                            .as("messages handled more than twice").isEmpty());
        }
    }

    /**
     * The source's own cancel returns while the client still holds deliveries for the cancelled consumer. A shutdown
     * signal from the channel generation a recovery replaced runs after topology recovery registered the same tag
     * again, which says nothing about the deliveries the recovered consumer has waiting.
     */
    @Test
    void a_pause_and_resume_registers_no_second_consumer_while_the_cancelled_consumer_has_deliveries_waiting_in_the_client() throws Exception {
        int prefetch = 3;

        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             AutoCloseable ignored = startSource(connection, prefetch)) {
            AtomicInteger recoveries = countRecoveries(connection);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).containsExactly("warm-up"));
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

            Gate staleShutdownSignal = consumerExecutor.holdNext();
            forceCloseAllConnections();
            assertThat(staleShutdownSignal.awaitEntered()).as("the client dispatched the old channel's shutdown signal").isTrue();
            await("connection recovered").atMost(TIMEOUT).until(() -> recoveries.get() == 1);
            // Only the held shutdown signal is left, so the recovered consumer's consume-ok has run
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 1);
            Gate waitingDeliveries = consumerExecutor.holdNext();
            for (int i = 1; i <= prefetch; i++) {
                publish("d" + i);
            }
            assertThat(waitingDeliveries.awaitEntered()).as("the client dispatched the first delivery").isTrue();
            await("every delivery sent to the consumer").atMost(TIMEOUT).until(() -> ready() == 0);
            staleShutdownSignal.release();
            assertThat(staleShutdownSignal.awaitRan()).as("the stale shutdown signal ran").isTrue();

            probe.pause();
            // A poll that started after the pause cancelled the consumer, and the quorum queue still lists it while
            // its deliveries are out
            awaitPolls(2);
            probe.resume();
            awaitPolls(5);

            assertThat(consumerCount()).as("consumers on the queue, the cancelled one with its deliveries out among them").isOne();

            waitingDeliveries.release();
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled")
                    .containsExactly("warm-up", "d1", "d2", "d3"));
            await("consumer registered").atMost(TIMEOUT).until(() -> consumerCount() == 1);
            publish("after-the-resume");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled")
                    .containsExactly("warm-up", "d1", "d2", "d3", "after-the-resume"));
        }
    }

    /**
     * RabbitMQ 4.3 cancels a quorum queue consumer whose delivery outlived {@code consumer_timeout} and keeps the
     * channel open. Deleting the queue makes RabbitMQ 4.1 send the same cancel, and deletes the messages too, so the
     * held delivery is lost with it. After the cancel the source drops the delivery it holds, never tries it again,
     * handles the ones behind it in order, and a new consumer handles later messages. A cancel from a channel generation
     * a recovery replaced is covered by {@link #deliveries_the_recovered_consumer_handed_over_before_a_stale_broker_cancel_are_handled_at_least_once_the_held_one_after_the_others_and_one_consumer_remains()}.
     */
    @Test
    void the_held_delivery_is_dropped_and_those_behind_it_are_handled_when_the_broker_cancels_the_live_consumer_and_a_new_consumer_handles_later_messages() throws Exception {
        int prefetch = 5;
        probe.failing("d0");

        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             AutoCloseable ignored = startSource(connection, prefetch)) {
            for (int i = 0; i < prefetch; i++) {
                publish("d" + i);
            }
            await("d0 held").atMost(TIMEOUT).until(() -> probe.attempts("d0") >= 1 && ready() == 0);

            // A parked poll cannot register a consumer on the queue while it is deleted
            CountDownLatch pollsMayRun = new CountDownLatch(1);
            CountDownLatch pollParked = probe.parkNextPoll(pollsMayRun);
            assertThat(pollParked.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("a poll parked").isTrue();
            try {
                deleteQueue();
                declareQueue();
            } finally {
                pollsMayRun.countDown();
            }
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled")
                    .containsExactly("d1", "d2", "d3", "d4"));
            int d0AttemptsAtTheCancel = probe.attempts("d0");
            await("consumer registered on the declared queue").atMost(TIMEOUT).until(() -> consumerCount() == 1);
            publish("after-the-cancel");

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied()).as("messages handled")
                    .containsExactly("d1", "d2", "d3", "d4", "after-the-cancel"));
            awaitPolls(5);
            assertThat(probe.attempts("d0")).as("attempts of the dropped d0 after the cancel").isEqualTo(d0AttemptsAtTheCancel);
        }
    }

    private void awaitPolls(int polls) {
        int from = probe.polls();
        // Polls never overlap, so the second poll to start after this call means a whole poll ran after it
        await().atMost(TIMEOUT).until(() -> probe.polls() >= from + polls);
    }

    /**
     * What a source under test asks and is handed.
     */
    public static final class SourceProbe {
        private final AtomicBoolean consume = new AtomicBoolean(true);
        private final AtomicInteger polls = new AtomicInteger();
        private final AtomicReference<ParkedPoll> parkNext = new AtomicReference<>();
        private final Set<String> failing = ConcurrentHashMap.newKeySet();
        private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
        private final List<String> applied = new CopyOnWriteArrayList<>();

        /**
         * Called once by every lifecycle poll of the source. Whether the source should consume.
         */
        public boolean poll() {
            polls.incrementAndGet();
            ParkedPoll parked = parkNext.getAndSet(null);
            if (parked != null) {
                parked.parked.countDown();
                awaitQuietly(parked.mayRun);
            }
            return consume.get();
        }

        /**
         * Called for every attempt of a message. Throws for a message the test made fail.
         */
        public void handle(String id) {
            attempts.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            if (failing.contains(id)) {
                throw new IllegalStateException("expected, " + id + " fails for now");
            }
            applied.add(id);
        }

        void pause() {
            consume.set(false);
        }

        void resume() {
            consume.set(true);
        }

        void failing(String id) {
            failing.add(id);
        }

        void succeeding(String id) {
            failing.remove(id);
        }

        int polls() {
            return polls.get();
        }

        int attempts(String id) {
            AtomicInteger count = attempts.get(id);
            return count == null ? 0 : count.get();
        }

        List<String> applied() {
            return List.copyOf(applied);
        }

        CountDownLatch parkNextPoll(CountDownLatch mayRun) {
            ParkedPoll parked = new ParkedPoll(new CountDownLatch(1), mayRun);
            parkNext.set(parked);
            return parked.parked;
        }

        private record ParkedPoll(CountDownLatch parked, CountDownLatch mayRun) {
        }
    }
}
