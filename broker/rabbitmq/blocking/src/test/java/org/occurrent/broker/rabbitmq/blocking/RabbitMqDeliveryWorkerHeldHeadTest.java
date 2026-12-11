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
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker.Settlement.HELD;
import static org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker.Settlement.SETTLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * The ordered, retrying side of {@link RabbitMqDeliveryWorker}: a delivery its attempt does not settle stays at the
 * head, and everything submitted after it waits until {@code retryHeld()} settles it.
 */
class RabbitMqDeliveryWorkerHeldHeadTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("held-head-worker", "queue", LoggerFactory.getLogger(RabbitMqDeliveryWorkerHeldHeadTest.class));

    private final RabbitMqDeliveryWorker.Intake intake = worker.intake(mock(Channel.class));

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(2));
    }

    @Test
    void a_head_whose_attempt_is_held_blocks_the_deliveries_submitted_after_it() throws Exception {
        List<String> settled = new CopyOnWriteArrayList<>();
        AtomicInteger headAttempts = new AtomicInteger();

        intake.submit(delivery(1), d -> {
            headAttempts.incrementAndGet();
            return HELD;
        });
        intake.submit(delivery(2), d -> {
            settled.add("second");
            return SETTLED;
        });
        intake.submit(delivery(3), d -> {
            settled.add("third");
            return SETTLED;
        });

        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 1);
        Thread.sleep(200);
        assertThat(settled).as("nothing behind a held head is attempted").isEmpty();
        assertThat(headAttempts).as("the head is not tried again until retryHeld").hasValue(1);
    }

    @Test
    void retryHeld_settles_the_head_and_drains_the_rest_in_order() {
        List<String> order = new CopyOnWriteArrayList<>();
        AtomicBoolean headSettles = new AtomicBoolean();
        intake.submit(delivery(1), d -> {
            order.add("head");
            return headSettles.get() ? SETTLED : HELD;
        });
        intake.submit(delivery(2), d -> {
            order.add("second");
            return SETTLED;
        });
        intake.submit(delivery(3), d -> {
            order.add("third");
            return SETTLED;
        });
        await().atMost(TIMEOUT).until(() -> order.size() == 1);

        headSettles.set(true);
        worker.retryHeld();

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(order).containsExactly("head", "head", "second", "third"));
        await().atMost(TIMEOUT).until(worker::isIdle);
    }

    @Test
    void a_second_delivery_whose_attempt_does_not_settle_becomes_the_next_head() {
        List<String> order = new CopyOnWriteArrayList<>();
        AtomicBoolean secondSettles = new AtomicBoolean();
        intake.submit(delivery(1), d -> {
            order.add("first");
            return SETTLED;
        });
        intake.submit(delivery(2), d -> {
            order.add("second");
            return secondSettles.get() ? SETTLED : HELD;
        });
        intake.submit(delivery(3), d -> {
            order.add("third");
            return SETTLED;
        });
        await().atMost(TIMEOUT).until(() -> order.size() == 2);

        secondSettles.set(true);
        worker.retryHeld();

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(order).containsExactly("first", "second", "second", "third"));
    }

    @Test
    void concurrent_retryHeld_calls_are_one_attempt_while_one_is_still_waiting_to_start() throws Exception {
        CountDownLatch blockerEntered = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        AtomicInteger headAttempts = new AtomicInteger();
        intake.submit(delivery(1), d -> {
            headAttempts.incrementAndGet();
            return HELD;
        });
        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 1);
        // Occupies the worker thread, so the retries below are queued before any of them can start
        worker.submit(2L, () -> {
            blockerEntered.countDown();
            awaitQuietly(releaseBlocker);
        });
        assertThat(blockerEntered.await(5, TimeUnit.SECONDS)).isTrue();

        for (int i = 0; i < 10; i++) {
            worker.retryHeld();
        }
        releaseBlocker.countDown();

        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 2);
        Thread.sleep(200);
        assertThat(headAttempts).as("ten calls before the first started are one attempt").hasValue(2);
    }

    @Test
    void retryHeld_does_nothing_when_nothing_is_held() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        intake.submit(delivery(1), d -> {
            attempts.incrementAndGet();
            return SETTLED;
        });
        await().atMost(TIMEOUT).until(worker::isIdle);

        worker.retryHeld();
        Thread.sleep(100);

        assertThat(attempts).hasValue(1);
    }

    @Test
    void isIdle_is_false_while_a_head_is_held_and_true_once_it_and_everything_behind_it_settled() {
        AtomicBoolean headSettles = new AtomicBoolean();
        AtomicInteger headAttempts = new AtomicInteger();
        assertThat(worker.isIdle()).isTrue();

        intake.submit(delivery(1), d -> {
            headAttempts.incrementAndGet();
            return headSettles.get() ? SETTLED : HELD;
        });
        intake.submit(delivery(2), d -> SETTLED);
        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 1);

        assertThat(worker.isIdle()).as("the head is held and one waits behind it").isFalse();

        headSettles.set(true);
        worker.retryHeld();

        await().atMost(TIMEOUT).until(worker::isIdle);
    }

    @Test
    void a_shutdown_drops_the_held_head_and_those_behind_it_from_the_closed_channel_and_restores_idle() throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        RecoveryAwareChannelN closed = mock(RecoveryAwareChannelN.class);
        when(channel.getDelegate()).thenReturn(closed);
        // The closed channel issued tags 1 to 3, so the channel replacing it numbers its deliveries from 4
        when(closed.getActiveDeliveryTagOffset()).thenReturn(0L);
        when(closed.getMaxSeenDeliveryTag()).thenReturn(3L);
        worker.discardOnShutdown(channel);
        RabbitMqDeliveryWorker.Intake intake = worker.intake(channel);
        ArgumentCaptor<ShutdownListener> shutdownListener = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel).addShutdownListener(shutdownListener.capture());
        List<String> attempted = new CopyOnWriteArrayList<>();
        intake.submit(delivery(1), d -> {
            attempted.add("held-from-the-dead-channel");
            return HELD;
        });
        intake.submit(delivery(2), d -> {
            attempted.add("behind-the-held-one");
            return SETTLED;
        });
        await().atMost(TIMEOUT).until(() -> attempted.size() == 1);
        assertThat(worker.isIdle()).isFalse();

        shutdownListener.getValue().shutdownCompleted(mock(ShutdownSignalException.class));
        intake.submit(delivery(3), d -> {
            attempted.add("late-from-the-dead-channel");
            return SETTLED;
        });
        intake.submit(delivery(4), d -> {
            attempted.add("from-the-recovered-channel");
            return SETTLED;
        });
        worker.retryHeld();

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("held-from-the-dead-channel", "from-the-recovered-channel"));
        await().atMost(TIMEOUT).until(worker::isIdle);
    }

    @Test
    void an_intake_attempts_no_delivery_the_client_calls_back_after_the_shutdown_listener_ran_until_its_consumer_is_signalled() {
        // Given
        Channel channel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
        worker.discardOnShutdown(channel);
        ArgumentCaptor<ShutdownListener> shutdownListener = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel).addShutdownListener(shutdownListener.capture());
        RabbitMqDeliveryWorker.Intake intake = worker.intake(channel);
        List<String> attempted = new CopyOnWriteArrayList<>();

        // When
        shutdownListener.getValue().shutdownCompleted(mock(ShutdownSignalException.class));
        intake.submit(delivery(1), d -> {
            attempted.add("buffered-before-the-shutdown");
            return SETTLED;
        });
        intake.channelShutDown();
        intake.submit(delivery(2), d -> {
            attempted.add("from-the-recovered-channel");
            return SETTLED;
        });

        // Then
        await().atMost(TIMEOUT).until(worker::isIdle);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("from-the-recovered-channel"));
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Delivery delivery(long deliveryTag) {
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"), new BasicProperties(), new byte[0]);
    }
}
