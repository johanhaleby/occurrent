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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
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

import static org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker.Settlement.HELD;
import static org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker.Settlement.SETTLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * The ordered, retrying side of {@link RabbitMqSourceWorker}: a delivery its attempt does not settle stays at the
 * head, and everything submitted after it waits until {@code retryHeld()} settles it.
 */
class RabbitMqSourceWorkerHeldHeadTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final RabbitMqSourceWorker worker = new RabbitMqSourceWorker("held-head-worker", "queue", LoggerFactory.getLogger(RabbitMqSourceWorkerHeldHeadTest.class));

    private final RabbitMqSourceWorker.Intake intake = worker.intake(mock(Channel.class));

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
    void a_stopped_worker_holds_neither_its_held_head_nor_the_deliveries_waiting_behind_it() {
        AtomicInteger headAttempts = new AtomicInteger();
        intake.submit(delivery(1), d -> {
            headAttempts.incrementAndGet();
            return HELD;
        });
        intake.submit(delivery(2), d -> SETTLED);
        intake.submit(delivery(3), d -> SETTLED);
        // The retry is queued behind the two followers, so they wait behind the head once it runs
        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 1);
        worker.retryHeld();
        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 2);
        assertThat(worker.isIdle()).as("worker idle while the head is held").isFalse();

        boolean stopped = worker.stop(TIMEOUT);

        assertThat(stopped).as("worker thread exited").isTrue();
        assertThat(worker.isIdle()).as("worker idle once stopped").isTrue();
    }

    @Test
    void a_stopped_worker_is_idle_once_the_deliveries_queued_behind_a_running_attempt_have_run() throws Exception {
        CountDownLatch attemptEntered = new CountDownLatch(1);
        CountDownLatch attemptMayFinish = new CountDownLatch(1);
        intake.submit(delivery(1), d -> {
            attemptEntered.countDown();
            awaitQuietly(attemptMayFinish);
            return SETTLED;
        });
        intake.submit(delivery(2), d -> SETTLED);
        intake.submit(delivery(3), d -> SETTLED);
        assertThat(attemptEntered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("first attempt running").isTrue();

        // Stopped before the release, so the two queued deliveries run after the stop
        worker.stopAcceptingWork();
        attemptMayFinish.countDown();
        boolean stopped = worker.stop(TIMEOUT);

        assertThat(stopped).as("worker thread exited").isTrue();
        assertThat(worker.isIdle()).as("worker idle once stopped").isTrue();
    }

    @Test
    void a_worker_whose_running_attempt_is_interrupted_after_the_stop_gave_up_is_idle_once_it_has_terminated() throws Exception {
        CountDownLatch attemptEntered = new CountDownLatch(1);
        CountDownLatch neverReleased = new CountDownLatch(1);
        intake.submit(delivery(1), d -> {
            attemptEntered.countDown();
            try {
                neverReleased.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return HELD;
        });
        intake.submit(delivery(2), d -> SETTLED);
        intake.submit(delivery(3), d -> SETTLED);
        assertThat(attemptEntered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("first attempt running").isTrue();
        assertThat(worker.stop(Duration.ofMillis(100))).as("stop gave up on the running attempt").isFalse();

        worker.interruptRunningWork(Duration.ofMillis(100));
        // Waits for termination, the attempt ends only on the interrupt
        boolean terminated = worker.stop(TIMEOUT);

        assertThat(terminated).as("worker thread exited after the interrupt").isTrue();
        assertThat(worker.isIdle()).as("worker idle once terminated").isTrue();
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
    void a_shutdown_drops_the_held_head_and_the_delivery_behind_it_from_the_closed_channel_and_restores_idle() throws Exception {
        Channel channel = mock(Channel.class);
        worker.discardOnShutdown(channel);
        RabbitMqSourceWorker.Intake intake = worker.intake(channel);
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
            attempted.add("from-the-recovered-channel");
            return SETTLED;
        });
        worker.retryHeld();

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("held-from-the-dead-channel", "from-the-recovered-channel"));
        await().atMost(TIMEOUT).until(worker::isIdle);
    }

    @Test
    void a_broker_cancel_drops_the_held_head_and_attempts_the_delivery_behind_it_once() throws Exception {
        AtomicInteger headAttempts = new AtomicInteger();
        AtomicInteger behindAttempts = new AtomicInteger();
        Consumer consumer = intake.consumer(d -> {
            if (d.getEnvelope().getDeliveryTag() == 1) {
                headAttempts.incrementAndGet();
                return HELD;
            }
            behindAttempts.incrementAndGet();
            return SETTLED;
        }, tag -> {
        });
        consumer.handleDelivery("tag", new Envelope(1, false, "exchange", "routingKey"), new BasicProperties(), new byte[0]);
        consumer.handleDelivery("tag", new Envelope(2, false, "exchange", "routingKey"), new BasicProperties(), new byte[0]);
        await().atMost(TIMEOUT).until(() -> headAttempts.get() == 1);
        assertThat(worker.isIdle()).as("the head is held and one waits behind it").isFalse();

        consumer.handleCancel("tag");
        for (int i = 0; i < 5; i++) {
            worker.retryHeld();
        }

        // Either the retry that must not happen or the drained worker, so a failure is an assertion below and not a timeout
        await().atMost(TIMEOUT).until(() -> headAttempts.get() > 1 || worker.isIdle());
        assertThat(headAttempts).as("attempts of the held head after the broker cancelled its consumer").hasValue(1);
        assertThat(behindAttempts).as("attempts of the delivery behind the head").hasValue(1);
        assertThat(worker.isIdle()).as("worker idle once the head is dropped and the rest attempted").isTrue();
    }

    @Test
    void forgetting_a_channel_removes_the_shutdown_listener_discardOnShutdown_added_to_it() {
        Channel channel = mock(Channel.class);
        worker.discardOnShutdown(channel);
        ArgumentCaptor<ShutdownListener> added = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel).addShutdownListener(added.capture());

        worker.forget(channel);

        verify(channel).removeShutdownListener(added.getValue());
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
