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

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqLocalRetries.ReceivedDelivery;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A failed delivery is retried locally only for as long as its window lasts, so that no delivery tag stays
 * unacknowledged for longer than the broker's {@code consumer_timeout}.
 */
class RabbitMqLocalRetriesTest {

    private static final Duration WINDOW = Duration.ofSeconds(10);
    private static final String CONSUMER = "consumer";

    private final AtomicLong nanos = new AtomicLong(1_000);
    private final List<Long> released = new CopyOnWriteArrayList<>();
    private final ReentrantLock consumeLock = new ReentrantLock();
    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("local-retries-test", "queue", LoggerFactory.getLogger(RabbitMqLocalRetriesTest.class));
    private RabbitMqLocalRetries retries;

    @BeforeEach
    void createRetries() {
        retries = new RabbitMqLocalRetries(consumeLock, worker, () -> CONSUMER, () -> 0, released::add, WINDOW, nanos::get);
    }

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(5));
    }

    @Test
    void a_delivery_within_its_window_is_retried_on_the_worker_and_not_released() throws Exception {
        CountDownLatch retried = new CountDownLatch(1);
        ReceivedDelivery delivery = receivedDelivery(1);
        nanos.addAndGet(WINDOW.toNanos() - 1);

        retries.retain(delivery, retried::countDown);
        reconcile();

        assertThat(retried.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(released).isEmpty();
    }

    @Test
    void a_delivery_retained_after_its_window_is_released_once_and_never_retried() throws Exception {
        CountDownLatch retried = new CountDownLatch(1);
        ReceivedDelivery delivery = receivedDelivery(2);
        nanos.addAndGet(WINDOW.toNanos());

        retries.retain(delivery, retried::countDown);
        reconcile();
        reconcile();

        assertThat(released).containsExactly(2L);
        assertThat(retried.await(200, TimeUnit.MILLISECONDS)).as("retry ran").isFalse();
    }

    @Test
    void a_retry_queued_for_the_worker_when_its_window_expires_is_released_and_does_not_run() throws Exception {
        CountDownLatch workerBusy = new CountDownLatch(1);
        CountDownLatch freeWorker = new CountDownLatch(1);
        worker.submit(1, () -> {
            workerBusy.countDown();
            await(freeWorker);
        });
        assertThat(workerBusy.await(5, TimeUnit.SECONDS)).isTrue();
        CountDownLatch retried = new CountDownLatch(1);
        ReceivedDelivery delivery = receivedDelivery(3);
        retries.retain(delivery, retried::countDown);
        reconcile();
        assertThat(released).as("still within the window").isEmpty();

        nanos.addAndGet(WINDOW.toNanos());
        reconcile();
        freeWorker.countDown();
        CountDownLatch workerDrained = new CountDownLatch(1);
        worker.submit(4, workerDrained::countDown);

        assertThat(workerDrained.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(released).containsExactly(3L);
        assertThat(retried.getCount()).as("retry ran").isOne();
    }

    private ReceivedDelivery receivedDelivery(long tag) {
        Delivery delivery = new Delivery(new Envelope(tag, false, "", "queue"), new AMQP.BasicProperties(), new byte[0]);
        return retries.received(CONSUMER, delivery);
    }

    private void reconcile() {
        consumeLock.lock();
        try {
            retries.reconcile();
        } finally {
            consumeLock.unlock();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
