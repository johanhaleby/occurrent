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
import com.rabbitmq.client.LongString;
import com.rabbitmq.client.impl.LongStringHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqLocalRetries.ReceivedDelivery;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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

    @Test
    void an_attempt_that_changes_its_properties_and_body_in_place_leaves_the_next_attempt_with_what_was_delivered() {
        byte[] body = "body".getBytes(StandardCharsets.UTF_8);
        ReceivedDelivery delivery = retries.received(CONSUMER, new Delivery(new Envelope(1, false, "", "queue"), deliveredProperties(), body.clone()));

        changeInPlace(delivery.attemptProperties(), delivery.attemptBody());

        assertThat(rendered(delivery.attemptProperties())).isEqualTo(rendered(deliveredProperties()));
        assertThat(delivery.attemptBody()).isEqualTo(body);
    }

    // Every value type the client reads a header as that can be changed in place, also nested in a table and an array
    private static AMQP.BasicProperties deliveredProperties() {
        Map<String, Object> table = new HashMap<>(Map.of("long-string", longString("in-table"), "bytes", bytes("in-table")));
        List<Object> array = new ArrayList<>(List.of(longString("in-array"), bytes("in-array"), new Date(3_000),
                new HashMap<>(Map.of("bytes", bytes("in-array-table"))), new ArrayList<>(List.of(bytes("in-array-array")))));
        Map<String, Object> headers = new HashMap<>(Map.of("long-string", longString("top"), "bytes", bytes("top"),
                "date", new Date(2_000), "table", table, "array", array, "number", 7));
        return new AMQP.BasicProperties.Builder().contentType("text/plain").timestamp(new Date(1_000)).headers(headers).build();
    }

    private static void changeInPlace(AMQP.BasicProperties properties, byte[] body) {
        Arrays.fill(body, (byte) 'X');
        properties.getTimestamp().setTime(0);
        // The headers map itself is unmodifiable, the values in it are not
        properties.getHeaders().values().forEach(RabbitMqLocalRetriesTest::changeInPlace);
    }

    @SuppressWarnings("unchecked")
    private static void changeInPlace(Object value) {
        if (value instanceof LongString longString) {
            Arrays.fill(longString.getBytes(), (byte) 'X');
        } else if (value instanceof byte[] bytes) {
            Arrays.fill(bytes, (byte) 'X');
        } else if (value instanceof Date date) {
            date.setTime(0);
        } else if (value instanceof Map<?, ?> table) {
            table.values().forEach(RabbitMqLocalRetriesTest::changeInPlace);
            ((Map<String, Object>) table).put("added", 1);
        } else if (value instanceof List<?> array) {
            array.forEach(RabbitMqLocalRetriesTest::changeInPlace);
            ((List<Object>) array).add(1);
        }
    }

    private static Map<String, Object> rendered(AMQP.BasicProperties properties) {
        return Map.of("contentType", properties.getContentType(), "timestamp", properties.getTimestamp().getTime(),
                "headers", rendered((Object) properties.getHeaders()));
    }

    // A copy comparable by equals, which a byte array is not
    private static Object rendered(Object value) {
        if (value instanceof LongString longString) {
            return "long string " + longString;
        } else if (value instanceof byte[] bytes) {
            return "bytes " + new String(bytes, StandardCharsets.UTF_8);
        } else if (value instanceof Date date) {
            return "date " + date.getTime();
        } else if (value instanceof Map<?, ?> table) {
            Map<Object, Object> rendered = new TreeMap<>();
            table.forEach((name, element) -> rendered.put(name, rendered(element)));
            return rendered;
        } else if (value instanceof List<?> array) {
            return array.stream().map(RabbitMqLocalRetriesTest::rendered).toList();
        }
        return value;
    }

    private static LongString longString(String value) {
        return LongStringHelper.asLongString(value);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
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
