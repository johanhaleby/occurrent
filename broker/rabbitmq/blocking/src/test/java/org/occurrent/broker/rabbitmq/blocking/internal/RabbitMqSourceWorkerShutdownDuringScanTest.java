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
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker.Settlement.SETTLED;
import static org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker.Settlement.UNCERTAIN;

/**
 * A shutdown of the channel that lands while the worker drops the deliveries a shutdown left in order, after it has
 * looked at the head and before it scans the rest. The head held as {@link RabbitMqSourceWorker.Settlement#UNCERTAIN}
 * is dropped by the scan, and must not keep blocking the deliveries submitted after the shutdown.
 */
class RabbitMqSourceWorkerShutdownDuringScanTest {

    private final RabbitMqSourceWorker worker = new RabbitMqSourceWorker("shutdown-during-scan-worker", "queue", LoggerFactory.getLogger(RabbitMqSourceWorkerShutdownDuringScanTest.class));

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(2));
    }

    @Test
    void a_shutdown_landing_between_the_look_at_the_head_and_the_scan_does_not_leave_the_dropped_head_blocking_later_deliveries() throws Exception {
        // Given
        Channel channel = mock(Channel.class);
        worker.discardOnShutdown(channel);
        ArgumentCaptor<ShutdownListener> shutdownListener = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel).addShutdownListener(shutdownListener.capture());
        ShutdownOnNextScan inOrder = new ShutdownOnNextScan(shutdownListener.getValue());
        replaceInOrder(inOrder);
        RabbitMqSourceWorker.Intake intake = worker.intake(channel);
        List<Long> attempted = new CopyOnWriteArrayList<>();
        CountDownLatch secondAttempted = new CountDownLatch(1);

        // When
        intake.submit(delivery(1), d -> {
            attempted.add(1L);
            // The worker's next pass looks at this head, now held as UNCERTAIN, and then scans
            inOrder.arm();
            return UNCERTAIN;
        });
        assertThat(inOrder.shutdownFired.await(5, SECONDS)).as("the shutdown landed during the scan").isTrue();
        intake.submit(delivery(2), d -> {
            attempted.add(2L);
            secondAttempted.countDown();
            return SETTLED;
        });

        // Then
        assertThat(secondAttempted.await(5, SECONDS)).as("the delivery submitted after the shutdown is attempted, attempted: %s", attempted).isTrue();
        assertThat(attempted).containsExactly(1L, 2L);
    }

    // Reflection, since inOrder is private and the shutdown must land exactly between the head check and the scan
    private void replaceInOrder(ArrayDeque<?> replacement) throws ReflectiveOperationException {
        Field inOrder = RabbitMqSourceWorker.class.getDeclaredField("inOrder");
        inOrder.setAccessible(true);
        inOrder.set(worker, replacement);
    }

    private static Delivery delivery(long deliveryTag) {
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"), new BasicProperties(), new byte[0]);
    }

    private static final class ShutdownOnNextScan extends ArrayDeque<Object> {
        private final transient ShutdownListener shutdownListener;
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CountDownLatch shutdownFired = new CountDownLatch(1);

        private ShutdownOnNextScan(ShutdownListener shutdownListener) {
            this.shutdownListener = shutdownListener;
        }

        void arm() {
            armed.set(true);
        }

        @Override
        public Iterator<Object> iterator() {
            if (armed.compareAndSet(true, false)) {
                shutdownListener.shutdownCompleted(mock(ShutdownSignalException.class));
                shutdownFired.countDown();
            }
            return super.iterator();
        }
    }
}
