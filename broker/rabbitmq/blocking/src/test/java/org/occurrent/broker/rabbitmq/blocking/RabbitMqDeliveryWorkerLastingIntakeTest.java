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
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker.Settlement.HELD;
import static org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker.Settlement.SETTLED;

/**
 * An intake that does not end at a shutdown is for a consumer the source leaves for the client to recover. A shutdown
 * drops what the intake handed over before it, and the intake goes on with what comes after.
 */
@DisplayName("RabbitMqDeliveryWorkerLastingIntake")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDeliveryWorkerLastingIntakeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("lasting-intake-worker", "queue", LoggerFactory.getLogger(RabbitMqDeliveryWorkerLastingIntakeTest.class));
    private final Channel channel = mock(Channel.class);

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(2));
    }

    @Test
    void a_held_delivery_and_the_one_behind_it_are_dropped_by_a_shutdown() {
        // Given
        worker.discardOnShutdown(channel);
        RabbitMqDeliveryWorker.Intake intake = worker.intake(channel, false);
        List<String> attempted = new CopyOnWriteArrayList<>();
        intake.submit(delivery(1), d -> {
            attempted.add("held");
            return HELD;
        });
        intake.submit(delivery(2), d -> {
            attempted.add("behind-the-held-one");
            return SETTLED;
        });
        await().atMost(TIMEOUT).until(() -> attempted.size() == 1);

        // When
        shutDown();
        worker.retryHeld();

        // Then
        await().atMost(TIMEOUT).until(worker::isIdle);
        assertThat(attempted).containsExactly("held");
    }

    @Test
    void a_delivery_submitted_after_the_shutdown_is_attempted() {
        // Given
        worker.discardOnShutdown(channel);
        RabbitMqDeliveryWorker.Intake intake = worker.intake(channel, false);
        List<String> attempted = new CopyOnWriteArrayList<>();
        intake.submit(delivery(1), d -> {
            attempted.add("before-the-shutdown");
            return SETTLED;
        });
        await().atMost(TIMEOUT).until(() -> attempted.size() == 1);

        // When
        shutDown();
        intake.submit(delivery(2), d -> {
            attempted.add("after-the-shutdown");
            return SETTLED;
        });

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("before-the-shutdown", "after-the-shutdown"));
    }

    @Test
    void a_delivery_submitted_after_a_second_shutdown_is_attempted_too() {
        // Given
        worker.discardOnShutdown(channel);
        RabbitMqDeliveryWorker.Intake intake = worker.intake(channel, false);
        List<String> attempted = new CopyOnWriteArrayList<>();
        shutDown();
        shutDown();

        // When
        intake.submit(delivery(1), d -> {
            attempted.add("after-two-shutdowns");
            return SETTLED;
        });

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("after-two-shutdowns"));
    }

    @Test
    void a_tag_is_not_dropped_after_a_shutdown_of_a_channel_that_is_not_the_clients_own() {
        // Given
        worker.discardOnShutdown(channel);
        List<Long> ran = new CopyOnWriteArrayList<>();
        shutDown();

        // When
        worker.submit(1L, () -> ran.add(1L));

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ran).containsExactly(1L));
    }

    private void shutDown() {
        ArgumentCaptor<ShutdownListener> listener = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel).addShutdownListener(listener.capture());
        listener.getValue().shutdownCompleted(mock(ShutdownSignalException.class));
    }

    private static Delivery delivery(long deliveryTag) {
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"), new BasicProperties(), new byte[0]);
    }
}
