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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.withSettings;

@DisplayName("RabbitMqDeliveryWorkerShutdownListener")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDeliveryWorkerShutdownListenerTest {

    @Nested
    @DisplayName("when the channel is any channel")
    class When_the_channel_is_any_channel {

        @Test
        void discardOnShutdown_adds_exactly_one_recovery_listener() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();

            // When
            worker.discardOnShutdown(channel);

            // Then
            then(channel).should(times(1)).addShutdownListener(any());
        }

        @Test
        void the_listener_stays_on_the_channel_until_the_worker_stops() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();

            // When
            worker.discardOnShutdown(channel);

            // Then
            then(channel).should(never()).removeShutdownListener(any());
        }

        @Test
        @SuppressWarnings("deprecation")
        void the_deprecated_discardOnRecovery_adds_one_shutdown_listener_that_drops_the_held_head_and_that_stop_removes() throws Exception {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();
            RabbitMqDeliveryWorker.Intake intake = worker.intake(channel, true);
            CountDownLatch headHeld = new CountDownLatch(1);
            AtomicInteger attempts = new AtomicInteger();

            // When
            worker.discardOnRecovery(channel);
            ShutdownListener added = addedListener(channel);
            intake.submit(delivery(1L), d -> {
                attempts.incrementAndGet();
                headHeld.countDown();
                return RabbitMqDeliveryWorker.Settlement.HELD;
            });
            assertThat(headHeld.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(worker.isIdle()).as("the head is held").isFalse();
            added.shutdownCompleted(mock(ShutdownSignalException.class));
            worker.retryHeld();

            // Then
            await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
            worker.stop(Duration.ofSeconds(1));
            assertAll(
                    () -> then(channel).should(times(1)).addShutdownListener(any()),
                    () -> assertThat(attempts).as("the dropped head is not attempted again").hasValue(1),
                    () -> then(channel).should(times(1)).removeShutdownListener(added)
            );
        }

        @Test
        void stopAcceptingWork_removes_the_very_listener_it_added_once() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();
            worker.discardOnShutdown(channel);
            ShutdownListener added = addedListener(channel);

            // When
            worker.stopAcceptingWork();

            // Then
            then(channel).should(times(1)).removeShutdownListener(added);
        }

        @Test
        void stopping_again_does_not_remove_the_listener_a_second_time() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();
            worker.discardOnShutdown(channel);
            worker.stopAcceptingWork();

            // When
            worker.stopAcceptingWork();
            worker.stop(Duration.ofSeconds(1));

            // Then
            then(channel).should(times(1)).removeShutdownListener(any());
        }

        @Test
        void stop_removes_the_very_listener_it_added_once() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();
            worker.discardOnShutdown(channel);
            ShutdownListener added = addedListener(channel);

            // When
            worker.stop(Duration.ofSeconds(1));

            // Then
            then(channel).should(times(1)).removeShutdownListener(added);
        }

        @Test
        void discardOnShutdown_after_the_worker_stopped_adds_no_listener() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();
            worker.stopAcceptingWork();

            // When
            worker.discardOnShutdown(channel);

            // Then
            then(channel).should(never()).addShutdownListener(any());
        }

        @Test
        void stop_removes_the_listener_of_each_channel_the_worker_was_given() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel first = channel();
            Channel second = channel();
            worker.discardOnShutdown(first);
            worker.discardOnShutdown(second);
            ShutdownListener addedToFirst = addedListener(first);
            ShutdownListener addedToSecond = addedListener(second);

            // When
            worker.stop(Duration.ofSeconds(1));

            // Then
            then(first).should(times(1)).removeShutdownListener(addedToFirst);
            then(second).should(times(1)).removeShutdownListener(addedToSecond);
        }

        @Test
        void stopAcceptingWork_still_removes_the_second_listener_when_removing_the_first_throws() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel first = channel();
            Channel second = channel();
            worker.discardOnShutdown(first);
            worker.discardOnShutdown(second);
            ShutdownListener addedToSecond = addedListener(second);
            doThrow(new IllegalStateException("channel closed")).when(first).removeShutdownListener(any());

            // When
            catchThrowable(worker::stopAcceptingWork);

            // Then
            then(second).should(times(1)).removeShutdownListener(addedToSecond);
        }

        @Test
        void stopAcceptingWork_throws_the_failure_of_the_removal_that_failed() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel first = channel();
            Channel second = channel();
            worker.discardOnShutdown(first);
            worker.discardOnShutdown(second);
            IllegalStateException failure = new IllegalStateException("channel closed");
            doThrow(failure).when(first).removeShutdownListener(any());

            // When
            Throwable thrown = catchThrowable(worker::stopAcceptingWork);

            // Then
            assertThat(thrown).isSameAs(failure);
        }

        @Test
        void stop_still_waits_for_a_running_delivery_when_removing_a_listener_throws_and_then_throws_that_failure() throws Exception {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = channel();
            worker.discardOnShutdown(channel);
            IllegalStateException failure = new IllegalStateException("channel closed");
            doThrow(failure).when(channel).removeShutdownListener(any());
            CountDownLatch started = new CountDownLatch(1);
            AtomicBoolean finished = new AtomicBoolean();
            worker.submit(1L, () -> {
                started.countDown();
                try {
                    Thread.sleep(300);
                    finished.set(true);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

            // When
            Throwable thrown = catchThrowable(() -> worker.stop(Duration.ofSeconds(5)));

            // Then
            assertThat(finished).as("the delivery had finished when stop threw").isTrue();
            assertThat(thrown).isSameAs(failure);
        }
    }

    @Nested
    @DisplayName("when the channel can also recover")
    class When_the_channel_can_also_recover {

        @Test
        void discardOnShutdown_adds_a_shutdown_listener_and_no_recovery_listener() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = recoverableChannel();

            // When
            worker.discardOnShutdown(channel);

            // Then
            assertAll(
                    () -> then(channel).should(times(1)).addShutdownListener(any()),
                    () -> then(recoverable(channel)).should(never()).addRecoveryListener(any())
            );
        }

        @Test
        void stop_removes_the_shutdown_listener_and_touches_no_recovery_listener() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = recoverableChannel();
            worker.discardOnShutdown(channel);
            ShutdownListener added = addedListener(channel);

            // When
            worker.stop(Duration.ofSeconds(1));

            // Then
            assertAll(
                    () -> then(channel).should(times(1)).removeShutdownListener(added),
                    () -> then(recoverable(channel)).should(never()).removeRecoveryListener(any())
            );
        }
    }

    @Nested
    @DisplayName("when the channel cannot recover")
    class When_the_channel_cannot_recover {

        @Test
        void discardOnShutdown_adds_a_shutdown_listener_all_the_same() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = mock(Channel.class);

            // When
            worker.discardOnShutdown(channel);

            // Then
            then(channel).should(times(1)).addShutdownListener(any());
        }

        @Test
        void stop_removes_that_listener_and_completes() {
            // Given
            RabbitMqDeliveryWorker worker = worker();
            Channel channel = mock(Channel.class);
            worker.discardOnShutdown(channel);
            ShutdownListener added = addedListener(channel);

            // When
            Throwable thrown = catchThrowable(() -> worker.stop(Duration.ofSeconds(1)));

            // Then
            assertAll(
                    () -> assertThat(thrown).isNull(),
                    () -> then(channel).should(times(1)).removeShutdownListener(added)
            );
        }
    }

    private static RabbitMqDeliveryWorker worker() {
        return new RabbitMqDeliveryWorker("shutdown-listener-test", "queue", LoggerFactory.getLogger(RabbitMqDeliveryWorkerShutdownListenerTest.class));
    }

    private static Delivery delivery(long deliveryTag) {
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"), new BasicProperties(), new byte[0]);
    }

    private static Channel channel() {
        return mock(Channel.class);
    }

    private static Channel recoverableChannel() {
        return mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
    }

    private static Recoverable recoverable(Channel channel) {
        return (Recoverable) channel;
    }

    private static ShutdownListener addedListener(Channel channel) {
        ArgumentCaptor<ShutdownListener> captor = ArgumentCaptor.forClass(ShutdownListener.class);
        then(channel).should().addShutdownListener(captor.capture());
        return captor.getValue();
    }
}
