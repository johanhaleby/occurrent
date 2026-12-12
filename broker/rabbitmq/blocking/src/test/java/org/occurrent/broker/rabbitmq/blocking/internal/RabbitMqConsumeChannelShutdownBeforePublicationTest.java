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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumeChannel.Reopen;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A channel the source opened to replace its own can be shut down by the broker before the source has published it.
 * That shutdown reaches the source's reaction to a channel shutdown once, the same as one after publication, so the
 * source stops or reopens instead of staying open with no consumer.
 */
class RabbitMqConsumeChannelShutdownBeforePublicationTest {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqConsumeChannelShutdownBeforePublicationTest.class);
    private static final String QUEUE = "queue";

    private final RabbitMqSourceWorker worker = new RabbitMqSourceWorker("shutdown-before-publication", QUEUE, log);
    private final RabbitMqConsumerRecovery recovery = new RabbitMqConsumerRecovery(new AtomicReference<>(), QUEUE, log);
    private final List<ShutdownSignalException> reported = new CopyOnWriteArrayList<>();
    private final Channel first = mock(Channel.class);
    private final Channel replacement = mock(Channel.class);
    private final List<ShutdownListener> replacementListeners = new CopyOnWriteArrayList<>();
    private final ShutdownSignalException brokerShutdown = new ShutdownSignalException(true, false, null, replacement);
    private final RabbitMqConsumeChannel channels = new RabbitMqConsumeChannel(first, QUEUE, log, 3, worker,
            new RabbitMqConsumeChannelGuard(QUEUE, log, recovery), recovery, reported::add);

    RabbitMqConsumeChannelShutdownBeforePublicationTest() throws IOException {
        Connection connection = mock(Connection.class);
        when(connection.openChannel()).thenReturn(Optional.of(replacement));
        channels.attachTo(connection);
    }

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(2));
    }

    @Test
    void a_broker_shutdown_of_the_new_channel_before_the_source_installs_its_shutdown_listener_reaches_the_source_once() throws Exception {
        // Given
        AtomicBoolean shutDown = new AtomicBoolean();
        doAnswer(invocation -> {
            shutDown.set(true);
            return null;
        }).when(replacement).basicQos(3);
        // The client calls a listener added to a channel that has already shut down at once
        doAnswer(invocation -> {
            ShutdownListener listener = invocation.getArgument(0);
            replacementListeners.add(listener);
            if (shutDown.get()) {
                listener.shutdownCompleted(brokerShutdown);
            }
            return null;
        }).when(replacement).addShutdownListener(any());

        // When
        Reopen reopen = channels.reopenOnceDrained();

        // Then
        assertThat(reopen).as("reopen").isEqualTo(Reopen.REOPENED);
        assertThat(reported).as("channel shutdowns that reached the source").containsExactly(brokerShutdown);
    }

    @Test
    void a_broker_shutdown_of_the_new_channel_after_the_source_installed_its_listener_and_before_it_published_the_channel_reaches_the_source_once() throws Exception {
        // Given
        doAnswer(invocation -> replacementListeners.add(invocation.getArgument(0))).when(replacement).addShutdownListener(any());
        // Taken at basicQos, so the poll waits for the lock once its listener is installed, and the shutdown comes then
        RabbitMqRecoveryLockHolder shutdown = new RabbitMqRecoveryLockHolder(recovery,
                () -> replacementListeners.forEach(listener -> listener.shutdownCompleted(brokerShutdown)));
        doAnswer(invocation -> {
            shutdown.takeLock();
            return null;
        }).when(replacement).basicQos(3);

        // When
        Reopen reopen = channels.reopenOnceDrained();

        // Then
        shutdown.join();
        assertThat(reopen).as("reopen").isEqualTo(Reopen.REOPENED);
        assertThat(reported).as("channel shutdowns that reached the source").containsExactly(brokerShutdown);
    }
}
