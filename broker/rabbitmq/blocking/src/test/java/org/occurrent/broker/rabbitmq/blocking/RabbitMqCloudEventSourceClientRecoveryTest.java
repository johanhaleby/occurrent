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
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.ConnectionParams;
import com.rabbitmq.client.impl.FrameHandler;
import com.rabbitmq.client.impl.recovery.RecoveryAwareAMQConnection;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class RabbitMqCloudEventSourceClientRecoveryTest extends AbstractRabbitMqSourceNioShutdownTest {

    @Override
    protected Source buildSource(Connection connection, ScheduledExecutorService scheduler) {
        var model = new PushSubscriptionModel(DataFieldReader.refusing());
        var source = RabbitMqCloudEventSource.builder(connection, model, "test-queue")
                .declareTopology(false)
                .pollScheduler(() -> scheduler)
                .build();
        return new Source(source::status, source);
    }

    @Test
    void a_wrapped_connection_keeps_its_source_open_when_the_client_grants_one_delegate_recovery() throws Exception {
        ClientShutdown client = new ClientShutdown();
        AtomicInteger decisions = new AtomicInteger();
        try (RabbitMqCloudEventSource source = client.buildSource()) {
            client.closeDelegate(true, close -> decisions.incrementAndGet() == 1);
            client.poll();

            assertThat(source.status()).as("source after the client reopened its channel").isEqualTo(RabbitMqSourceStatus.OPEN);
            assertThat(decisions).hasValue(1);
        }
    }

    @Test
    void a_source_stops_when_the_client_declines_to_recover_a_broker_close() throws Exception {
        ClientShutdown client = new ClientShutdown();
        try (RabbitMqCloudEventSource source = client.buildSource()) {
            client.closeDelegate(false, close -> false);
            client.poll();

            assertThat(source.status()).as("source after the client kept its channel closed").isEqualTo(RabbitMqSourceStatus.STOPPED);
        }
    }

    @Test
    void a_source_stops_on_a_rejected_close_when_only_its_channel_listener_saw_the_shutdown() throws Exception {
        ClientShutdown client = new ClientShutdown();
        // A recovery can copy the connection's listeners before the source registers its listener on the old delegate.
        doNothing().when(client.connection).addShutdownListener(any(ShutdownListener.class));
        try (RabbitMqCloudEventSource source = client.buildSource()) {
            client.closeDelegate(false, close -> false);
            client.poll();

            assertThat(source.status()).as("source after the client kept its channel closed").isEqualTo(RabbitMqSourceStatus.STOPPED);
        }
    }

    // Uses the client's real shutdown callbacks. The callback in place of its recovery loop can reopen
    // the channel without a socket. The Testcontainers suites cover the full recovery and redelivery.
    private static final class ClientShutdown {
        private final RecoveryAwareAMQConnection delegate;
        private final Connection connection;
        private final Channel channel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
        private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        private final AtomicReference<ShutdownSignalException> channelClose = new AtomicReference<>();

        private ClientShutdown() throws IOException {
            ConnectionParams params = new ConnectionParams();
            params.setClientProperties(Map.of());
            delegate = new RecoveryAwareAMQConnection(params, mock(FrameHandler.class));
            connection = mock(Connection.class, delegatesTo(delegate));
            doReturn(Optional.of(channel)).when(connection).openChannel();
            when(channel.getCloseReason()).thenAnswer(call -> channelClose.get());
        }

        private RabbitMqCloudEventSource buildSource() {
            return RabbitMqCloudEventSource.builder(connection, new PushSubscriptionModel(DataFieldReader.refusing()), "test-queue")
                    .declareTopology(false)
                    .pollScheduler(() -> scheduler)
                    .build();
        }

        private void closeDelegate(boolean initiatedByApplication, Predicate<ShutdownSignalException> condition) {
            ShutdownSignalException signal = new ShutdownSignalException(true, initiatedByApplication, null, delegate);
            delegate.addRecoveryCanBeginListener(close -> {
                if (condition.test(close)) {
                    channelClose.set(null);
                }
            });
            channelClose.set(signal);
            assertThat(delegate.setShutdownCauseIfOpen(signal)).isTrue();
            ArgumentCaptor<ShutdownListener> listener = ArgumentCaptor.forClass(ShutdownListener.class);
            verify(channel).addShutdownListener(listener.capture());
            listener.getValue().shutdownCompleted(signal);
            delegate.doFinalShutdown();
        }

        private void poll() {
            ArgumentCaptor<Runnable> poll = ArgumentCaptor.forClass(Runnable.class);
            verify(scheduler).scheduleWithFixedDelay(poll.capture(), eq(0L), anyLong(), eq(MILLISECONDS));
            poll.getValue().run();
        }
    }
}
