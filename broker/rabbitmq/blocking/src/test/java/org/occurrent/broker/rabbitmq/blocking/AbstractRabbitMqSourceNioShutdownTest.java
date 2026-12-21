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
import com.rabbitmq.client.impl.AMQCommand;
import com.rabbitmq.client.impl.AMQConnection;
import com.rabbitmq.client.impl.AMQImpl;
import com.rabbitmq.client.impl.ConnectionParams;
import com.rabbitmq.client.impl.DefaultCredentialsProvider;
import com.rabbitmq.client.impl.nio.NioLoop;
import com.rabbitmq.client.impl.nio.NioParams;
import com.rabbitmq.client.impl.nio.SocketChannelFrameHandler;
import com.rabbitmq.client.impl.nio.SocketChannelFrameHandlerState;
import com.rabbitmq.client.impl.recovery.RecoveryAwareAMQConnection;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

public abstract class AbstractRabbitMqSourceNioShutdownTest {

    @Test
    protected void reports_awaiting_shutdown_when_nio_final_shutdown_dispatch_is_rejected() throws Exception {
        ClientShutdown client = new ClientShutdown();
        AtomicInteger recoveries = new AtomicInteger();
        client.delegate.addRecoveryCanBeginListener(close -> recoveries.incrementAndGet());

        try (Source source = buildSource(client.connection, client.scheduler)) {
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
            client.brokerClose();
            client.rejectShutdownDispatch();
            client.poll();

            assertThat(recoveries).hasValue(0);
            assertThat(source.status().name()).as("status when NioLoop could not dispatch final shutdown")
                    .isEqualTo("AWAITING_SHUTDOWN");
        }
    }

    @Test
    protected void reports_awaiting_shutdown_when_listener_registration_itself_reports_the_close() throws Exception {
        ClientShutdown client = new ClientShutdown();
        doAnswer(call -> {
            client.brokerClose();
            client.rejectShutdownDispatch();
            client.delegate.addShutdownListener(call.getArgument(0));
            return null;
        }).when(client.connection).addShutdownListener(any(ShutdownListener.class));

        try (Source source = buildSource(client.connection, client.scheduler)) {
            client.poll();

            assertThat(source.status().name()).as("status after registering on a closed delegate").isEqualTo("AWAITING_SHUTDOWN");
        }
    }

    @Test
    protected void reports_open_while_dispatched_shutdown_is_running_recovery() throws Exception {
        ClientShutdown client = new ClientShutdown();
        AtomicReference<Runnable> queuedShutdown = new AtomicReference<>();
        doAnswer(call -> {
            queuedShutdown.set(call.getArgument(0));
            return null;
        }).when(client.executor).execute(any());

        try (Source source = buildSource(client.connection, client.scheduler)) {
            client.delegate.addRecoveryCanBeginListener(close -> {
                client.poll();
                assertThat(source.status()).as("status while the recovery callback is still running")
                        .isEqualTo(RabbitMqSourceStatus.OPEN);
                client.channelClose.set(null);
            });
            client.brokerClose();
            client.nio.dispatch();

            assertThat(source.status().name()).isEqualTo("AWAITING_SHUTDOWN");
            queuedShutdown.get().run();
            client.poll();

            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        }
    }

    protected abstract Source buildSource(Connection connection, ScheduledExecutorService scheduler);

    public record Source(Supplier<RabbitMqSourceStatus> readStatus, AutoCloseable source) implements AutoCloseable {
        RabbitMqSourceStatus status() {
            return readStatus.get();
        }

        @Override
        public void close() throws Exception {
            source.close();
        }
    }

    private static final class ClientShutdown {
        private final ExecutorService executor = mock(ExecutorService.class);
        private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        private final Channel channel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
        private final AtomicReference<ShutdownSignalException> channelClose = new AtomicReference<>();
        private final RecoveryAwareAMQConnection delegate;
        private final Connection connection;
        private final ShutdownDispatch nio;

        private ClientShutdown() throws IOException, ReflectiveOperationException {
            ConnectionParams params = new ConnectionParams();
            params.setClientProperties(Map.of());
            params.setCredentialsProvider(new DefaultCredentialsProvider("guest", "guest"));
            params.setShutdownExecutor(mock(ExecutorService.class));
            delegate = new RecoveryAwareAMQConnection(params, mock(SocketChannelFrameHandler.class));
            // The client normally installs the heartbeat sender when it opens a socket.
            Field heartbeatSender = AMQConnection.class.getDeclaredField("_heartbeatSender");
            heartbeatSender.setAccessible(true);
            heartbeatSender.set(delegate, mock(heartbeatSender.getType()));
            connection = mock(Connection.class, delegatesTo(delegate));
            doReturn(Optional.of(channel)).when(connection).openChannel();
            when(channel.getCloseReason()).thenAnswer(call -> channelClose.get());
            nio = new ShutdownDispatch(executor, delegate);
        }

        private void brokerClose() {
            delegate.handleConnectionClose(new AMQCommand(new AMQImpl.Connection.Close(320, "test broker close", 0, 0)));
            assertThat(delegate.hasBrokerInitiatedShutdown()).isTrue();
            ShutdownSignalException close = delegate.getCloseReason();
            channelClose.set(close);
            ArgumentCaptor<ShutdownListener> listener = ArgumentCaptor.forClass(ShutdownListener.class);
            verify(channel).addShutdownListener(listener.capture());
            listener.getValue().shutdownCompleted(close);
        }

        private void rejectShutdownDispatch() {
            doThrow(new RejectedExecutionException("test shutdown executor is full")).when(executor).execute(any());
            RejectedExecutionException rejection = catchThrowableOfType(RejectedExecutionException.class, nio::dispatch);
            assertThat(rejection).hasMessage("test shutdown executor is full");
            nio.handleRejectedDispatch(rejection);
        }

        private void poll() {
            ArgumentCaptor<Runnable> poll = ArgumentCaptor.forClass(Runnable.class);
            verify(scheduler).scheduleWithFixedDelay(poll.capture(), eq(0L), anyLong(), eq(MILLISECONDS));
            poll.getValue().run();
        }
    }

    private static final class ShutdownDispatch extends NioLoop {
        private final SocketChannelFrameHandlerState state = mock(SocketChannelFrameHandlerState.class);

        private ShutdownDispatch(ExecutorService executor, RecoveryAwareAMQConnection delegate) {
            super(new NioParams().setConnectionShutdownExecutor(executor), null);
            when(state.getConnection()).thenReturn(delegate);
        }

        private void dispatch() {
            dispatchShutdownToConnection(state);
        }

        private void handleRejectedDispatch(RejectedExecutionException rejection) {
            handleIoError(state, rejection);
        }
    }
}
