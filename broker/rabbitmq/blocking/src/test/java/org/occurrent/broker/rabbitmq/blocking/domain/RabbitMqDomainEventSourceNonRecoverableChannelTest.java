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

package org.occurrent.broker.rabbitmq.blocking.domain;

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.ChannelN;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.broker.rabbitmq.blocking.ThreadSafeListAppender;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * A source stops on its next poll when a close ends its channel for good, which depends on the kind of channel and on
 * the close. It warns when it's built on a channel that a recovery underneath may reopen without telling it.
 */
class RabbitMqDomainEventSourceNonRecoverableChannelTest {

    private static final String QUEUE = "queue-of-the-non-recoverable-channel-test";

    private final ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
    private final ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();

    @BeforeEach
    void captureLog() {
        logged.start();
        sourceLog.addAppender(logged);
        sourceLog.setLevel(Level.WARN);
    }

    @AfterEach
    void releaseLog() {
        sourceLog.detachAppender(logged);
        sourceLog.setLevel(null);
    }

    @ParameterizedTest
    @MethodSource("closesThatEndTheChannelForGood")
    void a_close_that_ends_the_channel_for_good_stops_an_idle_source_on_the_next_poll(Channel channel, ShutdownSignalException close) throws Exception {
        RabbitMqDomainEventSource<Object> source = sourceOn(channel);

        channelShutDown(channel, close);
        poll(source);

        verify(channel).close();
    }

    @Test
    void a_connection_close_the_client_recovers_from_does_not_stop_an_idle_source_on_a_wrapper_channel_and_it_keeps_consuming() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqDomainEventSource<Object> source = sourceOn(channel);

        channelShutDown(channel, new ShutdownSignalException(true, false, null, mock(Connection.class)));
        poll(source);

        verify(channel, never()).close();
        verify(channel).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
    }

    @Test
    void building_a_source_on_a_wrapper_channel_warns_with_the_queue() throws Exception {
        RabbitMqDomainEventSource<Object> source = built(mock(Channel.class));
        try {
            assertThat(wrapperWarnings()).singleElement().satisfies(event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage()).contains("\"" + QUEUE + "\"");
            });
        } finally {
            source.close();
        }
    }

    @Test
    void building_a_source_on_a_recoverable_channel_does_not_warn_about_it() throws Exception {
        RabbitMqDomainEventSource<Object> source = built(mock(AutorecoveringConnection.class),
                mock(Channel.class, withSettings().extraInterfaces(Recoverable.class)));
        try {
            assertThat(wrapperWarnings()).isEmpty();
        } finally {
            source.close();
        }
    }

    @Test
    void building_a_source_on_the_clients_own_channel_does_not_warn_about_it() throws Exception {
        RabbitMqDomainEventSource<Object> source = built(mock(ChannelN.class));
        try {
            assertThat(wrapperWarningsOfEitherWording()).isEmpty();
        } finally {
            source.close();
        }
    }

    private static Stream<Arguments> closesThatEndTheChannelForGood() {
        return Stream.of(
                argumentSet("a Recoverable channel and a close of the channel alone",
                        mock(Channel.class, withSettings().extraInterfaces(Recoverable.class)), new ShutdownSignalException(false, false, null, mock(Channel.class))),
                argumentSet("the client's own channel and a dropped connection",
                        mock(ChannelN.class), new ShutdownSignalException(true, false, null, mock(Connection.class))),
                argumentSet("a wrapper channel and a close of the channel alone",
                        mock(Channel.class), new ShutdownSignalException(false, false, null, mock(Channel.class))),
                argumentSet("a wrapper channel and a connection close by the application",
                        mock(Channel.class), new ShutdownSignalException(true, true, null, mock(Connection.class)))
        );
    }

    private List<ILoggingEvent> wrapperWarnings() {
        return logged.list.stream()
                .filter(event -> event.getFormattedMessage().contains("which is neither Recoverable nor the client's own channel"))
                .toList();
    }

    private List<ILoggingEvent> wrapperWarningsOfEitherWording() {
        return logged.list.stream()
                .filter(event -> event.getFormattedMessage().contains("which is neither Recoverable nor the client's own channel")
                        || event.getFormattedMessage().contains("isn't Recoverable"))
                .toList();
    }

    private static RabbitMqDomainEventSource<Object> built(Channel channel) throws Exception {
        return built(mock(Connection.class), channel);
    }

    private static RabbitMqDomainEventSource<Object> built(Connection connection, Channel channel) throws Exception {
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenReturn("consumer-tag-1");
        return RabbitMqDomainEventSource.builder(connection, feed(), QUEUE)
                .declareTopology(false)
                .pollInterval(Duration.ofMinutes(1))
                .build();
    }

    private static RabbitMqDomainEventSource<Object> sourceOn(Channel channel) {
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceNonRecoverableChannelTest.class));
        return new RabbitMqDomainEventSource<>(feed(), channel, QUEUE, 1, Duration.ofMinutes(1), failureAction, Duration.ofSeconds(1));
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<Object> feed() {
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        return feed;
    }

    // Calls every shutdown listener the source added to the channel, the way the client does when the channel closes
    private static void channelShutDown(Channel channel, ShutdownSignalException cause) {
        ArgumentCaptor<ShutdownListener> listeners = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel, atLeastOnce()).addShutdownListener(listeners.capture());
        listeners.getAllValues().forEach(listener -> listener.shutdownCompleted(cause));
    }

    private static void poll(RabbitMqDomainEventSource<Object> source) throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqDomainEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }
}
