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

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.AMQImpl;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.ConsumerRecoveryListener;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A mocked {@link AutorecoveringConnection} whose {@code openChannel()} hands out a new mocked
 * {@link AutorecoveringChannel} on every call, the way a source opens its first channel and every channel it reopens
 * on, and a poll scheduler that runs the source's poll only when a test calls {@link #poll()}. Each channel keeps the
 * client's records of its consumers in {@code getRecordedConsumers()}, calls its consumers and shutdown listeners back
 * on {@code close()}, and fails a cancel of a consumer the broker cancelled with {@code Unknown consumerTag}. Public so
 * the twin tests in {@code .domain} use it too.
 */
public final class RabbitMqHandPolledConnection {

    private final AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
    private final ScheduledExecutorService pollScheduler = mock(ScheduledExecutorService.class);
    private final Map<String, RecordedConsumer> recordedConsumers = new ConcurrentHashMap<>();
    private final List<FakeChannel> channels = new CopyOnWriteArrayList<>();
    private final Set<Integer> unansweredConsumes = ConcurrentHashMap.newKeySet();
    private final Map<Integer, Runnable> beforeConsumeReturns = new ConcurrentHashMap<>();
    private final Map<Integer, Runnable> beforeIsOpenAnswers = new ConcurrentHashMap<>();
    private final AtomicInteger channelsOpened = new AtomicInteger();
    private final AtomicInteger openChannelFailuresLeft = new AtomicInteger();
    private final AtomicInteger consumerTags = new AtomicInteger();
    private Runnable poll;

    public RabbitMqHandPolledConnection() throws IOException {
        when(connection.getRecordedConsumers()).thenReturn(recordedConsumers);
        when(connection.openChannel()).thenAnswer(invocation -> {
            if (openChannelFailuresLeft.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
                throw new IOException("expected, simulates a failing openChannel()");
            }
            return Optional.of(channel(channelsOpened.getAndIncrement()));
        });
    }

    /**
     * The connection to give the builder.
     */
    public AutorecoveringConnection connection() {
        return connection;
    }

    /**
     * The poll scheduler to give the builder.
     */
    public Supplier<ScheduledExecutorService> pollScheduler() {
        return () -> pollScheduler;
    }

    /**
     * Runs the source's poll once on the calling thread.
     */
    public void poll() {
        if (poll == null) {
            ArgumentCaptor<Runnable> scheduled = ArgumentCaptor.forClass(Runnable.class);
            verify(pollScheduler).scheduleWithFixedDelay(scheduled.capture(), anyLong(), anyLong(), any(TimeUnit.class));
            poll = scheduled.getValue();
        }
        poll.run();
    }

    /**
     * The channel {@code openChannel()} hands out at call {@code index}, counted from 0, made ahead of that call when
     * a test wants to stub it first.
     */
    public synchronized AutorecoveringChannel channel(int index) {
        while (channels.size() <= index) {
            channels.add(new FakeChannel(channels.size()));
        }
        return channels.get(index).mock;
    }

    public int channelsOpened() {
        return channelsOpened.get();
    }

    /**
     * Makes every {@code basicConsume} on the channel at {@code index} throw the
     * {@link ChannelContinuationTimeoutException} the client throws once the broker didn't answer within the
     * channel's RPC timeout.
     */
    public RabbitMqHandPolledConnection consumeUnansweredOn(int index) {
        unansweredConsumes.add(index);
        return this;
    }

    /**
     * Runs {@code hook} in the next {@code basicConsume} on the channel at {@code index}, after the consumer got its
     * {@code handleConsumeOk} and before the call returns.
     */
    public RabbitMqHandPolledConnection beforeConsumeReturns(int index, Runnable hook) {
        beforeConsumeReturns.put(index, hook);
        return this;
    }

    /**
     * Runs {@code hook} in the next {@code isOpen()} on the channel at {@code index}, before it answers.
     */
    public RabbitMqHandPolledConnection beforeIsOpenAnswers(int index, Runnable hook) {
        beforeIsOpenAnswers.put(index, hook);
        return this;
    }

    /**
     * Makes the next {@code times} calls of {@code openChannel()} throw an {@link IOException}.
     */
    public RabbitMqHandPolledConnection failNextOpenChannelCalls(int times) {
        openChannelFailuresLeft.set(times);
        return this;
    }

    /**
     * The records the client keeps of the consumers on every channel of the connection, by tag.
     */
    public Map<String, RecordedConsumer> recordedConsumers() {
        return recordedConsumers;
    }

    /**
     * The tags of the consumers registered on the channel at {@code index} that neither a cancel nor a close removed.
     */
    public List<String> consumerTagsOn(int index) {
        channel(index);
        return new ArrayList<>(channels.get(index).consumers.keySet());
    }

    /**
     * Hands a delivery to the consumer registered last on the channel at {@code index}, the way the client's consumer
     * thread does.
     */
    public void deliver(int index, long deliveryTag, AMQP.BasicProperties properties, byte[] body) throws IOException {
        FakeChannel channel = channels.get(index);
        String tag = channel.lastTag();
        channel.consumers.get(tag).handleDelivery(tag, new Envelope(deliveryTag, false, "exchange", "routingKey"), properties, body);
    }

    /**
     * A {@code basic.cancel} from the broker for the consumer registered last on the channel at {@code index}. The
     * client forgets the consumer on the channel and keeps its record of it.
     */
    public void brokerCancels(int index) throws IOException {
        FakeChannel channel = channels.get(index);
        String tag = channel.lastTag();
        Consumer consumer = channel.consumers.remove(tag);
        // The client decodes the tag from the broker's frame
        consumer.handleCancel(new String(tag));
    }

    /**
     * A {@code channel.close} from the broker, such as the 406 PRECONDITION_FAILED RabbitMQ 4.1 sends once a delivery
     * outlived {@code consumer_timeout}, which nothing reopens.
     */
    public void brokerCloses(int index) {
        FakeChannel channel = channels.get(index);
        channel.shutDown(new ShutdownSignalException(false, false,
                new AMQImpl.Channel.Close(406, "PRECONDITION_FAILED - delivery acknowledgement timed out", 60, 80), channel.mock));
    }

    public RecoveryListener recoveryListener() {
        ArgumentCaptor<RecoveryListener> captor = ArgumentCaptor.forClass(RecoveryListener.class);
        verify(connection).addRecoveryListener(captor.capture());
        return captor.getValue();
    }

    public ConsumerRecoveryListener consumerRecoveryListener() {
        ArgumentCaptor<ConsumerRecoveryListener> captor = ArgumentCaptor.forClass(ConsumerRecoveryListener.class);
        verify(connection).addConsumerRecoveryListener(captor.capture());
        return captor.getValue();
    }

    private final class FakeChannel {
        private final int index;
        private final AutorecoveringChannel mock = mock(AutorecoveringChannel.class);
        private final Map<String, Consumer> consumers = Collections.synchronizedMap(new LinkedHashMap<>());
        private final List<ShutdownListener> shutdownListeners = new CopyOnWriteArrayList<>();
        private volatile boolean open = true;

        private FakeChannel(int index) {
            this.index = index;
            try {
                stub();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }

        private void stub() throws Exception {
            when(mock.isOpen()).thenAnswer(invocation -> {
                Runnable hook = beforeIsOpenAnswers.remove(index);
                if (hook != null) {
                    hook.run();
                }
                return open;
            });
            doAnswer(invocation -> {
                shutdownListeners.add(invocation.getArgument(0));
                return null;
            }).when(mock).addShutdownListener(any(ShutdownListener.class));
            when(mock.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
                if (unansweredConsumes.contains(index)) {
                    throw new ChannelContinuationTimeoutException(new TimeoutException("no basic.consume-ok"), mock, 1, null);
                }
                String tag = "consumer-tag-" + consumerTags.incrementAndGet();
                Consumer consumer = invocation.getArgument(2);
                consumers.put(tag, consumer);
                recordedConsumers.put(tag, new RecordedConsumer(mock, invocation.getArgument(0)).consumerTag(tag));
                consumer.handleConsumeOk(tag);
                Runnable hook = beforeConsumeReturns.remove(index);
                if (hook != null) {
                    hook.run();
                }
                return tag;
            });
            doAnswer(invocation -> {
                String tag = invocation.getArgument(0);
                // The client deletes its record of the tag before it asks the channel
                recordedConsumers.remove(tag);
                Consumer consumer = consumers.remove(tag);
                if (consumer == null) {
                    throw new IOException("Unknown consumerTag");
                }
                consumer.handleCancelOk(tag);
                return null;
            }).when(mock).basicCancel(anyString());
            doAnswer(invocation -> {
                if (!open) {
                    throw new AlreadyClosedException(new ShutdownSignalException(false, true, null, mock));
                }
                shutDown(new ShutdownSignalException(false, true, null, mock));
                return null;
            }).when(mock).close();
        }

        private String lastTag() {
            synchronized (consumers) {
                List<String> tags = new ArrayList<>(consumers.keySet());
                return tags.get(tags.size() - 1);
            }
        }

        private void shutDown(ShutdownSignalException signal) {
            open = false;
            recordedConsumers.values().removeIf(recorded -> recorded.getChannel() == mock);
            List<Map.Entry<String, Consumer>> registered;
            synchronized (consumers) {
                registered = new ArrayList<>(consumers.entrySet());
                consumers.clear();
            }
            registered.forEach(entry -> entry.getValue().handleShutdownSignal(entry.getKey(), signal));
            shutdownListeners.forEach(listener -> listener.shutdownCompleted(signal));
        }
    }
}
