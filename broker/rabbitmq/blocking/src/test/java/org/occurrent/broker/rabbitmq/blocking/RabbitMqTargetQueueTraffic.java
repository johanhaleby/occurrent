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

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Command;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.TrafficListener;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Frames of one connection that concern the consumer of a single target queue, so a test can disturb that consumer
 * and leave a sibling's frames on the same connection alone.
 * <p>
 * It can hold the {@code basic.consume-ok} that answers the next {@code basic.consume} for the target queue on the
 * connection's reader thread until {@link #releaseHeldConsumeOk(Channel, String)}, and it can throw from the first
 * write of a {@code basic.cancel} for the target queue's consumer. Public so the twin tests in {@code .domain} use it.
 */
public final class RabbitMqTargetQueueTraffic {

    private static final int RPC_TIMEOUT_MILLIS = 1000;

    private final String targetQueue;
    private final AtomicBoolean holdNextConsumeOk = new AtomicBoolean();
    private final AtomicBoolean awaitingTargetConsumeOk = new AtomicBoolean();
    private final AtomicBoolean heldConsumeOk = new AtomicBoolean();
    private final CountDownLatch released = new CountDownLatch(1);
    private final AtomicReference<String> targetConsumerTag = new AtomicReference<>();
    private final AtomicBoolean failNextTargetCancel = new AtomicBoolean();
    private final AtomicInteger failedTargetCancels = new AtomicInteger();

    public RabbitMqTargetQueueTraffic(String targetQueue) {
        this.targetQueue = targetQueue;
    }

    /**
     * A factory with a short channel RPC timeout and this listener, for {@code amqpUrl}.
     */
    public ConnectionFactory connectionFactory(String amqpUrl) throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(amqpUrl);
        connectionFactory.setChannelRpcTimeout(RPC_TIMEOUT_MILLIS);
        connectionFactory.setTrafficListener(new Listener());
        return connectionFactory;
    }

    /**
     * Holds the reply to the next {@code basic.consume} for the target queue, so the call times out after the broker
     * registered the consumer.
     */
    public void holdNextConsumeOk() {
        holdNextConsumeOk.set(true);
    }

    /**
     * Throws from the first write of a {@code basic.cancel} for the target queue's consumer.
     */
    public void failNextTargetCancel() {
        failNextTargetCancel.set(true);
    }

    /**
     * Lets the reader thread go on, then waits for {@code probe}'s answer to a passive declare of {@code probedQueue}.
     * The broker sends that answer after every frame it sent before, so once it returns the reader has handled the
     * delivery queued behind the held reply. A probe that fails because the connection shut down returns too.
     */
    public void releaseHeldConsumeOk(Channel probe, String probedQueue) {
        released.countDown();
        try {
            probe.queueDeclarePassive(probedQueue);
        } catch (IOException | RuntimeException ignored) {
            // The connection shut down, which the test reads from its shutdown listener
        }
    }

    /**
     * Calls {@link #releaseHeldConsumeOk(Channel, String)} on the thread that logs the first event on {@code source}'s
     * logger carrying a {@link ChannelContinuationTimeoutException}, so the source goes on only once the reader has
     * handled the delivery queued behind the held reply. Closing the result detaches it and lets the reader go on.
     */
    public AutoCloseable releaseWhenTimeoutLogged(Class<?> source, Channel probe, String probedQueue) {
        ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(source);
        AtomicBoolean first = new AtomicBoolean(true);
        AppenderBase<ILoggingEvent> watcher = new AppenderBase<>() {
            @Override
            protected void append(ILoggingEvent event) {
                if (carriesRpcTimeout(event.getThrowableProxy()) && first.compareAndSet(true, false)) {
                    releaseHeldConsumeOk(probe, probedQueue);
                }
            }
        };
        watcher.start();
        sourceLog.addAppender(watcher);
        return () -> {
            sourceLog.detachAppender(watcher);
            release();
        };
    }

    /**
     * Lets a held reader thread go on, for teardown.
     */
    public void release() {
        released.countDown();
    }

    public boolean heldConsumeOk() {
        return heldConsumeOk.get();
    }

    public String targetConsumerTag() {
        return targetConsumerTag.get();
    }

    public int failedTargetCancels() {
        return failedTargetCancels.get();
    }

    private final class Listener implements TrafficListener {
        @Override
        public void write(Command outboundCommand) {
            if (outboundCommand.getMethod() instanceof AMQP.Basic.Consume consume && consume.getQueue().equals(targetQueue)) {
                awaitingTargetConsumeOk.set(true);
            } else if (outboundCommand.getMethod() instanceof AMQP.Basic.Cancel cancel
                    && cancel.getConsumerTag().equals(targetConsumerTag.get()) && failNextTargetCancel.compareAndSet(true, false)) {
                failedTargetCancels.incrementAndGet();
                throw RabbitMqTargetQueueTraffic.<RuntimeException>sneakyThrow(new IOException("thrown by a TrafficListener"));
            }
        }

        @Override
        public void read(Command inboundCommand) {
            if (inboundCommand.getMethod() instanceof AMQP.Basic.ConsumeOk consumeOk && awaitingTargetConsumeOk.compareAndSet(true, false)) {
                targetConsumerTag.set(consumeOk.getConsumerTag());
                if (holdNextConsumeOk.compareAndSet(true, false)) {
                    heldConsumeOk.set(true);
                    awaitQuietly(released);
                }
            }
        }
    }

    // A checked exception javac does not know of, the way a TrafficListener written in Kotlin throws one
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T sneakyThrow(Throwable throwable) throws T {
        throw (T) throwable;
    }

    private static boolean carriesRpcTimeout(IThrowableProxy thrown) {
        for (IThrowableProxy cause = thrown; cause != null; cause = cause.getCause()) {
            if (cause.getClassName().equals(ChannelContinuationTimeoutException.class.getName())) {
                return true;
            }
        }
        return false;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
