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
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Command;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.TrafficListener;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A connection whose reader thread holds the first {@code basic.consume-ok} until the source has logged the
 * {@link ChannelContinuationTimeoutException} its {@code basicConsume} threw, so the broker registers the consumer and
 * the client never learns of it. Counts every {@code basic.consume} the connection writes. Public so the twin test in
 * {@code .domain} uses it too.
 */
public final class RabbitMqUnansweredConsume {

    private static final int RPC_TIMEOUT_MILLIS = 1000;

    private final AtomicInteger consumesWritten = new AtomicInteger();
    private final AtomicBoolean firstConsumeOkRead = new AtomicBoolean();
    private final CountDownLatch timeoutLogged = new CountDownLatch(1);
    private final ch.qos.logback.classic.Logger sourceLog;
    private final AppenderBase<ILoggingEvent> timeoutWatcher = new AppenderBase<>() {
        @Override
        protected void append(ILoggingEvent event) {
            if (carriesRpcTimeout(event.getThrowableProxy())) {
                timeoutLogged.countDown();
            }
        }
    };

    public RabbitMqUnansweredConsume(Class<?> source) {
        sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(source);
        timeoutWatcher.start();
        sourceLog.addAppender(timeoutWatcher);
    }

    public Connection connection(String amqpUrl) throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(amqpUrl);
        connectionFactory.setChannelRpcTimeout(RPC_TIMEOUT_MILLIS);
        connectionFactory.setTrafficListener(new TrafficListener() {
            @Override
            public void write(Command outboundCommand) {
                if (outboundCommand.getMethod() instanceof AMQP.Basic.Consume) {
                    consumesWritten.incrementAndGet();
                }
            }

            @Override
            public void read(Command inboundCommand) {
                if (inboundCommand.getMethod() instanceof AMQP.Basic.ConsumeOk && firstConsumeOkRead.compareAndSet(false, true)) {
                    awaitQuietly(timeoutLogged);
                }
            }
        });
        return connectionFactory.newConnection();
    }

    public AtomicInteger consumesWritten() {
        return consumesWritten;
    }

    public void release() {
        timeoutLogged.countDown();
        sourceLog.detachAppender(timeoutWatcher);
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
