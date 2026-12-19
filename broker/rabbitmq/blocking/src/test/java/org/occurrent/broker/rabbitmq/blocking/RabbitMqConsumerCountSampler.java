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

import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads the consumer count of one queue from the broker on a thread and channel of its own, every few milliseconds, and
 * remembers the highest it saw, so a test can say the count never went above one rather than that it was one when
 * the test looked. Public, like {@link RabbitMqInstrumentedConnection}, since the tests of the domain source use it too.
 */
public final class RabbitMqConsumerCountSampler implements AutoCloseable {

    private final Channel channel;
    private final Thread thread;
    private final AtomicLong highest = new AtomicLong();
    private final AtomicLong samples = new AtomicLong();
    private volatile boolean running = true;

    private RabbitMqConsumerCountSampler(Connection connection, String queue) throws Exception {
        this.channel = connection.createChannel();
        this.thread = new Thread(() -> {
            while (running) {
                try {
                    long count = channel.queueDeclarePassive(queue).getConsumerCount();
                    highest.accumulateAndGet(count, Math::max);
                    samples.incrementAndGet();
                    Thread.sleep(10);
                } catch (Exception endsTheSampling) {
                    return;
                }
            }
        }, "consumer-count-sampler");
        thread.setDaemon(true);
    }

    public static RabbitMqConsumerCountSampler sampling(Connection connection, String queue) throws Exception {
        RabbitMqConsumerCountSampler sampler = new RabbitMqConsumerCountSampler(connection, queue);
        sampler.thread.start();
        return sampler;
    }

    /**
     * The most consumers the queue had at any sample.
     */
    public long highest() {
        return highest.get();
    }

    /**
     * How many times the broker was asked, so a test can tell a count that stayed at one from a sampler that stopped.
     */
    public long samples() {
        return samples.get();
    }

    @Override
    public void close() throws Exception {
        running = false;
        thread.interrupt();
        thread.join(5_000);
        if (channel.isOpen()) {
            channel.close();
        }
    }
}
