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

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The client calls a consumer back on its consumer executor, after {@code basicConsume} and {@code basicCancel} have
 * returned. A pause and a resume while that executor is backed up must not register a second consumer before the old
 * one's callbacks have run, or the client could hold more than one {@code prefetchCount} of deliveries.
 */
class RabbitMqCloudEventSourcePauseResumeWhileCallbacksQueuedTest extends RabbitMqHeldHeadTestSupport {

    @Test
    void a_pause_and_resume_registers_no_second_consumer_until_the_client_has_called_the_old_one_back() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        List<String> applied = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> applied.add(cloudEvent.getId()));
        CountDownLatch callbacksMayRun = new CountDownLatch(1);
        ThreadPoolExecutor consumerExecutor = new HeldConsumerExecutor(callbacksMayRun);
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(amqpUrl());
        connectionFactory.setSharedExecutor(consumerExecutor);

        try (Connection connection = connectionFactory.newConnection()) {
            RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(connection);
            try (RabbitMqCloudEventSource ignored = RabbitMqCloudEventSource.builder(instrumented.connection(), model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                await().atMost(TIMEOUT).until(() -> calls(instrumented, "basicConsume") == 1);
                model.pauseSubscription("sub");
                await().atMost(TIMEOUT).until(() -> calls(instrumented, "basicCancel") >= 1);
                model.resumeSubscription("sub");
                sleepPolls(10);

                assertThat(calls(instrumented, "basicConsume")).as("consumers registered before the client called back the first one's consume-ok and cancel-ok").isOne();

                callbacksMayRun.countDown();
                await().atMost(TIMEOUT).until(() -> calls(instrumented, "basicConsume") == 2);
                publish("d0");
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(applied).containsExactly("d0"));
            }
        } finally {
            callbacksMayRun.countDown();
            consumerExecutor.shutdownNow();
        }
    }

    private static long calls(RabbitMqInstrumentedConnection instrumented, String method) {
        return instrumented.channels().stream().mapToLong(channel -> channel.calls(method)).sum();
    }

    // Runs every callback of the client's consumers only once the test lets them
    private static final class HeldConsumerExecutor extends ThreadPoolExecutor {
        private final CountDownLatch callbacksMayRun;

        private HeldConsumerExecutor(CountDownLatch callbacksMayRun) {
            super(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
            this.callbacksMayRun = callbacksMayRun;
        }

        @Override
        protected void beforeExecute(Thread thread, Runnable task) {
            try {
                callbacksMayRun.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
