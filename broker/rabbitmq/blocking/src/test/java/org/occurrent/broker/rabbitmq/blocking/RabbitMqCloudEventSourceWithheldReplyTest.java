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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection.RecordedChannel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The broker performs {@code basic.cancel} or {@code basic.consume} and answers after the client's
 * {@code channelRpcTimeout} has run out (issue #1676), which a real proxy between the source and the broker makes
 * happen: the proxy holds back what the broker sends and forwards it later. Run with and without
 * {@code channelShouldCheckRpcResponseType}, which decides whether the client throws a late reply away.
 */
class RabbitMqCloudEventSourceWithheldReplyTest extends RabbitMqHeldHeadTestSupport {

    private static final int RPC_TIMEOUT_MILLIS = 1_000;

    private RabbitMqWithholdingProxy proxy;

    @BeforeEach
    void startProxy() throws Exception {
        proxy = RabbitMqWithholdingProxy.start();
    }

    @AfterEach
    void stopProxy() throws Exception {
        proxy.releaseBrokerBytes();
        proxy.close();
    }

    @ParameterizedTest(name = "checkRpcResponseType={0}")
    @ValueSource(booleans = {false, true})
    void a_basic_cancel_reply_that_arrives_after_the_rpc_timeout_leaves_one_consumer_and_delivers_the_held_message_without_spending_a_delivery_attempt(boolean checkRpcResponseType) throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        PushSubscriptionModel model = recordingModel(received);
        RecordingInboundMapper mapper = new RecordingInboundMapper();
        Connection sourceConnection = proxy.newConnection(RPC_TIMEOUT_MILLIS, checkRpcResponseType);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(sourceConnection);

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(wrapped.connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build();
             RabbitMqConsumerCountSampler sampler = RabbitMqConsumerCountSampler.sampling(connection(), queue)) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumers(queue)).isEqualTo(1));
            publish("m0");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(received).contains("m0"));
            RecordedChannel consumeChannel = consumeChannelOf(wrapped);

            proxy.withholdBrokerBytes();
            model.pauseSubscription("sub");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumeChannel.calls("basicCancel")).isGreaterThanOrEqualTo(2));
            publish("m1");
            sleepPolls(10);
            model.resumeSubscription("sub");
            Thread.sleep(2 * RPC_TIMEOUT_MILLIS + 500);
            proxy.releaseBrokerBytes();

            awaitQuietly(() -> received.contains("m1"));
            assertThat(received).as("every message once, and the one published while paused after the resume").containsExactly("m0", "m1");
            assertThat(sampler.highest()).as("consumers the broker had at any sample").isLessThanOrEqualTo(1);
            assertThat(consumers(queue)).as("consumers the broker has now").isEqualTo(1);
            assertThat(highestDeliveryCount(mapper.attempts())).as("times the broker returned any message").isZero();
        } finally {
            closeQuietly(sourceConnection);
        }
    }

    @Disabled("#1676: a timed-out basic.consume leaves a consumer the client never registered")
    @ParameterizedTest(name = "checkRpcResponseType={0}")
    @ValueSource(booleans = {false, true})
    void a_basic_consume_reply_that_arrives_after_the_rpc_timeout_leaves_one_consumer_and_delivers_every_message_once_without_spending_a_delivery_attempt(boolean checkRpcResponseType) throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        PushSubscriptionModel model = recordingModel(received);
        model.pauseSubscription("sub");
        publish("m0");
        publish("m1");
        RecordingInboundMapper mapper = new RecordingInboundMapper();
        Connection sourceConnection = proxy.newConnection(RPC_TIMEOUT_MILLIS, checkRpcResponseType);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(sourceConnection);

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(wrapped.connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build();
             RabbitMqConsumerCountSampler sampler = RabbitMqConsumerCountSampler.sampling(connection(), queue)) {
            sleepPolls(5);
            proxy.withholdBrokerBytes();
            model.resumeSubscription("sub");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumeChannelOf(wrapped).calls("basicConsume")).isGreaterThanOrEqualTo(1));
            Thread.sleep(2 * RPC_TIMEOUT_MILLIS + 500);
            proxy.releaseBrokerBytes();

            awaitQuietly(() -> received.size() >= 2);
            assertThat(received).as("every message once").containsExactlyInAnyOrder("m0", "m1");
            assertThat(sampler.highest()).as("consumers the broker had at any sample").isLessThanOrEqualTo(1);
            assertThat(highestDeliveryCount(mapper.attempts())).as("times the broker returned any message").isZero();
        } finally {
            closeQuietly(sourceConnection);
        }
    }

    private static RecordedChannel consumeChannelOf(RabbitMqInstrumentedConnection wrapped) {
        return wrapped.channels().stream().filter(channel -> channel.calls("basicConsume") > 0).findFirst().orElseThrow();
    }

    private static void closeQuietly(Connection connection) {
        try {
            if (connection.isOpen()) {
                connection.close(2_000);
            }
        } catch (Exception ignored) {
            // The test is over
        }
    }
}
