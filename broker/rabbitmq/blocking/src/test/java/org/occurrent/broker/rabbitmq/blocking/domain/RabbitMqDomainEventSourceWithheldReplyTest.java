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

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqConsumerCountSampler;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection.RecordedChannel;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqWithholdingProxy;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The domain-source twin of {@code RabbitMqCloudEventSourceWithheldReplyTest}, with the latch-held replay as the pause.
 */
class RabbitMqDomainEventSourceWithheldReplyTest extends RabbitMqDomainHeldHeadTestSupport {

    private static final String REPLAYED = "replayed";
    private static final int RPC_TIMEOUT_MILLIS = 1_000;

    private final BlockingQueue<String> received = new LinkedBlockingQueue<>();
    private final CountDownLatch replayEntered = new CountDownLatch(1);
    private final CountDownLatch replayReleased = new CountDownLatch(1);
    private RabbitMqWithholdingProxy proxy;

    @BeforeEach
    void startProxy() throws Exception {
        proxy = RabbitMqWithholdingProxy.start();
    }

    @AfterEach
    void stopProxy() throws Exception {
        replayReleased.countDown();
        proxy.releaseBrokerBytes();
        proxy.close();
    }

    @ParameterizedTest(name = "checkRpcResponseType={0}")
    @ValueSource(booleans = {false, true})
    void a_basic_cancel_reply_that_arrives_after_the_rpc_timeout_leaves_one_consumer_and_delivers_the_held_message_without_spending_a_delivery_attempt(boolean checkRpcResponseType) throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        InMemoryEventStore store = new InMemoryEventStore();
        RecordingInboundMapper mapper = new RecordingInboundMapper();
        Connection sourceConnection = proxy.newConnection(RPC_TIMEOUT_MILLIS, checkRpcResponseType);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(sourceConnection);
        DomainEventFeed<Placed> feed = liveFeed(store, pausingOnTheReplayedEvent());

        try (RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(wrapped.connection(), feed, queue)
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
            Thread replay = pause(store, feed);
            try {
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumeChannel.calls("basicCancel")).isGreaterThanOrEqualTo(2));
                publish("m1");
                sleepPolls(10);
            } finally {
                resume(replay);
            }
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
        publish("m0");
        publish("m1");
        RecordingInboundMapper mapper = new RecordingInboundMapper();
        Connection sourceConnection = proxy.newConnection(RPC_TIMEOUT_MILLIS, checkRpcResponseType);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(sourceConnection);
        DomainEventFeed<Placed> feed = registeredFeed(new InMemoryEventStore(), event -> received.add(event.id()));

        try (RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(wrapped.connection(), feed, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build();
             RabbitMqConsumerCountSampler sampler = RabbitMqConsumerCountSampler.sampling(connection(), queue)) {
            sleepPolls(5);
            proxy.withholdBrokerBytes();
            feed.goLive("proj");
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

    private MaterializedView<Placed> pausingOnTheReplayedEvent() {
        return event -> {
            if (!event.id().equals(REPLAYED)) {
                received.add(event.id());
                return;
            }
            replayEntered.countDown();
            try {
                replayReleased.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
    }

    private Thread pause(InMemoryEventStore store, DomainEventFeed<Placed> feed) throws InterruptedException {
        store.write("replay-stream", List.of(cloudEvent(REPLAYED, REPLAYED.getBytes(StandardCharsets.UTF_8))));
        Thread replay = new Thread(() -> feed.catchUp("proj"), "domain-replay");
        replay.start();
        assertThat(replayEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the replay reached the view").isTrue();
        return replay;
    }

    private void resume(Thread replay) throws InterruptedException {
        replayReleased.countDown();
        replay.join(TIMEOUT.toMillis());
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
