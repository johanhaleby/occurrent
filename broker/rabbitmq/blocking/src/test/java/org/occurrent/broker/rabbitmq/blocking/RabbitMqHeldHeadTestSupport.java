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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.LongString;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.params.provider.Arguments;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

/**
 * RabbitMQ fixtures for source retry tests.
 */
public abstract class RabbitMqHeldHeadTestSupport extends RabbitMqTestSupport {

    protected static final Duration POLL_INTERVAL = Duration.ofMillis(50);
    protected static final Duration TIMEOUT = Duration.ofSeconds(10);
    protected static final String TYPE = "org.occurrent.test.HeldHead";

    public enum QueueType {
        CLASSIC, QUORUM
    }

    public static Stream<Arguments> queueTypes() {
        return Stream.of(Arguments.of(QueueType.CLASSIC), Arguments.of(QueueType.QUORUM));
    }

    public static Stream<Arguments> queueTypesAndPrefetch() {
        return Stream.of(QueueType.CLASSIC, QueueType.QUORUM).flatMap(type -> Stream.of(1, 5).map(prefetch -> Arguments.of(type, prefetch)));
    }

    /**
     * Declares a durable queue of the given type and binds it to the scratch exchange on {@link #TYPE}.
     */
    protected String declareQueue(QueueType type, Map<String, Object> extraArguments) throws Exception {
        String queue = "held-head-" + type.name().toLowerCase() + "-" + UUID.randomUUID();
        Map<String, Object> arguments = new HashMap<>(extraArguments);
        if (type == QueueType.QUORUM) {
            arguments.put("x-queue-type", "quorum");
        }
        adminChannel.queueDeclare(queue, true, false, false, arguments);
        adminChannel.queueBind(queue, exchange, TYPE);
        return queue;
    }

    protected String declareQueue(QueueType type) throws Exception {
        return declareQueue(type, Map.of());
    }

    /**
     * Declares a durable quorum queue bound to nothing, so only {@link #publishTo(String, String)} puts a message on it.
     */
    protected String declareUnboundQuorumQueue() throws Exception {
        String queue = "unbound-quorum-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
        return queue;
    }

    /**
     * Publishes an event with {@code id} straight to {@code queue} through the default exchange.
     */
    protected void publishTo(String queue, String id) throws Exception {
        CloudEvent cloudEvent = cloudEvent(id, id.getBytes(StandardCharsets.UTF_8));
        adminChannel.basicPublish("", queue, RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    protected long consumers(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getConsumerCount();
    }

    /**
     * A model with one running subscription that adds the id of every event it gets to {@code received}.
     */
    protected static PushSubscriptionModel recordingModel(BlockingQueue<String> received) {
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> received.add(cloudEvent.getId()));
        return model;
    }

    /**
     * Waits up to {@link #TIMEOUT} for {@code condition} and returns at the timeout too, so the assertions after it
     * report what went wrong.
     */
    protected static void awaitQuietly(Callable<Boolean> condition) {
        try {
            await().atMost(TIMEOUT).until(condition);
        } catch (ConditionTimeoutException ignored) {
            // See above
        }
    }

    protected static CloudEvent cloudEvent(String id, byte[] data) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withDataContentType("text/plain")
                .withData(data)
                .withExtension("streamid", "stream-1")
                .build();
    }

    protected void publish(String id) throws Exception {
        publish(cloudEvent(id, id.getBytes(StandardCharsets.UTF_8)));
    }

    protected void publish(CloudEvent cloudEvent) throws Exception {
        publish(RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    protected void publish(BasicProperties properties, byte[] body) throws Exception {
        adminChannel.basicPublish(exchange, TYPE, properties, body);
    }

    /**
     * Publishes an event with {@code id} and the timestamp and header values in
     * {@link MetadataChangingInboundMapper#PUBLISHED}, one header for every value type the client reads back as a
     * mutable object.
     */
    protected void publishWithMutableMetadata(String id) throws Exception {
        CloudEvent cloudEvent = cloudEvent(id, id.getBytes(StandardCharsets.UTF_8));
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        Map<String, Object> headers = new HashMap<>(properties.getHeaders());
        MetadataChangingInboundMapper.Metadata published = MetadataChangingInboundMapper.PUBLISHED;
        headers.put("test-long-string", published.longString());
        headers.put("test-bytes", published.bytes().getBytes(StandardCharsets.UTF_8));
        headers.put("test-date", new Date(published.date()));
        headers.put("test-table", Map.of("value", published.tableValue()));
        headers.put("test-array", List.of(published.arrayValue()));
        publish(properties.builder().timestamp(new Date(published.timestamp())).headers(headers).build(), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    /**
     * The ready count, which excludes anything the broker has sent to a consumer and not yet had acknowledged.
     */
    protected long ready(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getMessageCount();
    }

    protected static void sleepPolls(int polls) throws InterruptedException {
        Thread.sleep(POLL_INTERVAL.toMillis() * polls);
    }

    /**
     * The highest {@code x-delivery-count} any of {@code attempts} carried, which is how many times the broker returned
     * the message before the last attempt. 0 when none carried one, as a message the broker never returned.
     */
    protected static long highestDeliveryCount(List<RecordingInboundMapper.Attempt> attempts) {
        return attempts.stream().map(RecordingInboundMapper.Attempt::deliveryCount).filter(java.util.Objects::nonNull)
                .mapToLong(count -> ((Number) count).longValue()).max().orElse(0);
    }

    /**
     * Records whduring the attempt hands the inbound mapper on every attempt, and delegates to the default mapper.
     */
    public static final class RecordingInboundMapper implements RabbitMqInboundMapper {

        public record Attempt(String id, Object deliveryCount, byte[] body, byte[] bodyAsGiven) {
        }

        private final RabbitMqInboundMapper delegate = RabbitMqInboundMapper.cloudEventHeaders();
        private final List<Attempt> attempts = new CopyOnWriteArrayList<>();

        @Override
        public CloudEvent toCloudEvent(BasicProperties properties, byte[] body) {
            Map<String, Object> headers = properties.getHeaders();
            Object deliveryCount = headers == null ? null : headers.get("x-delivery-count");
            byte[] copy = body.clone();
            CloudEvent event = delegate.toCloudEvent(properties, body);
            attempts.add(new Attempt(event.getId(), deliveryCount, copy, body));
            return event;
        }

        public List<Attempt> attempts() {
            return attempts;
        }

        public List<Attempt> attemptsFor(String id) {
            return attempts.stream().filter(attempt -> attempt.id().equals(id)).toList();
        }
    }

    /**
     * Records the metadata {@link #publishWithMutableMetadata(String)} sets as the inbound mapper sees it on every
     * attempt. On the first attempt it then changes every one of those values in place and throws, and on every later
     * one it delegates to the default mapper.
     */
    public static final class MetadataChangingInboundMapper implements RabbitMqInboundMapper {

        public static final Metadata PUBLISHED = new Metadata(1_700_000_000_000L, "published-long-string",
                "published-bytes", 1_600_000_000_000L, "published-table-value", "published-array-value");

        public record Metadata(long timestamp, String longString, String bytes, long date, String tableValue, String arrayValue) {

            public static Metadata of(BasicProperties properties) {
                Map<String, Object> headers = properties.getHeaders();
                return new Metadata(properties.getTimestamp().getTime(),
                        headers.get("test-long-string").toString(),
                        new String((byte[]) headers.get("test-bytes"), StandardCharsets.UTF_8),
                        ((Date) headers.get("test-date")).getTime(),
                        ((Map<?, ?>) headers.get("test-table")).get("value").toString(),
                        ((List<?>) headers.get("test-array")).get(0).toString());
            }
        }

        public record Attempt(Object deliveryCount, Metadata metadata) {
        }

        private final RabbitMqInboundMapper delegate = RabbitMqInboundMapper.cloudEventHeaders();
        private final AtomicBoolean firstAttempt = new AtomicBoolean(true);
        private final List<Attempt> attempts = new CopyOnWriteArrayList<>();

        @Override
        @SuppressWarnings("unchecked")
        public CloudEvent toCloudEvent(BasicProperties properties, byte[] body) {
            Map<String, Object> headers = properties.getHeaders();
            attempts.add(new Attempt(headers.get("x-delivery-count"), Metadata.of(properties)));
            if (firstAttempt.getAndSet(false)) {
                properties.getTimestamp().setTime(0);
                Arrays.fill(((LongString) headers.get("test-long-string")).getBytes(), (byte) 'X');
                Arrays.fill((byte[]) headers.get("test-bytes"), (byte) 'X');
                ((Date) headers.get("test-date")).setTime(0);
                ((Map<String, Object>) headers.get("test-table")).put("value", "changed");
                ((List<Object>) headers.get("test-array")).set(0, "changed");
                throw new IllegalStateException("fails after changing the metadata it was given");
            }
            return delegate.toCloudEvent(properties, body);
        }

        public List<Attempt> attempts() {
            return attempts;
        }
    }
}
