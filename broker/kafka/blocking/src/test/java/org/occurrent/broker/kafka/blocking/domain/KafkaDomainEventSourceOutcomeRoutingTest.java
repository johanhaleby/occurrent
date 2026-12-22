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

package org.occurrent.broker.kafka.blocking.domain;

import io.cloudevents.CloudEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.broker.kafka.blocking.KafkaDeliveryFailureAction;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.RoutingOutcome;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * What an operator sees for each {@link RoutingOutcome} a {@link KafkaDomainEventSource} gets back from its feed,
 * with a mocked {@link KafkaConsumer} and no broker. The feed is mocked because a shipped feed does not report every
 * outcome. The failure action answering {@code RESOLVED} is what a parked record looks like to the source, so every
 * outcome runs under both answers.
 */
class KafkaDomainEventSourceOutcomeRoutingTest {

    private static final TopicPartition PARTITION_0 = new TopicPartition("test-topic", 0);
    private static final TopicPartition PARTITION_1 = new TopicPartition("test-topic", 1);
    private static final long OFFSET = 5L;

    private record Expected(boolean committed, boolean redelivered, boolean stopped, boolean failurePolicyConsulted) {
    }

    // No default, so a new RoutingOutcome constant does not compile until it has an expectation here
    private static Expected expected(RoutingOutcome outcome, KafkaDeliveryFailureAction.Outcome failureAnswer) {
        boolean parked = failureAnswer == KafkaDeliveryFailureAction.Outcome.RESOLVED;
        return switch (outcome) {
            case DELIVERED, FILTERED -> new Expected(true, false, false, false);
            case DEFERRED, UNAVAILABLE -> new Expected(false, true, false, false);
            case NOT_DELIVERABLE -> new Expected(parked, !parked, false, true);
            case REFUSED -> new Expected(false, true, true, false);
        };
    }

    static Stream<Arguments> every_outcome_under_every_failure_answer() {
        return Arrays.stream(RoutingOutcome.values()).flatMap(outcome ->
                Arrays.stream(KafkaDeliveryFailureAction.Outcome.values()).map(answer -> Arguments.of(outcome, answer)));
    }

    @ParameterizedTest(name = "{0}, failure action answers {1}")
    @MethodSource("every_outcome_under_every_failure_answer")
    void an_outcome_decides_what_is_committed_redelivered_and_whether_the_source_stops(
            RoutingOutcome outcome, KafkaDeliveryFailureAction.Outcome failureAnswer) throws Exception {
        KafkaConsumer<String, byte[]> consumer = mockConsumer();
        KafkaDeliveryFailureAction failureAction = mock(KafkaDeliveryFailureAction.class);
        when(failureAction.apply(any())).thenReturn(failureAnswer);
        KafkaDomainEventSource<String> source = sourceForTesting(consumer, feedReturning(outcome), failureAction);
        Expected expected = expected(outcome, failureAnswer);

        boolean keepPolling = processBatch(source, batch(record(PARTITION_0, OFFSET)));

        List<Call> expectedCalls = new ArrayList<>();
        if (expected.committed()) {
            expectedCalls.add(Call.of("commitSync", Map.of(PARTITION_0, new OffsetAndMetadata(OFFSET + 1))));
        }
        if (expected.redelivered()) {
            expectedCalls.add(Call.of("seek", PARTITION_0, OFFSET));
        }
        assertThat(commitsAndSeeks(consumer)).as("commit and seek calls").containsExactlyInAnyOrderElementsOf(expectedCalls);
        assertThat(keepPolling).as("keeps polling").isEqualTo(!expected.stopped());
        assertThat(flag(source, "permanentlyStopped")).as("permanently stopped").isEqualTo(expected.stopped());
        assertThat(flag(source, "running")).as("running").isEqualTo(!expected.stopped());
        verify(failureAction, times(expected.failurePolicyConsulted() ? 1 : 0)).apply(any());
    }

    @Test
    void a_refused_record_leaves_the_rest_of_the_batch_neither_offered_nor_committed() throws Exception {
        KafkaConsumer<String, byte[]> consumer = mockConsumer();
        DomainEventFeed<String> feed = feedReturning(RoutingOutcome.REFUSED);
        KafkaDomainEventSource<String> source = sourceForTesting(consumer, feed, mock(KafkaDeliveryFailureAction.class));

        processBatch(source, batch(record(PARTITION_0, OFFSET), record(PARTITION_0, OFFSET + 1), record(PARTITION_1, 10L)));

        verify(feed, times(1)).acceptOrDeferCloudEvent(any(CloudEvent.class));
        assertThat(commitsAndSeeks(consumer)).as("commit and seek calls")
                .containsExactlyInAnyOrder(Call.of("seek", PARTITION_0, OFFSET), Call.of("seek", PARTITION_1, 10L));
    }

    private record Call(String method, List<Object> arguments) {
        static Call of(String method, Object... arguments) {
            return new Call(method, Arrays.asList(arguments));
        }
    }

    // Read from the recorded invocations, so that a call through any commit or seek overload is seen
    private static List<Call> commitsAndSeeks(KafkaConsumer<?, ?> consumer) {
        return mockingDetails(consumer).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().startsWith("commit")
                        || invocation.getMethod().getName().startsWith("seek"))
                .map(invocation -> Call.of(invocation.getMethod().getName(), invocation.getArguments()))
                .toList();
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<String> feedReturning(RoutingOutcome outcome) {
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.acceptOrDeferCloudEvent(any(CloudEvent.class))).thenReturn(outcome);
        return feed;
    }

    @SuppressWarnings("unchecked")
    private static KafkaConsumer<String, byte[]> mockConsumer() {
        return mock(KafkaConsumer.class);
    }

    @SafeVarargs
    private static ConsumerRecords<String, byte[]> batch(ConsumerRecord<String, byte[]>... records) {
        Map<TopicPartition, List<ConsumerRecord<String, byte[]>>> batch = new LinkedHashMap<>();
        for (ConsumerRecord<String, byte[]> record : records) {
            batch.computeIfAbsent(new TopicPartition(record.topic(), record.partition()), __ -> new ArrayList<>()).add(record);
        }
        return new ConsumerRecords<>(batch);
    }

    private static ConsumerRecord<String, byte[]> record(TopicPartition partition, long offset) {
        RecordHeaders headers = new RecordHeaders();
        headers.add("ce_specversion", "1.0".getBytes(StandardCharsets.UTF_8));
        headers.add("ce_id", ("id-" + partition.partition() + "-" + offset).getBytes(StandardCharsets.UTF_8));
        headers.add("ce_source", "urn:test".getBytes(StandardCharsets.UTF_8));
        headers.add("ce_type", "com.acme.OrderPlaced".getBytes(StandardCharsets.UTF_8));
        byte[] value = "order-1".getBytes(StandardCharsets.UTF_8);
        return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, ConsumerRecord.NO_TIMESTAMP,
                TimestampType.CREATE_TIME, ConsumerRecord.NULL_SIZE, value.length, "stream-1", value, headers, Optional.empty());
    }

    private static KafkaDomainEventSource<String> sourceForTesting(KafkaConsumer<String, byte[]> consumer, DomainEventFeed<String> feed,
                                                                   KafkaDeliveryFailureAction failureAction) throws Exception {
        Method retryStrategy = KafkaDomainEventSource.class.getDeclaredMethod("defaultCommitRetryStrategy");
        retryStrategy.setAccessible(true);
        Constructor<KafkaDomainEventSource> constructor = KafkaDomainEventSource.class.getDeclaredConstructor(
                KafkaConsumer.class, DomainEventFeed.class, Duration.class, Duration.class, RetryStrategy.class,
                KafkaDeliveryFailureAction.class, String.class);
        constructor.setAccessible(true);
        @SuppressWarnings("unchecked")
        KafkaDomainEventSource<String> source = constructor.newInstance(consumer, feed, Duration.ofSeconds(1),
                Duration.ofSeconds(5), retryStrategy.invoke(null), failureAction, "test-group");
        return source;
    }

    private static boolean processBatch(KafkaDomainEventSource<String> source, ConsumerRecords<String, byte[]> records) throws Exception {
        Method method = KafkaDomainEventSource.class.getDeclaredMethod("processBatch", ConsumerRecords.class);
        method.setAccessible(true);
        return (boolean) method.invoke(source, records);
    }

    private static boolean flag(KafkaDomainEventSource<String> source, String name) throws Exception {
        Field field = KafkaDomainEventSource.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.getBoolean(source);
    }
}
