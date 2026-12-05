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

package org.occurrent.broker.kafka.blocking;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.api.blocking.DestinationResolver;
import org.occurrent.condition.Condition;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class KafkaCloudEventSourceTest extends KafkaTestSupport {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);

    @Test
    void commits_on_delivered_and_the_committed_offset_advances() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(1));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    @Test
    void a_filtered_event_commits_too_without_invoking_the_handler() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", StreamSubscriptionFilter.filter(Filter.type("com.acme.SomethingElse")), cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
            assertThat(handled).isEmpty();
        }
    }

    /**
     * The silent-loss case {@link KafkaCloudEventMapper}'s two verified corrections exist to prevent. Without the
     * {@code Long} restoration, {@code Filter.streamVersion(eq(3))} would compare a restored {@code String} "3"
     * against the {@code Long} operand and never match, and the source would commit a FILTERED delivery that
     * should have been DELIVERED.
     */
    @Test
    void a_numeric_extension_survives_the_broker_round_trip_so_a_numeric_filter_still_matches_it() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", StreamSubscriptionFilter.filter(Filter.streamVersion(Condition.eq(3L))), cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            CloudEvent cloudEvent = CloudEventBuilder.v1()
                    .withId("id-1")
                    .withSource(URI.create("urn:test"))
                    .withType("com.acme.OrderPlaced")
                    .withExtension("streamid", "stream-1")
                    .withExtension("streamversion", 3L)
                    .build();
            publishCloudEvent(topic, "stream-1", cloudEvent);

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(1));
        }
    }

    @Test
    void the_source_does_not_consume_before_a_subscription_is_registered_then_starts_once_one_is() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            // No subscription registered yet. Give the coarse poll several chances to (wrongly) consume, then
            // confirm nothing committed and nothing was handled.
            Thread.sleep(POLL_TIMEOUT.toMillis() * 10);
            assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isNull();
            assertThat(handled).isEmpty();

            model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(1));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    /**
     * The redelivery-no-double-process proof. The handler applies its effect (recording the event id in an
     * idempotent set) and only then throws on its first attempt, simulating a failure that happens after the
     * effect but before the source could commit it. The source seeks back, the next poll redelivers the same
     * record, and the second attempt's idempotent {@code add} to the same set is a no-op, proving the handler
     * applied the event exactly once despite being handed it twice.
     */
    @Test
    void a_handler_that_fails_once_is_redelivered_and_an_idempotent_fold_applies_the_event_exactly_once() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicInteger attempts = new AtomicInteger();
        Set<String> appliedIds = ConcurrentHashMap.newKeySet();
        model.subscribe("sub", cloudEvent -> {
            int attempt = attempts.incrementAndGet();
            appliedIds.add(cloudEvent.getId());
            if (attempt == 1) {
                throw new RuntimeException("simulated failure after the effect was already applied");
            }
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(attempts).hasValue(2));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
        assertThat(appliedIds).containsExactly("id-1");
    }

    @Test
    void a_handler_that_throws_an_assertionError_is_redelivered_rather_than_stalling_the_consumer() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicInteger attempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            if (attempts.incrementAndGet() == 1) {
                throw new AssertionError("simulated assertion failure");
            }
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(attempts).hasValue(2));
        }
    }

    /**
     * Proves ADR 133's rule directly, "after a seek the source stops processing that partition's remaining polled
     * records." Three events land on the topic's one partition, in order, before the source ever starts consuming,
     * so all three are available in the source's very first {@code poll()} call. The middle one fails on every
     * attempt. If the source kept walking the batch past it, the third event would eventually be handled and its
     * offset committed. Instead it stays untouched for as long as the middle one keeps failing.
     */
    @Test
    void after_a_seek_the_source_stops_processing_that_partitions_remaining_polled_records_for_this_poll() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));
        publishCloudEvent(topic, "stream-1", orderPlaced("id-2"));
        publishCloudEvent(topic, "stream-1", orderPlaced("id-3"));

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> handled = new CopyOnWriteArrayList<>();
        AtomicInteger id2Attempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("id-2")) {
                id2Attempts.incrementAndGet();
                throw new RuntimeException("id-2 always fails");
            }
            handled.add(cloudEvent.getId());
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            // id-2 is redelivered at least three times, proving the loop keeps retrying it rather than moving on.
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(id2Attempts.get()).isGreaterThanOrEqualTo(3));

            assertThat(handled).containsExactly("id-1");
            assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L);
        }
    }

    /**
     * A record whose handler can never resolve makes every poll seek back to the exact offset it started at, with
     * nothing staged to commit, the shape {@code processBatch}'s own comment calls a poison record. That path
     * throws nothing the outer catch-all in {@code runLoop} could back off for on its own, so {@code processBatch}
     * backs off for {@code pollTimeout} itself whenever a batch seeks back without staging anything. A generous
     * {@code pollTimeout} here keeps the attempt count bounded over a fixed window. Without that backoff this loop
     * would instead spin at the JVM's own maximum rate against a record that can never resolve.
     */
    @Test
    void a_poison_record_backs_off_at_pollTimeout_instead_of_spinning() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicInteger attempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            attempts.incrementAndGet();
            throw new RuntimeException("poison record, never resolves");
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(Duration.ofSeconds(2))
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(attempts.get()).isGreaterThanOrEqualTo(1));
            Thread.sleep(4500);
            // A record already sitting on the broker makes poll() return immediately, so without the backoff this
            // loop iterates at its natural network round-trip cadence, comfortably double digits in 4500 ms. A
            // 2 second backoff caps that same window to the first attempt plus at most one or two more.
            assertThat(attempts.get()).isLessThanOrEqualTo(4);
        }
    }

    /**
     * Proves the ADR's other half of the same rule, "other partitions in the same poll are unaffected, since their
     * offsets are independent." Partition 0 gets a permanently-failing event, partition 1 gets one that always
     * succeeds. The second partition's offset still commits despite the first's failure in the same poll batch.
     */
    @Test
    void a_failure_on_one_partition_does_not_block_committing_another_partitions_progress_in_the_same_poll() throws Exception {
        String twoPartitionTopic = createTopic(2);
        publishCloudEvent(twoPartitionTopic, 0, null, orderPlaced("id-fails"));
        publishCloudEvent(twoPartitionTopic, 1, null, orderPlaced("id-succeeds"));

        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> handled = new CopyOnWriteArrayList<>();
        AtomicInteger idFailsAttempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("id-fails")) {
                idFailsAttempts.incrementAndGet();
                throw new RuntimeException("always fails");
            }
            handled.add(cloudEvent.getId());
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(twoPartitionTopic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("id-succeeds"));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(twoPartitionTopic, 1))).isEqualTo(1L));
            // Proves partition 0 was genuinely reached and kept failing, not merely never touched. The null commit
            // below is only meaningful once id-fails is known to have actually been retried more than once.
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(idFailsAttempts.get()).isGreaterThanOrEqualTo(2));
            assertThat(committedOffset(groupId, new TopicPartition(twoPartitionTopic, 0))).isNull();
        }
    }

    @Test
    void parks_a_delivery_that_keeps_failing_and_commits_the_original_only_once_the_park_is_confirmed() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        String parkingTopic = createTopic(1);
        KafkaDestination parkingDestination = KafkaDestination.of(parkingTopic);

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            throw new RuntimeException("always fails");
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(parkingDestination)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            ConsumerRecord<String, byte[]> parked = consumeOneRecord(parkingTopic);
            assertThat(headerValue(parked, "ce_id")).isEqualTo("id-1");

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    /**
     * The {@code ce_id} assertion above only proves the CloudEvents mapping survived, which the pre-fix rebuilt
     * path already carried too. What that path lost was everything else, the original key, a header outside the
     * CloudEvents mapping, and the parking destination's own configured headers. All three together, on the same
     * parked record, are what actually distinguishes {@link KafkaDeliveryFailureAction#apply(ConsumerRecord)}'s
     * republish-unchanged behaviour from a rebuild.
     * <p>
     * {@code parkingDestination} here configures no key of its own, so this also proves the other half of
     * {@link KafkaDeliveryFailureAction#apply(ConsumerRecord)}'s key rule, the original record's key survives when
     * {@code destination.key()} is {@code null}. {@link #parks_a_decodable_delivery_using_the_parking_destinations_own_configured_key_instead_of_the_originals()}
     * proves the other half, a configured key overriding the original.
     */
    @Test
    void parks_a_decodable_delivery_preserving_the_original_key_a_non_cloudevent_header_and_the_parking_destinations_own_header() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        String parkingTopic = createTopic(1);
        KafkaDestination parkingDestination = KafkaDestination.of(parkingTopic)
                .withHeaders(Map.of("parked-reason", "handler-failure"));

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            throw new RuntimeException("always fails");
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(parkingDestination)
                .build()) {
            publishCloudEvent(topic, null, "stream-1", orderPlaced("id-1"), Map.of("tenant", "acme"));

            ConsumerRecord<String, byte[]> parked = consumeOneRecord(parkingTopic);
            assertThat(parked.key()).isEqualTo("stream-1");
            assertThat(headerValue(parked, "tenant")).isEqualTo("acme");
            assertThat(headerValue(parked, "parked-reason")).isEqualTo("handler-failure");

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    /**
     * Per ADR 133, publishing uses every configured destination component, so a {@code parkingDestination} with its
     * own {@code key} must win over the failing delivery's own key, not silently publish under the original's key
     * instead. The source record here is keyed {@code "stream-1"}, {@code parkingDestination} is keyed
     * {@code "parking-key"}, and only {@code "parking-key"} may land on the parked record.
     */
    @Test
    void parks_a_decodable_delivery_using_the_parking_destinations_own_configured_key_instead_of_the_originals() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        String parkingTopic = createTopic(1);
        KafkaDestination parkingDestination = KafkaDestination.of(parkingTopic, "parking-key");

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            throw new RuntimeException("always fails");
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(parkingDestination)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            ConsumerRecord<String, byte[]> parked = consumeOneRecord(parkingTopic);
            assertThat(parked.key()).isEqualTo("parking-key");

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    @Test
    void an_undecodable_message_is_parked_with_its_raw_bytes_and_the_original_commits_once_confirmed() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        String parkingTopic = createTopic(1);
        KafkaDestination parkingDestination = KafkaDestination.of(parkingTopic);

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
        });

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(parkingDestination)
                .build()) {
            byte[] malformedBody = "not a cloud event".getBytes();
            publishRaw(topic, "stream-1", malformedBody);

            ConsumerRecord<String, byte[]> parked = consumeOneRecord(parkingTopic);
            assertThat(parked.value()).isEqualTo(malformedBody);

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    /**
     * Proves the {@code Consumer} thread-ownership property directly. {@link KafkaCloudEventSource#close()} never
     * touches the {@code Consumer} itself, only the loop thread's own {@code finally} block does, reached once its
     * current work actually finishes. A handler that blocks well past {@link KafkaCloudEventSource.Builder#closeTimeout(Duration)}
     * proves both halves. {@code close()} returns promptly, at the join timeout, rather than waiting for the
     * handler, and the consumer group has not departed yet at that point, since nothing has closed its
     * {@code Consumer}. Only once the handler is released does the loop thread finish its own iteration and reach
     * its {@code finally}, and only then does the group show a clean departure.
     */
    @Test
    void close_returns_at_the_join_timeout_and_the_consumer_only_closes_once_the_loop_thread_finishes() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        model.subscribe("sub", cloudEvent -> {
            handlerEntered.countDown();
            try {
                assertThat(releaseHandler.await(5, TimeUnit.SECONDS)).as("test released the handler in time").isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .closeTimeout(Duration.ofMillis(200))
                .build();
        publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));
        assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).as("handler entered").isTrue();

        long closeStartedAtNanos = System.nanoTime();
        source.close();
        Duration closeElapsed = Duration.ofNanos(System.nanoTime() - closeStartedAtNanos);
        // Well under the handler's own wait, proving close() did not block on it.
        assertThat(closeElapsed).isLessThan(Duration.ofSeconds(3));

        // The loop thread is still inside the handler, so nothing has closed its Consumer yet, this caller thread
        // included. The group is still exactly as joined as it was before close() was ever called.
        assertThat(consumerGroupMemberCount(groupId)).isEqualTo(1);

        releaseHandler.countDown();

        // Only once the handler returns does the loop thread finish this iteration, notice running is now false,
        // and reach its own finally, closing the Consumer and departing the group cleanly.
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(consumerGroupMemberCount(groupId)).isZero());
    }

    /**
     * A handler that calls {@link KafkaCloudEventSource#close()} runs on the loop thread itself, so
     * {@code loopThread.join(closeTimeout)} would join the calling thread and stall the full {@code closeTimeout}
     * before returning, even though the loop thread's own {@code finally} block cannot run until this same
     * handler call returns. {@code closeTimeout} is set far above what a prompt return should ever take, so a
     * regression here shows up as a slow {@code close()} well past this test's own assertion bound rather than a
     * flaky race against the timeout itself.
     * <p>
     * Also proves the batch this handler is part of still gets committed rather than lost. {@code close()}
     * calling {@code wakeup()} while this thread is inside the handler arms exactly one pending interrupt, which
     * the loop thread's own next blocking call raises in, its own batch commit, not anything the handler itself
     * called. Without retrying that one commit, every record this batch already resolved, id-1 included, would
     * never be acknowledged at all and would replay in full the next time this source starts. Against this real,
     * fast, local broker the underlying commit request often completes on the broker side before the
     * client-side interrupt is even raised, so this assertion alone does not reliably mutation-fail without the
     * retry, the deterministic proof for that is the {@code CloseFromHandlerHarness} the epic's adversarial
     * verifier built against a fake {@code Consumer} that never delivers a thrown {@code commitSync} call
     * regardless of timing.
     */
    @Test
    void close_called_from_a_handler_running_on_the_loop_thread_returns_promptly_rather_than_joining_itself() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicReference<KafkaCloudEventSource> sourceRef = new AtomicReference<>();
        AtomicLong closeElapsedNanos = new AtomicLong(-1);
        CountDownLatch closedFromHandler = new CountDownLatch(1);
        model.subscribe("sub", cloudEvent -> {
            long startedAtNanos = System.nanoTime();
            sourceRef.get().close();
            closeElapsedNanos.set(System.nanoTime() - startedAtNanos);
            closedFromHandler.countDown();
        });

        KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .closeTimeout(Duration.ofSeconds(10))
                .build();
        sourceRef.set(source);
        publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

        assertThat(closedFromHandler.await(5, TimeUnit.SECONDS)).as("handler called close() in time").isTrue();
        assertThat(Duration.ofNanos(closeElapsedNanos.get())).isLessThan(Duration.ofSeconds(2));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
    }

    /**
     * {@link EventA} is the top-level fixture {@code KafkaTopicPerTypeDestinationResolverTest} already declares in
     * this package, reused here rather than redeclared, since a nested class's qualified name would carry a
     * {@code $} that {@link KafkaTopicPerTypeDestinationResolver} refuses as an illegal topic name.
     */
    @Test
    void resolver_and_bindingFilter_narrows_the_subscribed_topics_to_destinationsFor() throws Exception {
        String eventATopic = EventA.class.getName();
        createNamedTopic(eventATopic, 1);
        KafkaTopicPerTypeDestinationResolver resolver = new KafkaTopicPerTypeDestinationResolver("", ReflectionCloudEventTypeMapper.qualified());

        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .resolver(resolver)
                .bindingFilter(StreamSubscriptionFilter.filter(Filter.type(eventATopic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(eventATopic, "stream-1", CloudEventBuilder.v1()
                    .withId("id-1").withSource(URI.create("urn:test")).withType(eventATopic)
                    .withExtension("streamid", "stream-1").build());

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(1));
        } finally {
            deleteTopic(eventATopic);
        }
    }

    /**
     * The plain {@link Filter} overload of {@code bindingFilter}, which wraps into an
     * {@link org.occurrent.subscription.AgnosticSubscriptionFilter} and delegates. Narrows to the same one topic
     * the {@link StreamSubscriptionFilter} case above does, and a record published to another topic never arrives.
     */
    @Test
    void a_plain_filter_bindingFilter_narrows_the_subscribed_topics_the_same_way_a_wrapped_one_does() throws Exception {
        String eventATopic = EventA.class.getName();
        String eventBTopic = EventB.class.getName();
        createNamedTopic(eventATopic, 1);
        createNamedTopic(eventBTopic, 1);
        KafkaTopicPerTypeDestinationResolver resolver = new KafkaTopicPerTypeDestinationResolver("", ReflectionCloudEventTypeMapper.qualified());

        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .resolver(resolver)
                .bindingFilter(Filter.type(eventATopic))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(eventBTopic, "stream-1", CloudEventBuilder.v1()
                    .withId("id-b").withSource(URI.create("urn:test")).withType(eventBTopic)
                    .withExtension("streamid", "stream-1").build());
            publishCloudEvent(eventATopic, "stream-1", CloudEventBuilder.v1()
                    .withId("id-a").withSource(URI.create("urn:test")).withType(eventATopic)
                    .withExtension("streamid", "stream-1").build());

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(handled).extracting(CloudEvent::getId).containsExactly("id-a"));
        } finally {
            deleteTopic(eventATopic);
            deleteTopic(eventBTopic);
        }
    }

    @Test
    void resolver_alone_falls_back_to_catchAllDestination_subscribing_by_literal_topic_for_the_shared_topic_resolver() throws Exception {
        KafkaSharedTopicDestinationResolver resolver = new KafkaSharedTopicDestinationResolver(topic);
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .resolver(resolver)
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(1));
        }
    }

    @Test
    void resolver_alone_falls_back_to_catchAllDestination_subscribing_by_pattern_for_the_per_type_resolver() throws Exception {
        String prefix = "pattern-" + UUID.randomUUID() + "-";
        String topicA = prefix + "TypeA";
        String topicB = prefix + "TypeB";
        createNamedTopic(topicA, 1);
        createNamedTopic(topicB, 1);
        // The consumer resolves the pattern from metadata it fetches once and refreshes only after
        // metadata.max.age.ms, so both topics must be listed by the broker before the source is built
        awaitTopicsListed(topicA, topicB);
        // catchAllDestination() never consults the type mapper, so any valid one works here. qualified() needs no
        // reference class the way simple(...) would.
        KafkaTopicPerTypeDestinationResolver resolver = new KafkaTopicPerTypeDestinationResolver(prefix, ReflectionCloudEventTypeMapper.qualified());

        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .resolver(resolver)
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            // A pattern subscription only starts fetching topicA and topicB once this source's Consumer completes
            // its own group rebalance, not the instant build() returns above. Publishing before that assignment is
            // in place races the rebalance under load instead of proving anything about the source (#893 item 21),
            // so this waits on the actual assignment rather than a fixed window.
            awaitPartitionsAssigned(groupId, Set.of(new TopicPartition(topicA, 0), new TopicPartition(topicB, 0)));

            publishCloudEvent(topicA, "stream-1", CloudEventBuilder.v1()
                    .withId("id-a").withSource(URI.create("urn:test")).withType("TypeA")
                    .withExtension("streamid", "stream-1").build());
            publishCloudEvent(topicB, "stream-1", CloudEventBuilder.v1()
                    .withId("id-b").withSource(URI.create("urn:test")).withType("TypeB")
                    .withExtension("streamid", "stream-1").build());

            // One source, subscribed by pattern with no explicit topic list, consumes both topics.
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(2));
        } finally {
            deleteTopic(topicA);
            deleteTopic(topicB);
        }
    }

    @Test
    void a_bindings_set_mixing_literal_and_pattern_typed_destinations_is_refused_at_build() {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());

        assertThatThrownBy(() -> KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic), KafkaDestination.ofPattern("prefix-.*")))
                .pollTimeout(POLL_TIMEOUT)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("mix pattern-typed and literal");
    }

    /**
     * Proves this source survives a commit failure Kafka itself never marks retriable, rather than crashing or
     * silently losing the record. max.poll.interval.ms is set low and the handler blocks past it on id-1's first
     * delivery, so this Consumer is evicted from its own group by the time the handler returns and commitSync is
     * attempted, throwing CommitFailedException. The rejoin that follows recovers this source on its own, Kafka's
     * own committed-offset lookup on rejoin is what guarantees id-1 gets refetched here, not the rewind
     * {@code processBatch(...)} applies on an escaped commit failure. An eviction always regains a
     * fully lost assignment by re-reading the last committed offset, which the rewind is not needed to reproduce.
     * The rewind exists for the narrower case a full eviction cannot exercise. A commit that fails while this
     * Consumer's own group membership and assignment are never disturbed at all, which is not reproducible against
     * a real broker without either mocking or fault injection this module does not otherwise use, so this proof
     * is deliberately the closest one reachable without either, real resilience against a genuine commit failure,
     * not a mutation-discriminating proof of the rewind line itself.
     */
    @Test
    void a_commit_that_fails_permanently_does_not_crash_the_source_and_id_1_is_still_delivered_once_it_recovers() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        Map<String, Object> consumerConfig = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "3000");

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicInteger id1Attempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("id-1") && id1Attempts.incrementAndGet() == 1) {
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig, model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(id1Attempts.get()).isGreaterThanOrEqualTo(2));
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        }
    }

    @Test
    void a_consumer_group_the_broker_does_not_know_counts_as_zero_members() throws Exception {
        assertThat(consumerGroupMemberCount("group-never-joined-" + UUID.randomUUID())).isZero();
    }

    /**
     * The CloudEvent-source twin of {@code KafkaDomainEventSourceTest}'s
     * {@code an_unreadable_live_filter_leaves_the_group_immediately_even_under_static_membership}. A permanently
     * failed catch-up (the fold throws for the one historical event, as in
     * {@link KafkaCloudEventSourceCatchUpFailureParkTest}) reports {@link RoutingOutcome#REFUSED} for the next
     * live event and stops this source for good. Under {@code group.instance.id} (static membership) an ordinary
     * {@code Consumer.close()} deliberately keeps the assignment in place rather than leaving, correct for a
     * caller restarting the same source but wrong for a permanent stop with nothing coming back to reclaim it.
     * Proves the permanent stop still forces an immediate departure on this configuration.
     */
    @Test
    void a_permanently_failed_catch_up_leaves_the_group_immediately_even_under_static_membership() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        Map<String, Object> consumerConfig = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "instance-" + UUID.randomUUID(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing());
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("s1", List.of(orderPlaced("historical")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, liveFeed, null);

        // Built before the catch-up starts, since its build() makes the liveFeedReady() call and a call made after the
        // catch-up read the store is refused. It publishes nothing until the catch-up has failed.
        KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig, liveFeed)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build();
        try {
            Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
                throw new RuntimeException("simulated catch-up fold failure for " + ce.getId());
            });
            assertThatThrownBy(() -> subscription.waitUntilStarted(Duration.ofSeconds(5)))
                    .as("the catch-up replay must have failed and propagated the failure")
                    .hasMessageContaining("simulated catch-up fold failure");

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(consumerGroupMemberCount(groupId)).isEqualTo(1));

            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(consumerGroupMemberCount(groupId)).isZero());
            assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isNull();
        } finally {
            source.close();
        }
    }

    /**
     * A handler throwing something the delivery failure policy does not route, an {@link Error} or a checked
     * exception it never declared, ends the loop thread. The source has to leave the group on the way out, even
     * under static membership, where an ordinary close keeps the partitions assigned until
     * {@code session.timeout.ms} runs out.
     */
    @ParameterizedTest
    @MethodSource("failuresTheDeliveryFailurePolicyDoesNotRoute")
    void a_handler_failure_the_delivery_failure_policy_does_not_route_leaves_the_group_immediately_even_under_static_membership(
            Throwable failure) throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        Map<String, Object> consumerConfig = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "instance-" + UUID.randomUUID(),
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "60000",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicInteger attempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            attempts.incrementAndGet();
            sneakyThrow(failure);
        });

        KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig, model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build();
        try {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(consumerGroupMemberCount(groupId)).isEqualTo(1));

            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            // The loop thread rethrows the failure after leaving the group, and Awaitility would otherwise fail
            // this wait with it before checking the member count.
            await().atMost(Duration.ofSeconds(10)).dontCatchUncaughtExceptions().untilAsserted(() ->
                    assertThat(consumerGroupMemberCount(groupId)).isZero());
            assertThat(attempts).hasValue(1);
            assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isNull();
        } finally {
            source.close();
        }
    }

    /**
     * A handler that sets the loop thread's interrupt flag and then fails stages nothing, so the flag is still set when
     * the next {@code poll()} runs. That poll throws Kafka's {@code InterruptException}, which sets the flag again.
     * Unless the source clears it, every later poll throws the same way and the backoff sleep returns at once, so the
     * loop logs a failed iteration thousands of times a second.
     */
    @Test
    void a_handler_that_interrupts_the_loop_thread_does_not_spin_the_poll_loop() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        AtomicInteger attempts = new AtomicInteger();
        model.subscribe("sub", cloudEvent -> {
            if (attempts.incrementAndGet() == 1) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("simulated failure after interrupting");
            }
        });
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(KafkaCloudEventSource.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(attempts).hasPositiveValue());
            Thread.sleep(POLL_TIMEOUT.toMillis() * 20);

            assertThat(logged(appender, groupId, "failed this iteration")).isLessThan(5);
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
        } finally {
            logger.detachAppender(appender);
        }
    }

    /**
     * {@code commitSync} on an interrupted thread throws Kafka's {@code InterruptException}, which is not retriable,
     * right after its first attempt to send the commit and without waiting to learn whether the broker applied it. A
     * handler that sets the loop thread's interrupt flag and returns normally must not fail the commit of its batch.
     */
    @Test
    void a_handler_that_interrupts_the_loop_thread_does_not_fail_the_commit_of_its_batch() {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> Thread.currentThread().interrupt());
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(KafkaCloudEventSource.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig(groupId), model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(committedOffset(groupId, new TopicPartition(topic, 0))).isEqualTo(1L));
            assertThat(logged(appender, groupId, "Failed to commit")).isZero();
        } finally {
            logger.detachAppender(appender);
        }
    }

    /**
     * {@code Consumer#close} on an interrupted thread throws Kafka's {@code InterruptException} from its leave-group
     * step, right after one non-blocking attempt to send the request, and skips waiting for it to go out. A handler
     * that sets the loop thread's interrupt flag and then throws an {@link Error} must still get a whole close.
     */
    @Test
    void a_handler_that_interrupts_the_loop_thread_and_then_throws_an_error_still_closes_the_consumer_cleanly() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        Map<String, Object> consumerConfig = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "instance-" + UUID.randomUUID(),
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "60000",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            Thread.currentThread().interrupt();
            throw new Error("simulated handler error after interrupting");
        });
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(KafkaCloudEventSource.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig, model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build();
        try {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(consumerGroupMemberCount(groupId)).isEqualTo(1));

            publishCloudEvent(topic, "stream-1", orderPlaced("id-1"));

            await().atMost(Duration.ofSeconds(10)).dontCatchUncaughtExceptions().untilAsserted(() ->
                    assertThat(consumerGroupMemberCount(groupId)).isZero());
            // Joins the loop thread, so its own close of the Consumer has finished before the log is read
            source.close();
            assertThat(logged(appender, groupId, "Failed to close the Kafka consumer cleanly")).isZero();
        } finally {
            source.close();
            logger.detachAppender(appender);
        }
    }

    @Test
    void a_new_consumer_group_that_sets_no_auto_offset_reset_receives_an_event_published_before_the_source_was_built() {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));
        Map<String, Object> consumerConfig = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        assertThat(consumerConfig).doesNotContainKey(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG);
        publishCloudEvent(topic, "stream-1", orderPlaced("published-before-build"));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig, model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(handled).extracting(CloudEvent::getId).containsExactly("published-before-build"));
        }
    }

    @Test
    void a_new_consumer_group_that_sets_auto_offset_reset_latest_skips_an_event_published_before_the_source_was_built_but_receives_one_published_after() throws Exception {
        String groupId = "group-" + UUID.randomUUID();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent));
        Map<String, Object> consumerConfig = new HashMap<>(consumerConfig(groupId));
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        publishCloudEvent(topic, "stream-1", orderPlaced("published-before-build"));

        try (KafkaCloudEventSource source = KafkaCloudEventSource.builder(consumerConfig, model)
                .bindings(Set.of(KafkaDestination.of(topic)))
                .pollTimeout(POLL_TIMEOUT)
                .build()) {
            awaitPartitionsAssigned(groupId, Set.of(new TopicPartition(topic, 0)));

            // Under latest the start position is set on the first poll after assignment, and a probe published
            // before that poll is skipped, so every retry publishes a new probe
            AtomicInteger probes = new AtomicInteger();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                publishCloudEvent(topic, "stream-1", orderPlaced("published-after-assignment-" + probes.incrementAndGet()));
                assertThat(handled).extracting(CloudEvent::getId).anyMatch(id -> id.startsWith("published-after-assignment-"));
            });
        }
        assertThat(handled).extracting(CloudEvent::getId).doesNotContain("published-before-build");
    }

    // Counts only what this test's own source logged, since its loop thread's name contains the group id
    private static long logged(ListAppender<ILoggingEvent> appender, String groupId, String text) {
        synchronized (appender) {
            return appender.list.stream()
                    .filter(event -> event.getThreadName().contains(groupId) && event.getFormattedMessage().contains(text))
                    .count();
        }
    }

    static Stream<Throwable> failuresTheDeliveryFailurePolicyDoesNotRoute() {
        return Stream.of(new Error("simulated handler error"), new IOException("simulated undeclared checked exception"));
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }

    private Map<String, Object> consumerConfig(String groupId) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    }

    private static CloudEvent orderPlaced(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("com.acme.OrderPlaced")
                .withExtension("streamid", "stream-1")
                .build();
    }

}
