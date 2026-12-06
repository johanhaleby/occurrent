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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Built;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Owner;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Spec;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.broker.kafka.blocking.KafkaSourceContract.TIMEOUT;
import static org.occurrent.broker.kafka.blocking.KafkaSourceContract.event;

/**
 * The contract of a Kafka source's build against a real broker and the live feed fence: the loop that waits at its
 * gate until the ready was accepted, a refusal that closes the consumer without a poll, and the start position of a
 * new group. Written once for both source types. A concrete subclass says how to make an owner. The tests are public
 * so that the subclass in another package inherits them.
 */
public abstract class AbstractKafkaSourceBuildContract extends KafkaTestSupport {

    private final List<Owner> owners = new CopyOnWriteArrayList<>();

    protected abstract Owner newOwner();

    protected final Owner owner() {
        Owner owner = newOwner();
        owners.add(owner);
        return owner;
    }

    @AfterEach
    public void shutdownEveryOwner() {
        owners.forEach(Owner::shutdown);
    }

    @Test
    public void T30_a_source_built_after_a_catch_up_read_is_refused_and_its_consumer_never_polls() throws Exception {
        // Given
        String otherTopic = createTopic(1);
        try {
            Owner owner = owner();
            publishCloudEvent(topic, "stream-1", event("published-before-the-build"));
            owner.readyAndCatchUp();
            String group = newGroup();
            LoopThreads loop = new LoopThreads("kafka-test-loop").holdTheBuildUntilTheLoopIsParked(() -> {
            });
            Spec spec = spec(group, topic, otherTopic).loopThreadFactory(loop);

            // When
            Throwable thrown = catchThrowable(() -> owner.build(spec));

            // Then
            assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).hasCauseInstanceOf(IllegalStateException.class);
            assertThat(thrown).hasMessage(owner.sourceType() + " for group \"" + group + "\" on topics "
                    + Stream.of(topic, otherTopic).sorted().toList() + ": " + thrown.getCause().getMessage());
            assertThat(thrown.getSuppressed()).as("suppressed on the refusal").isEmpty();
            assertThat(loop.parkedAtGate()).as("the loop was parked at its gate before the build reached its ready").isTrue();
            assertThat(loop.hasEnded()).as("the loop thread has ended").isTrue();
            assertThat(RecordingConsumerInterceptor.closedOn(group)).as("threads that closed the consumer").containsExactly(loop.threadName());
            assertThat(owner.handled()).as("ids the handler received").isEmpty();
            assertThat(committedOffset(group, new TopicPartition(topic, 0))).as("offset the group committed").isNull();
            assertThat(committedOffset(group, new TopicPartition(otherTopic, 0))).as("offset the group committed on the other topic").isNull();
            assertThat(consumerGroupMemberCount(group)).as("members of the group").isZero();
        } finally {
            deleteTopic(otherTopic);
        }
    }

    @Test
    public void T30_control_a_source_whose_ready_was_accepted_consumes_and_commits_a_record_published_before_the_build() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        publishCloudEvent(topic, "stream-1", event("published-before-the-build"));
        String group = newGroup();

        // When
        owner.build(spec(group, topic));

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received").containsExactly("published-before-the-build"));
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(committedOffset(group, new TopicPartition(topic, 0))).as("offset the group committed").isEqualTo(1L));
    }

    @Test
    public void the_loop_is_parked_before_its_first_poll_while_the_build_is_held_before_its_ready_and_polls_only_after_the_build_returned() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        publishCloudEvent(topic, "stream-1", event("published-before-the-build"));
        String group = newGroup();
        AtomicReference<Boolean> readyWhileHeld = new AtomicReference<>();
        AtomicReference<Integer> membersWhileHeld = new AtomicReference<>();
        AtomicReference<Long> committedWhileHeld = new AtomicReference<>();
        AtomicReference<List<String>> handledWhileHeld = new AtomicReference<>();
        LoopThreads loop = new LoopThreads("kafka-test-loop").holdTheBuildUntilTheLoopIsParked(() -> {
            readyWhileHeld.set(owner.isLiveFeedReady());
            handledWhileHeld.set(List.copyOf(owner.handled()));
            try {
                membersWhileHeld.set(consumerGroupMemberCount(group));
                committedWhileHeld.set(committedOffset(group, new TopicPartition(topic, 0)));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        // When
        Built built = owner.build(spec(group, topic).loopThreadFactory(loop));

        // Then
        assertThat(loop.holdFailure()).as("what the check made while the build was held threw").isNull();
        assertThat(loop.parkedAtGate()).as("the loop was parked at its gate while the build was held").isTrue();
        assertThat(readyWhileHeld.get()).as("live feed ready while the build was held").isFalse();
        assertThat(membersWhileHeld.get()).as("members of the group while the build was held").isZero();
        assertThat(committedWhileHeld.get()).as("offset committed while the build was held").isNull();
        assertThat(handledWhileHeld.get()).as("ids handled while the build was held").isEmpty();
        KafkaAdmissionGate gate = built.admission();
        assertThat(gate.isAdmitted()).as("admitted once the build returned").isTrue();
        assertThat(gate.hasWaitingThread()).as("a thread waits at the gate once the build returned").isFalse();
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received").containsExactly("published-before-the-build"));
    }

    @Test
    public void T31_a_source_closed_after_a_catch_up_read_is_not_built_again() {
        // Given
        Owner owner = owner();
        String group = newGroup();
        Built first = owner.build(spec(group, topic));
        owner.catchUpAndWait();
        first.close();

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec(group, topic)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(owner.sourceType() + " for group \"" + group + "\" on topics [" + topic + "]: ");
    }

    @Test
    public void T32_two_sources_built_before_the_catch_up_both_return_and_the_catch_up_then_reads() {
        // Given
        Owner owner = owner();

        // When
        owner.build(spec(newGroup(), topic));
        owner.build(spec(newGroup(), topic));
        owner.catchUpAndWait();

        // Then
        assertThat(owner.isLiveFeedReady()).as("live feed ready").isTrue();
        assertThat(owner.reader().hasRead()).as("the catch-up read the event store").isTrue();
    }

    @Test
    public void T53_by_duration_starts_a_new_group_at_the_first_record_inside_the_duration_and_skips_the_older_record_as_its_javadoc_states() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        long now = System.currentTimeMillis();
        publishCloudEventWithTimestamp(topic, now - Duration.ofHours(3).toMillis(), "stream-1", event("OLD"));
        publishCloudEventWithTimestamp(topic, now, "stream-1", event("NEW"));
        ch.qos.logback.classic.Logger sourceLogger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(owner.sourceClass());
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        sourceLogger.addAppender(log);

        try {
            // When
            owner.build(spec(newGroup(), topic).config(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "by_duration:PT1H"));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received").isNotEmpty());
            publishCloudEvent(topic, "stream-1", event("AFTER"));

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received, in order").containsExactly("NEW", "AFTER"));
            assertThat(log.list).as("warnings and errors the source logged").noneMatch(logged -> logged.getLevel().isGreaterOrEqual(Level.WARN));
        } finally {
            sourceLogger.detachAppender(log);
            log.stop();
        }
    }

    @Test
    public void T53_control_earliest_starts_a_new_group_at_the_older_record_so_the_skip_is_the_by_duration_scope_and_not_the_topic() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        long now = System.currentTimeMillis();
        publishCloudEventWithTimestamp(topic, now - Duration.ofHours(3).toMillis(), "stream-1", event("OLD"));
        publishCloudEventWithTimestamp(topic, now, "stream-1", event("NEW"));

        // When
        owner.build(spec(newGroup(), topic).config(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received, in order").containsExactly("OLD", "NEW"));
    }

    protected final Spec spec(String group, String... topics) {
        return new Spec(bootstrapServers(), group, topics)
                .config(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, RecordingConsumerInterceptor.class.getName());
    }

    protected static String newGroup() {
        return "group-" + UUID.randomUUID();
    }
}
