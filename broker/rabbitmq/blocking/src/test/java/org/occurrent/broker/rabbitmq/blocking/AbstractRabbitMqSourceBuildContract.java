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

import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.retry.RetryStrategy;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The contract of a source's build against the live feed fence (the refusal of a ready that comes after a catch-up has
 * read, and what the build does and does not leave behind), written once for both source types. A concrete subclass
 * says how to make an owner and build a source on it. The tests are public so that the subclass in another package
 * inherits them.
 */
// A separate thread, since the client's RPC waits ignore an interrupt
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public abstract class AbstractRabbitMqSourceBuildContract extends AbstractRabbitMqSourceRetryContract {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void a_wrapper_around_a_recovering_connection_is_refused_and_its_channel_is_closed(boolean topologyRecovery) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(amqpUrl());
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(topologyRecovery);
        try (AutorecoveringConnection connection = (AutorecoveringConnection) factory.newConnection()) {
            RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection);
            Owner owner = owner();

            assertThatThrownBy(() -> owner.build(spec().connection(wrapped.connection())))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("AutorecoveringConnection");

            assertThat(wrapped.channels()).hasSize(1);
            assertThat(wrapped.channel(0).channel().isOpen()).isFalse();
            assertThat(connection.isOpen()).isTrue();
            assertThat(connection.getRecordedConsumers()).isEmpty();
            assertThat(owner.isLiveFeedReady()).isFalse();
        }
    }

    @Test
    public void T18_a_source_built_after_a_catch_up_read_is_refused_and_leaves_no_open_channel_and_its_queue() throws Exception {
        // Given
        Owner owner = owner();
        owner.build(spec());
        owner.catchUpAndWait();
        RabbitMqInstrumentedConnection wrapped = instrumentedPlainConnection();
        String queue = newQueue();

        // When
        Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> owner.build(spec(queue).connection(wrapped.connection())));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining(queue);
        assertThat(wrapped.channels()).as("channels the refused build opened").hasSize(1);
        assertThat(wrapped.channel(0).channel().isOpen()).as("the refused build's channel is open").isFalse();
        assertThat(adminChannel.queueDeclarePassive(queue).getQueue()).as("the refused build's queue").isEqualTo(queue);
    }

    @Test
    public void T18_the_refusal_of_a_second_source_on_a_shared_queue_leaves_its_binding_and_the_first_source_consuming() throws Exception {
        // Given
        String queue = newQueue();
        String onlyTheSecondSourceBinds = TYPE + ".only-b";
        Owner owner = owner();
        owner.build(spec(queue));
        owner.catchUpAndWait();

        // When
        Spec second = spec(queue).bindings(Set.of(destination(exchange, TYPE), destination(exchange, onlyTheSecondSourceBinds)));
        assertThatThrownBy(() -> owner.build(second)).isExactlyInstanceOf(IllegalStateException.class);

        // Then
        awaitConsumerCount(queue, 1);
        publish(onlyTheSecondSourceBinds, "via-the-binding-the-refusal-left");
        awaitHandled(owner, "via-the-binding-the-refusal-left");
        assertThat(owner.handled()).as("ids the first source's handler received").containsExactly("via-the-binding-the-refusal-left");
    }

    @Test
    public void T19_events_around_the_cutoff_of_the_replay_are_handled_once_when_two_sources_were_built_before_the_catch_up() throws Exception {
        // Given
        String firstQueue = newQueue();
        String secondQueue = newQueue();
        String onlyTheSecondQueue = TYPE + ".only-b";
        Owner owner = owner();
        owner.build(spec(firstQueue));
        owner.build(spec(secondQueue).bindings(Set.of(destination(exchange, onlyTheSecondQueue))));
        owner.storeEvent("before");
        publish(onlyTheSecondQueue, "before");
        // Stored and published once the replay's first read has pulled, so after the cutoff the read took
        owner.reader().afterTheFirstReadHasPulled(() -> {
            try {
                owner.storeEvent("during");
                publish(onlyTheSecondQueue, "during");
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        // When
        owner.catchUpAndWait();
        publish(onlyTheSecondQueue, "after");

        // Then
        awaitHandled(owner, "before", "during", "after");
        await().during(java.time.Duration.ofMillis(300)).atMost(TIMEOUT)
                .untilAsserted(() -> assertThat(owner.handled()).as("ids the handler received").containsExactlyInAnyOrder("before", "during", "after"));
    }

    @Test
    public void T20_a_source_closed_after_a_catch_up_read_is_not_built_again() {
        // Given
        Owner owner = owner();
        Spec spec = spec();
        Built first = owner.build(spec);
        owner.catchUpAndWait();
        first.close();

        // When
        Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> owner.build(spec));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    public void T21_a_source_closed_before_any_catch_up_is_built_again_and_the_catch_up_then_reads() {
        // Given
        Owner owner = owner();
        Spec spec = spec();
        owner.build(spec).close();

        // When
        Built second = owner.build(spec);
        owner.catchUpAndWait();

        // Then
        assertThat(second.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(owner.reader().hasRead()).as("the catch-up read").isTrue();
    }

    @Test
    public void T22_a_build_that_failed_on_an_unknown_exchange_is_refused_when_it_is_built_again_after_a_catch_up() throws Exception {
        // Given
        Owner owner = owner();
        owner.build(spec());
        String lateExchange = "late-exchange-" + UUID.randomUUID();
        Spec second = spec().bindings(Set.of(destination(lateExchange, TYPE))).retryStrategy(RetryStrategy.none());
        assertThatThrownBy(() -> owner.build(second)).isInstanceOf(RabbitMqSourceException.class);
        owner.catchUpAndWait();
        adminChannel.exchangeDeclare(lateExchange, "topic", false, true, null);

        // When
        Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> owner.build(second));

        // Then
        assertThat(thrown).as("the second build reaches its ready, which the catch-up that read has made too late").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    public void T42_a_refused_source_consumes_nothing_and_leaves_its_messages_unredelivered() throws Exception {
        // Given
        Owner owner = owner();
        owner.build(spec());
        owner.catchUpAndWait();
        String queue = newQueue();
        String ownKey = "refused-" + UUID.randomUUID();
        declareQueue(queue, ownKey);
        publish(ownKey, "m1");
        publish(ownKey, "m2");
        RabbitMqInstrumentedConnection wrapped = instrumentedPlainConnection();

        // When
        assertThatThrownBy(() -> owner.build(spec(queue).declareTopology(false).connection(wrapped.connection()))).isExactlyInstanceOf(IllegalStateException.class);

        // Then
        assertThat(wrapped.channel(0).calls("basicConsume")).as("basicConsume calls of the refused source").isZero();
        assertThat(owner.handled()).as("ids the handler received").doesNotContain("m1", "m2");
        for (int i = 0; i < 2; i++) {
            GetResponse response = adminChannel.basicGet(queue, false);
            assertThat(response).as("message " + i + " is still on the queue").isNotNull();
            assertThat(response.getEnvelope().isRedeliver()).as("redelivered").isFalse();
        }
    }

    @Test
    public void T42_the_poll_of_a_refused_source_is_parked_at_its_gate_and_ends_with_the_refusal() throws Exception {
        // Given
        Owner owner = owner();
        owner.build(spec());
        owner.catchUpAndWait();
        ParkedPollScheduler parked = new ParkedPollScheduler();

        // When
        assertThatThrownBy(() -> owner.build(spec().pollScheduler(() -> parked))).isExactlyInstanceOf(IllegalStateException.class);

        // Then
        assertThat(parked.pollWasParkedAtItsGate()).as("the poll was parked at its gate before the ready was refused").isTrue();
        parked.pollThread().join(TIMEOUT.toMillis());
        assertThat(parked.pollThread().isAlive()).as("the poll of the refused source is still parked").isFalse();
    }

    /**
     * {@code true} for an owner that is only ready for live delivery once its catch-up has replayed, which happens
     * after the ready was accepted, so the poll parked at the gate can find it not ready and a later poll consumes.
     */
    protected boolean liveReadinessFollowsTheReady() {
        return false;
    }

    private ParkedPollScheduler parkedPoll() {
        ParkedPollScheduler parked = new ParkedPollScheduler();
        return liveReadinessFollowsTheReady() ? parked.thenPollingEvery(java.time.Duration.ofMillis(50)) : parked;
    }

    @Test
    public void T54_the_poll_that_ran_before_the_ready_consumes_at_the_admit_with_declare_topology_true() throws Exception {
        // Given
        String queue = "ttl-" + newQueue();
        String policy = "ttl-policy-" + UUID.randomUUID();
        execInBroker("rabbitmqctl", "set_policy", policy, "^" + queue + "$", "{\"message-ttl\":200}", "--apply-to", "queues");
        try {
            Owner owner = owner();
            owner.startCatchUp();
            ParkedPollScheduler parked = parkedPoll();

            // When
            owner.build(spec(queue).pollScheduler(() -> parked).pollInterval(java.time.Duration.ofHours(1)));

            // Then
            assertThat(parked.pollWasParkedAtItsGate()).as("the poll was parked at its gate before the ready").isTrue();
            awaitConsumerCount(queue, 1);
            publish(TYPE, "E");
            awaitHandled(owner, "E");
        } finally {
            execInBroker("rabbitmqctl", "clear_policy", policy);
        }
    }

    @Test
    public void T54_the_poll_that_ran_before_the_ready_consumes_at_the_admit_with_declare_topology_false() throws Exception {
        // Given
        String queue = newQueue();
        adminChannel.queueDeclare(queue, true, false, false, Map.of("x-message-ttl", 200));
        adminChannel.queueBind(queue, exchange, TYPE);
        Owner owner = owner();
        owner.startCatchUp();
        ParkedPollScheduler parked = parkedPoll();

        // When
        owner.build(spec(queue).declareTopology(false).pollScheduler(() -> parked).pollInterval(java.time.Duration.ofHours(1)));

        // Then
        assertThat(parked.pollWasParkedAtItsGate()).as("the poll was parked at its gate before the ready").isTrue();
        awaitConsumerCount(queue, 1);
        publish(TYPE, "E");
        awaitHandled(owner, "E");
    }

    @Test
    public void T27_a_missing_queue_fails_the_build_after_one_attempt_and_the_model_is_not_ready_until_it_is_declared() throws Exception {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        RabbitMqInstrumentedConnection wrapped = instrumentedPlainConnection();

        // When
        Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> owner.build(spec(queue).declareTopology(false).connection(wrapped.connection())));

        // Then
        assertThat(thrown).isInstanceOf(RabbitMqSourceException.class).hasMessageContaining("Failed to declare topology");
        assertThat(rootChain(thrown)).as("the failure chain has the broker's 404").contains("404");
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
        assertThat(owner.isLiveFeedReady()).as("ready after the failed build").isFalse();

        // And when the queue exists
        declareQueue(queue, TYPE);
        owner.build(spec(queue).declareTopology(false));
        assertThat(owner.isLiveFeedReady()).as("ready after the build that found the queue").isTrue();
    }

    @Test
    public void T28_a_missing_queue_that_is_declared_between_attempts_is_found_by_a_retry_that_retries_everything() throws Exception {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        RabbitMqInstrumentedConnection wrapped = instrumentedPlainConnection();
        AtomicInteger errors = new AtomicInteger();
        RetryStrategy retry = retryEverything().onError(error -> {
            if (errors.incrementAndGet() == 2) {
                try {
                    declareQueue(queue, TYPE);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        });

        // When
        owner.build(spec(queue).declareTopology(false).connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(errors.get()).as("failed attempts").isEqualTo(2);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel(), one fresh channel per attempt").isEqualTo(3);
        assertThat(owner.isLiveFeedReady()).as("ready once the build returned").isTrue();
    }

    @Test
    public void T29_an_existing_queue_builds_and_the_model_is_ready_with_declare_topology_false() throws Exception {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        declareQueue(queue, TYPE);

        // When
        Built built = owner.build(spec(queue).declareTopology(false));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(owner.isLiveFeedReady()).as("ready").isTrue();
    }

    protected static String rootChain(Throwable throwable) {
        StringBuilder chain = new StringBuilder();
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            chain.append(current).append(" | ");
        }
        return chain.toString();
    }

    protected static List<String> newList() {
        return new CopyOnWriteArrayList<>();
    }

    protected static CountDownLatch latch() {
        return new CountDownLatch(1);
    }
}
