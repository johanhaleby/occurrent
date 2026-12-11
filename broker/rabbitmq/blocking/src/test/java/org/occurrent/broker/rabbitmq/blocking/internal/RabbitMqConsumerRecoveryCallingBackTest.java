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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

class RabbitMqConsumerRecoveryCallingBackTest {

    private static final String TAG = "consumer-tag";

    private final RabbitMqConsumerRecovery recovery = new RabbitMqConsumerRecovery(new AtomicReference<>(), "queue", LoggerFactory.getLogger(RabbitMqConsumerRecoveryCallingBackTest.class));
    private final Consumer consumer = recovery.consumer((tag, delivery) -> {
    }, tag -> {
    });

    @Test
    void nothing_is_calling_back_before_the_consumer_is_registered() {
        assertThat(recovery.isCallingBack()).isFalse();
    }

    @Test
    void the_client_may_call_back_from_handleConsumeOk_until_handleCancelOk() {
        consumer.handleConsumeOk(TAG);
        assertThat(recovery.isCallingBack()).isTrue();

        consumer.handleCancelOk(TAG);
        assertThat(recovery.isCallingBack()).isFalse();
    }

    @Test
    void a_cancel_from_the_broker_ends_it() throws Exception {
        consumer.handleConsumeOk(TAG);

        consumer.handleCancel(TAG);

        assertThat(recovery.isCallingBack()).isFalse();
    }

    @Test
    void a_shutdown_signal_ends_it() {
        consumer.handleConsumeOk(TAG);

        consumer.handleShutdownSignal(TAG, mock(ShutdownSignalException.class));

        assertThat(recovery.isCallingBack()).isFalse();
    }

    @Test
    void it_stays_true_until_every_registered_consumer_has_ended() {
        Consumer second = recovery.consumer((tag, delivery) -> {
        }, tag -> {
        });
        consumer.handleConsumeOk("first");
        second.handleConsumeOk("second");

        consumer.handleCancelOk("first");
        assertThat(recovery.isCallingBack()).isTrue();

        second.handleCancelOk("second");
        assertThat(recovery.isCallingBack()).isFalse();
    }

    @Test
    void a_consumer_registered_again_does_not_count_as_one_more_consumer_calling_back() {
        recovery.attachTo(recoverableConnection(), mock(Channel.class));
        consumer.handleConsumeOk(TAG);
        consumer.handleConsumeOk(TAG);

        consumer.handleShutdownSignal(TAG, mock(ShutdownSignalException.class));

        assertThat(recovery.isCallingBack()).isFalse();
    }

    @Test
    void a_second_handleConsumeOk_from_a_recoverable_wrapper_keeps_the_consumer_calling_back() {
        // Given
        recovery.attachTo(recoverableConnection(), mock(Channel.class));
        consumer.handleConsumeOk(TAG);

        // When
        consumer.handleConsumeOk(TAG);

        // Then
        assertThat(recovery.isCallingBack()).isTrue();
    }

    @Test
    void a_consumer_recovered_by_the_client_is_calling_back_again_after_it_ended() {
        recovery.attachTo(mock(Connection.class), mock(Channel.class));
        consumer.handleConsumeOk(TAG);
        consumer.handleShutdownSignal(TAG, mock(ShutdownSignalException.class));

        consumer.handleConsumeOk(TAG);

        assertThat(recovery.isCallingBack()).isTrue();
    }

    @Test
    void ending_a_tag_that_was_never_registered_changes_nothing() {
        consumer.handleConsumeOk(TAG);

        consumer.handleCancelOk("another-tag");

        assertThat(recovery.isCallingBack()).isTrue();
    }

    private static Connection recoverableConnection() {
        return mock(Connection.class, withSettings().extraInterfaces(Recoverable.class));
    }
}
