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
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.slf4j.LoggerFactory;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * {@link RabbitMqDeliveryFailureAction#publishToParking(BasicProperties, byte[])} against a mocked {@link Channel} and
 * a mocked {@link RabbitMqConfirmPublisher}. A publish the broker refuses or returns is a failure a real broker has no
 * way to force on demand here. The caller keeps the delivery unacknowledged whenever this returns {@code false}, so the
 * queue stays the only copy until a park is confirmed.
 */
class RabbitMqDeliveryFailureActionPublishToParkingTest {

    private static final RabbitMqDestination PARKING_DESTINATION = RabbitMqDestination.of("exchange", "routingKey");

    private final Channel channel = mock(Channel.class);
    private final RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);

    @Test
    void a_publish_that_fails_returns_false_and_neither_acknowledges_nor_negatively_acknowledges() throws Exception {
        doThrow(new RabbitMqPublishException("publish failed")).when(parkingPublisher).publish(anyString(), anyString(), any(), any());

        boolean parked = parking().publishToParking(new BasicProperties(), new byte[0]);

        assertThat(parked).isFalse();
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void a_publish_that_is_confirmed_returns_true_and_does_not_acknowledge_the_original() throws Exception {
        boolean parked = parking().publishToParking(new BasicProperties(), new byte[0]);

        assertThat(parked).isTrue();
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void the_parked_copy_is_persistent_and_has_no_expiration_whatever_the_original_had() throws Exception {
        BasicProperties original = new BasicProperties.Builder().deliveryMode(1).expiration("1000").correlationId("c-1").build();
        byte[] body = "payload".getBytes();

        parking().publishToParking(original, body);

        ArgumentCaptor<BasicProperties> parkedProperties = ArgumentCaptor.forClass(BasicProperties.class);
        verify(parkingPublisher).publish(eq("exchange"), eq("routingKey"), parkedProperties.capture(), eq(body));
        assertThat(parkedProperties.getValue().getDeliveryMode()).isEqualTo(2);
        assertThat(parkedProperties.getValue().getExpiration()).isNull();
        assertThat(parkedProperties.getValue().getCorrelationId()).isEqualTo("c-1");
    }

    @Test
    void the_parked_copy_carries_the_destinations_own_headers_next_to_the_originals() throws Exception {
        RabbitMqDestination destination = RabbitMqDestination.of("exchange", "routingKey").withHeaders(Map.of("parked-reason", "handler-failure"));
        BasicProperties original = new BasicProperties.Builder().headers(Map.of("tenant", "acme")).build();

        new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.PARK, parkingPublisher, destination, LoggerFactory.getLogger(getClass()))
                .publishToParking(original, new byte[0]);

        ArgumentCaptor<BasicProperties> parkedProperties = ArgumentCaptor.forClass(BasicProperties.class);
        verify(parkingPublisher).publish(eq("exchange"), eq("routingKey"), parkedProperties.capture(), any());
        assertThat(parkedProperties.getValue().getHeaders()).containsEntry("tenant", "acme").containsEntry("parked-reason", "handler-failure");
    }

    @Test
    void a_REDELIVER_action_returns_false_and_publishes_nothing() {
        RabbitMqDeliveryFailureAction redelivering = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(getClass()));

        boolean parked = redelivering.publishToParking(new BasicProperties(), new byte[0]);

        assertThat(parked).isFalse();
        verifyNoInteractions(parkingPublisher);
    }

    private RabbitMqDeliveryFailureAction parking() {
        return new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.PARK, parkingPublisher, PARKING_DESTINATION,
                LoggerFactory.getLogger(getClass()));
    }
}
