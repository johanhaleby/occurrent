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

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConfirmPublisher;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import com.rabbitmq.client.Channel;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * A {@link RabbitMqDeliveryFailureAction} that parks through a mocked {@link RabbitMqConfirmPublisher}, which
 * confirms every publish. Public because {@link RabbitMqConfirmPublisher} is package-private and a test in the
 * {@code domain} package cannot name it.
 */
public final class ParkingFailureActionWithMockedPublisher {

    private ParkingFailureActionWithMockedPublisher() {
    }

    public static RabbitMqDeliveryFailureAction over(Channel channel, RabbitMqSourceListenerCalls listener) {
        return over(channel, listener, new AtomicInteger());
    }

    /**
     * @param publishes Incremented for every parking copy the returned action publishes
     */
    public static RabbitMqDeliveryFailureAction over(Channel channel, RabbitMqSourceListenerCalls listener, AtomicInteger publishes) {
        RabbitMqConfirmPublisher publisher = mock(RabbitMqConfirmPublisher.class);
        doAnswer(invocation -> {
            publishes.incrementAndGet();
            return null;
        }).when(publisher).publishForParking(any(), any(), any(), any());
        return new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.PARK, publisher,
                RabbitMqDestination.of("exchange", "routingKey"), LoggerFactory.getLogger(ParkingFailureActionWithMockedPublisher.class), listener);
    }
}
