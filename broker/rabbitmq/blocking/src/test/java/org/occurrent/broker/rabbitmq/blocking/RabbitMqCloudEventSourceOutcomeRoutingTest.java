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
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow.ReceivedDelivery;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome.Disposition;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link RabbitMqCloudEventSource#route(RoutingOutcome, long, BasicProperties, byte[])} against a mocked
 * {@link Channel}, one call per {@link RoutingOutcome}, with no broker behind it. The RabbitMQ half of what
 * {@code RoutingOutcomeTest} states for the outcomes themselves, so a mapping that compiles but sends an outcome
 * to the wrong branch fails here rather than on a queue somewhere. The tests that go through {@code handleDelivery}
 * put a mocked {@link PushSubscriptionModel} in front, so what the source does follows from the outcome
 * {@code acceptOrDefer(..)} returns and from nothing else.
 */
class RabbitMqCloudEventSourceOutcomeRoutingTest {

    private static final long DELIVERY_TAG = 42L;

    @ParameterizedTest
    @EnumSource(value = RoutingOutcome.class, names = {"DELIVERED", "FILTERED"})
    void an_outcome_a_caller_may_acknowledge_is_acknowledged_immediately(RoutingOutcome outcome) throws Exception {
        Channel channel = mock(Channel.class);

        Disposition disposition = sourceOver(channel, DeliveryFailurePolicy.REDELIVER)
                .route(outcome, DELIVERY_TAG, new BasicProperties(), new byte[0]);

        assertThat(disposition).isEqualTo(Disposition.ACKNOWLEDGE);
        verify(channel).basicAck(DELIVERY_TAG, false);
    }

    /**
     * The event-loss case. An acknowledgement on any of these three tells RabbitMQ the message was consumed when
     * nothing consumed it, and the queue is then the only copy that existed. Checked under both delivery failure
     * policies, since {@link DeliveryFailurePolicy#PARK} does acknowledge a parked message once its parking
     * publish is confirmed, and none of these three reaches parking.
     */
    @ParameterizedTest
    @EnumSource(value = RoutingOutcome.class, names = {"DEFERRED", "UNAVAILABLE", "REFUSED"})
    void an_outcome_a_caller_may_not_acknowledge_is_never_acknowledged_under_either_policy(RoutingOutcome outcome) throws Exception {
        Channel redelivering = mock(Channel.class);
        Channel parking = mock(Channel.class);

        sourceOver(redelivering, DeliveryFailurePolicy.REDELIVER).route(outcome, DELIVERY_TAG, new BasicProperties(), new byte[0]);
        sourceOverParking(parking, mock(RabbitMqConfirmPublisher.class)).route(outcome, DELIVERY_TAG, new BasicProperties(), new byte[0]);

        assertThat(outcome.mayAcknowledge()).isFalse();
        verify(redelivering, never()).basicAck(anyLong(), anyBoolean());
        verify(parking, never()).basicAck(anyLong(), anyBoolean());
    }

    /**
     * {@code DEFERRED} and {@code UNAVAILABLE} are held for the poll to release rather than sent through the
     * configured policy, so {@link DeliveryFailurePolicy#PARK} does not park them either. Parking exists to move a
     * failed message out of the retry loop, and neither of these is a failure.
     */
    @ParameterizedTest
    @EnumSource(value = RoutingOutcome.class, names = {"DEFERRED", "UNAVAILABLE"})
    void a_held_outcome_bypasses_the_delivery_failure_policy_including_parking(RoutingOutcome outcome) throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);

        Disposition disposition = sourceOverParking(channel, parkingPublisher)
                .route(outcome, DELIVERY_TAG, new BasicProperties(), new byte[0]);

        assertThat(disposition).isEqualTo(Disposition.HOLD);
        verify(parkingPublisher, never()).publishForParking(anyString(), anyString(), any(), any());
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    /**
     * {@code NOT_DELIVERABLE} is the one outcome the configured policy decides, so it is what does reach parking.
     * Paired with the test above, which is what shows the bypass is about the outcome rather than about parking
     * being unreachable from here.
     */
    @Test
    void not_deliverable_is_parked_when_the_policy_is_PARK() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        BasicProperties properties = new BasicProperties();

        Disposition disposition = sourceOverParking(channel, parkingPublisher)
                .route(RoutingOutcome.NOT_DELIVERABLE, DELIVERY_TAG, properties, new byte[0]);

        assertThat(disposition).isEqualTo(Disposition.FAIL);
        verify(parkingPublisher).publishForParking("exchange", "routingKey", properties, new byte[0]);
    }

    /**
     * A permanent refusal stops the source outright. Closing the consume channel is what requeues every tag this
     * source was still holding, so the messages stay visible on the queue for whoever fixes the registration.
     */
    @Test
    void refused_stops_the_source_and_closes_its_consume_channel() throws Exception {
        Channel channel = mock(Channel.class);

        Disposition disposition = sourceOver(channel, DeliveryFailurePolicy.REDELIVER)
                .route(RoutingOutcome.REFUSED, DELIVERY_TAG, new BasicProperties(), new byte[0]);

        assertThat(disposition).isEqualTo(Disposition.STOP);
        verify(channel).close();
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void a_returned_deferred_is_held_with_nothing_sent_to_the_channel_and_bypasses_the_failure_policy() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqCloudEventSource source = parkingSourceOver(modelReturning(RoutingOutcome.DEFERRED), channel, parkingPublisher);

        handleDelivery(source, delivery());

        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(channel, never()).basicReject(anyLong(), anyBoolean());
        verify(channel, never()).close();
        verify(parkingPublisher, never()).publishForParking(anyString(), anyString(), any(), any());
    }

    @Test
    void a_held_tag_whose_nack_fails_unexpectedly_stops_the_source_and_is_not_nacked_again() throws Exception {
        Channel channel = mock(Channel.class);
        doThrow(new IllegalStateException("thrown by a TrafficListener")).when(channel).basicNack(anyLong(), anyBoolean(), anyBoolean());
        RabbitMqCloudEventSource source = pollableSourceOver(new PushSubscriptionModel(DataFieldReader.refusing()), channel);
        source.route(RoutingOutcome.NOT_DELIVERABLE, DELIVERY_TAG, new BasicProperties(), new byte[0]);

        poll(source);
        poll(source);

        verify(channel, times(1)).basicNack(DELIVERY_TAG, false, true);
        verify(channel).close();
    }

    @Test
    void a_delivery_dispatched_to_the_consumer_after_a_stopping_poll_closed_the_channel_is_not_handled() throws Exception {
        Channel channel = mock(Channel.class);
        AtomicReference<Consumer> consumer = new AtomicReference<>();
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return "consumer-tag";
        });
        doThrow(new IllegalStateException("thrown by a TrafficListener")).when(channel).basicNack(anyLong(), anyBoolean(), anyBoolean());
        AtomicInteger handled = new AtomicInteger();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> handled.incrementAndGet());
        RabbitMqCloudEventSource source = pollableSourceOver(model, channel);
        poll(source);
        assertThat(consumer.get()).isNotNull();
        source.route(RoutingOutcome.NOT_DELIVERABLE, DELIVERY_TAG, new BasicProperties(), new byte[0]);
        poll(source);
        verify(channel).close();
        Delivery late = delivery(DELIVERY_TAG + 1);

        consumer.get().handleDelivery("consumer-tag", late.getEnvelope(), late.getProperties(), late.getBody());

        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(5)).until(() -> handled.get() == 0);
    }

    @Test
    void a_returned_not_deliverable_goes_to_the_failure_policy() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqCloudEventSource source = parkingSourceOver(modelReturning(RoutingOutcome.NOT_DELIVERABLE), channel, parkingPublisher);

        handleDelivery(source, delivery());

        verify(parkingPublisher).publishForParking(anyString(), anyString(), any(), any());
        verify(channel, never()).close();
    }

    @Test
    void a_returned_refused_stops_the_source_without_the_failure_policy() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqCloudEventSource source = parkingSourceOver(modelReturning(RoutingOutcome.REFUSED), channel, parkingPublisher);

        handleDelivery(source, delivery());

        verify(channel).close();
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(parkingPublisher, never()).publishForParking(anyString(), anyString(), any(), any());
    }

    @Test
    void a_filter_or_handler_failure_thrown_by_the_model_goes_to_the_failure_policy() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        PushSubscriptionModel model = mock(PushSubscriptionModel.class);
        when(model.acceptOrDefer(any(CloudEvent.class))).thenThrow(new IllegalStateException("handler failed"));
        RabbitMqCloudEventSource source = parkingSourceOver(model, channel, parkingPublisher);

        handleDelivery(source, delivery());

        verify(parkingPublisher).publishForParking(anyString(), anyString(), any(), any());
        verify(channel, never()).close();
    }

    private static PushSubscriptionModel modelReturning(RoutingOutcome outcome) {
        PushSubscriptionModel model = mock(PushSubscriptionModel.class);
        when(model.acceptOrDefer(any(CloudEvent.class))).thenReturn(outcome);
        return model;
    }

    private static RabbitMqCloudEventSource parkingSourceOver(PushSubscriptionModel model, Channel channel,
                                                              RabbitMqConfirmPublisher parkingPublisher) {
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.PARK,
                parkingPublisher, RabbitMqDestination.of("exchange", "routingKey"),
                LoggerFactory.getLogger(RabbitMqCloudEventSourceOutcomeRoutingTest.class));
        return new RabbitMqCloudEventSource(model, channel, "queue", 1, Duration.ofSeconds(1), failureAction, null, Duration.ofSeconds(1));
    }

    private static Delivery delivery() {
        return delivery(DELIVERY_TAG);
    }

    private static Delivery delivery(long deliveryTag) {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId("id-" + deliveryTag)
                .withSource(URI.create("urn:test"))
                .withType("com.acme.OrderPlaced")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"), properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    private static void handleDelivery(RabbitMqCloudEventSource source, Delivery delivery) throws Exception {
        Method method = RabbitMqCloudEventSource.class.getDeclaredMethod("handleDelivery", ReceivedDelivery.class);
        method.setAccessible(true);
        try {
            method.invoke(source, new ReceivedDelivery("consumer", delivery, 0, System.nanoTime()));
        } catch (InvocationTargetException e) {
            if (e.getTargetException() instanceof Exception exception) {
                throw exception;
            }
            throw e;
        }
    }

    private static void poll(RabbitMqCloudEventSource source) throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqCloudEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }

    private static RabbitMqCloudEventSource pollableSourceOver(PushSubscriptionModel model, Channel channel) {
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqCloudEventSourceOutcomeRoutingTest.class));
        return new RabbitMqCloudEventSource(model, channel, "queue", 1, Duration.ofSeconds(1), failureAction, subscriptionId -> true, Duration.ofSeconds(1));
    }

    private static RabbitMqCloudEventSource sourceOver(Channel channel, DeliveryFailurePolicy policy) {
        return sourceOver(channel, new RabbitMqDeliveryFailureAction(channel, policy, null, null,
                LoggerFactory.getLogger(RabbitMqCloudEventSourceOutcomeRoutingTest.class)));
    }

    private static RabbitMqCloudEventSource sourceOverParking(Channel channel, RabbitMqConfirmPublisher parkingPublisher) {
        return sourceOver(channel, new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.PARK, parkingPublisher,
                RabbitMqDestination.of("exchange", "routingKey"),
                LoggerFactory.getLogger(RabbitMqCloudEventSourceOutcomeRoutingTest.class)));
    }

    // The model and the readiness source are left out because route(..) is handed an outcome that has already been
    // reported and reads neither.
    private static RabbitMqCloudEventSource sourceOver(Channel channel, RabbitMqDeliveryFailureAction failureAction) {
        return new RabbitMqCloudEventSource(null, channel, "queue", 1, Duration.ofSeconds(1), failureAction, null, Duration.ofSeconds(1));
    }
}
