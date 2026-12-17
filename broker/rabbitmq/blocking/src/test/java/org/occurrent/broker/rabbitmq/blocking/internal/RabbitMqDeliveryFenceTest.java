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
import com.rabbitmq.client.impl.ChannelN;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;
import static org.mockito.Mockito.mock;

@DisplayName("RabbitMqDeliveryFence")
@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqDeliveryFenceTest {

    private static final long NO_SHUTDOWNS = 0;

    @Nested
    class Each_input_alone_refuses_a_delivery {

        @Test
        void a_stop_refuses_a_delivery_above_the_cutoff_that_arrived_after_every_shutdown() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();

            fence.stop();

            assertThat(fence.isFenced(1, fence.shutdownsSoFar())).isTrue();
        }

        @Test
        void a_close_for_good_refuses_a_delivery_above_the_cutoff_that_arrived_after_every_shutdown() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();

            fence.channelClosedForGood();

            assertThat(fence.isFenced(1, fence.shutdownsSoFar())).isTrue();
        }

        @Test
        void a_raised_cutoff_refuses_the_tag_at_it() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();

            fence.raiseCutoff(5);

            assertThat(fence.isFenced(5, NO_SHUTDOWNS)).isTrue();
        }

        @Test
        void a_lower_cutoff_after_a_higher_one_still_refuses_the_tags_up_to_the_higher_one() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();
            fence.raiseCutoff(5);

            fence.raiseCutoff(2);

            assertThat(fence.isFenced(4, NO_SHUTDOWNS)).isTrue();
        }

        @Test
        void a_shutdown_of_a_wrapper_channel_refuses_a_delivery_that_arrived_before_it() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.forChannel(mock(Channel.class));
            long shutdownsAtArrival = fence.shutdownsSoFar();

            fence.channelShutDown();

            assertThat(fence.isFenced(1, shutdownsAtArrival)).isTrue();
        }

        @ParameterizedTest
        @MethodSource("org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFenceTest#fencesThatDoNotCountShutdowns")
        void a_shutdown_alone_refuses_nothing_on_a_fence_that_does_not_count_shutdowns(RabbitMqDeliveryFence fence) {
            long shutdownsAtArrival = fence.shutdownsSoFar();

            fence.channelShutDown();

            assertThat(fence.isFenced(1, shutdownsAtArrival)).isFalse();
        }
    }

    @Nested
    class A_delivery_no_input_covers_is_admitted {

        @Test
        void a_fence_nothing_was_reported_to_admits_a_delivery() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.forChannel(mock(Channel.class));

            assertThat(fence.isFenced(1, fence.shutdownsSoFar())).isFalse();
        }

        @Test
        void the_tag_one_above_the_cutoff_is_admitted() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();

            fence.raiseCutoff(5);

            assertThat(fence.isFenced(6, NO_SHUTDOWNS)).isFalse();
        }

        @Test
        void a_delivery_on_a_wrapper_channel_that_arrived_after_its_last_shutdown_is_admitted() {
            RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.forChannel(mock(Channel.class));
            fence.channelShutDown();
            fence.channelShutDown();

            long shutdownsAtArrival = fence.shutdownsSoFar();

            assertThat(fence.isFenced(1, shutdownsAtArrival)).isFalse();
        }
    }

    static Stream<Arguments> fencesThatDoNotCountShutdowns() {
        return Stream.of(
                argumentSet("the client's own recovering channel", RabbitMqDeliveryFence.forChannel(mock(AutorecoveringChannel.class))),
                argumentSet("the client's own channel without recovery", RabbitMqDeliveryFence.forChannel(mock(ChannelN.class))),
                argumentSet("a worker built without a source's channel", RabbitMqDeliveryFence.withoutShutdownCount()));
    }
}
