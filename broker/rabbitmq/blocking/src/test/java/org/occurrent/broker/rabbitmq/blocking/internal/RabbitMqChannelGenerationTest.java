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
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Which delivery tags the client drops the acknowledgement of, as {@link RabbitMqChannelGeneration} answers it for
 * the channel kinds a source can be handed.
 */
class RabbitMqChannelGenerationTest {

    private static final long OFFSET = 5L;

    @Test
    void dropsAcknowledgementOf_is_true_for_a_tag_at_the_offset_of_the_recovery_aware_delegate() {
        assertThat(generationOverReplacementWithOffset().dropsAcknowledgementOf(OFFSET)).isTrue();
    }

    @Test
    void dropsAcknowledgementOf_is_true_for_a_tag_below_the_offset_of_the_recovery_aware_delegate() {
        assertThat(generationOverReplacementWithOffset().dropsAcknowledgementOf(OFFSET - 2)).isTrue();
    }

    @Test
    void dropsAcknowledgementOf_is_false_for_a_tag_above_the_offset_of_the_recovery_aware_delegate() {
        assertThat(generationOverReplacementWithOffset().dropsAcknowledgementOf(OFFSET + 1)).isFalse();
    }

    @Test
    void dropsAcknowledgementOf_is_false_when_the_autorecovering_channels_delegate_is_not_recovery_aware() {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        when(channel.getDelegate()).thenReturn(mock(ChannelN.class));

        assertThat(RabbitMqChannelGeneration.of(channel).dropsAcknowledgementOf(1L)).isFalse();
    }

    @Test
    void dropsAcknowledgementOf_is_false_for_a_plain_ChannelN() {
        assertThat(RabbitMqChannelGeneration.of(mock(ChannelN.class)).dropsAcknowledgementOf(1L)).isFalse();
    }

    @Test
    void dropsAcknowledgementOf_is_false_for_a_wrapper_channel() {
        assertThat(RabbitMqChannelGeneration.of(mock(Channel.class)).dropsAcknowledgementOf(1L)).isFalse();
    }

    private static RabbitMqChannelGeneration generationOverReplacementWithOffset() {
        RecoveryAwareChannelN replacement = mock(RecoveryAwareChannelN.class);
        when(replacement.isOpen()).thenReturn(true);
        when(replacement.getActiveDeliveryTagOffset()).thenReturn(OFFSET);
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        when(channel.isOpen()).thenReturn(true);
        when(channel.getDelegate()).thenReturn(replacement);
        return RabbitMqChannelGeneration.of(channel);
    }
}
