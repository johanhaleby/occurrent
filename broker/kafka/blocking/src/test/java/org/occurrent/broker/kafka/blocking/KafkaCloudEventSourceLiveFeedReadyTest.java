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

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code build()} tells the model the live feed is ready right before it returns the source, so a model is not ready
 * before the build and is ready after it.
 */
class KafkaCloudEventSourceLiveFeedReadyTest extends KafkaTestSupport {

    @Test
    void build_leaves_the_model_live_feed_ready_and_not_before() {
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        KafkaCloudEventSource.Builder builder = KafkaCloudEventSource.builder(consumerConfig(), model)
                .bindings(Set.of(KafkaDestination.of(topic)));
        assertThat(model.isLiveFeedReady()).isFalse();

        try (KafkaCloudEventSource ignored = builder.build()) {
            assertThat(model.isLiveFeedReady()).isTrue();
        }
    }

    private Map<String, Object> consumerConfig() {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "group-" + UUID.randomUUID(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    }
}
