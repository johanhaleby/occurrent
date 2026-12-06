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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadFactory;

/**
 * What the build contract tests of {@code KafkaCloudEventSource} and {@code KafkaDomainEventSource} share, so that one
 * contract is written once for both source types. A concrete test supplies an {@link Owner} that builds one of them
 * on a model or a feed with a catch-up in front.
 */
public final class KafkaSourceContract {

    public static final String TYPE = "com.acme.Placed";
    public static final Duration TIMEOUT = Duration.ofSeconds(30);

    private KafkaSourceContract() {
    }

    public static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withDataContentType("text/plain")
                .withData(id.getBytes(StandardCharsets.UTF_8))
                .withExtension("streamid", "stream-" + id)
                .build();
    }

    /**
     * The owner of a source: the model or the feed it feeds, with one projection and a catch-up from an in-memory
     * event store.
     */
    public interface Owner {

        /**
         * Registers the one projection of the owner and asks for its catch-up without waiting for it.
         */
        void startCatchUp();

        /**
         * Registers the projection if it is not registered, asks for the catch-up and returns when it has read the
         * event store and handed over to the live feed. Needs a source that was built, or {@link #readyAndCatchUp()}.
         */
        void catchUpAndWait();

        /**
         * Calls {@code liveFeedReady()} on the owner, so that no source is needed, and then {@link #catchUpAndWait()}.
         * A source built after this is refused.
         */
        void readyAndCatchUp();

        FirstReadLatchReader reader();

        /**
         * The ids the projection's handler was called with, in order.
         */
        List<String> handled();

        boolean isLiveFeedReady();

        Built build(Spec spec);

        /**
         * The simple class name a refusal starts its message with.
         */
        String sourceType();

        /**
         * The class whose logger the source logs on.
         */
        Class<?> sourceClass();

        /**
         * Closes every source built through this owner and stops its catch-up.
         */
        void shutdown();
    }

    public interface Built {

        void close();

        /**
         * The gate the source's loop waits at, read by reflection.
         */
        KafkaAdmissionGate admission();
    }

    /**
     * What a test asks of a build, as plain data so that both owners read it the same way.
     */
    public static final class Spec {

        private final Map<String, Object> consumerConfig = new HashMap<>();
        private Set<String> topics;
        private Duration pollTimeout = Duration.ofMillis(100);
        private Duration closeTimeout = Duration.ofSeconds(30);
        private @Nullable ThreadFactory loopThreadFactory;
        private @Nullable String parkingTopic;

        public Spec(String bootstrapServers, String groupId, String... topics) {
            this.consumerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            this.consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
            this.consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            this.consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            this.topics = Set.of(topics);
        }

        public Spec config(String key, Object value) {
            consumerConfig.put(key, value);
            return this;
        }

        public Spec pollTimeout(Duration pollTimeout) {
            this.pollTimeout = pollTimeout;
            return this;
        }

        public Spec closeTimeout(Duration closeTimeout) {
            this.closeTimeout = closeTimeout;
            return this;
        }

        public Spec loopThreadFactory(ThreadFactory loopThreadFactory) {
            this.loopThreadFactory = loopThreadFactory;
            return this;
        }

        public Spec parkingTopic(String parkingTopic) {
            this.parkingTopic = parkingTopic;
            return this;
        }

        public Map<String, Object> consumerConfig() {
            return new HashMap<>(consumerConfig);
        }

        public String groupId() {
            return consumerConfig.get(ConsumerConfig.GROUP_ID_CONFIG).toString();
        }

        public Set<String> topics() {
            return topics;
        }

        public Duration pollTimeout() {
            return pollTimeout;
        }

        public Duration closeTimeout() {
            return closeTimeout;
        }

        public @Nullable ThreadFactory loopThreadFactory() {
            return loopThreadFactory;
        }

        public @Nullable String parkingTopic() {
            return parkingTopic;
        }
    }
}
