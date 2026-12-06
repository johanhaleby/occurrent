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
import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A {@code ConsumerInterceptor} a test configures through {@code interceptor.classes}, so that the real consumer a
 * source builds tells the test on which thread it was closed. {@code KafkaConsumer.close()} closes its interceptors on
 * the thread that calls it. The closes are kept per {@code group.id}, which the consumer passes to
 * {@link #configure(Map)}.
 */
public final class RecordingConsumerInterceptor<K, V> implements ConsumerInterceptor<K, V> {

    private static final ConcurrentMap<String, List<String>> CLOSED_ON = new ConcurrentHashMap<>();

    private volatile String groupId = "";

    /**
     * The names of the threads that closed a consumer of {@code groupId}, in order.
     */
    public static List<String> closedOn(String groupId) {
        return List.copyOf(CLOSED_ON.getOrDefault(groupId, List.of()));
    }

    @Override
    public void configure(Map<String, ?> configs) {
        this.groupId = String.valueOf(configs.get(ConsumerConfig.GROUP_ID_CONFIG));
    }

    @Override
    public ConsumerRecords<K, V> onConsume(ConsumerRecords<K, V> records) {
        return records;
    }

    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
    }

    @Override
    public void close() {
        CLOSED_ON.computeIfAbsent(groupId, ignored -> new CopyOnWriteArrayList<>()).add(Thread.currentThread().getName());
    }
}
