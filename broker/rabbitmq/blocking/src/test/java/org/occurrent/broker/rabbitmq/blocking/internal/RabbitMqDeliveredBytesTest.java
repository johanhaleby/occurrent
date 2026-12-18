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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.LongString;
import com.rabbitmq.client.impl.LongStringHelper;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SuppressWarnings("unchecked")
@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqDeliveredBytesTest {

    private static final long TIMESTAMP_MILLIS = 1_700_000_000_000L;

    @Test
    void the_copy_of_a_timestamp_equals_the_original_and_is_another_instance() {
        Date timestamp = new Date(TIMESTAMP_MILLIS);

        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(propertiesWith(timestamp, null));

        assertThat(copy.getTimestamp()).isEqualTo(new Date(TIMESTAMP_MILLIS)).isNotSameAs(timestamp);
    }

    @Test
    void changing_the_copy_of_a_timestamp_leaves_the_original_unchanged() {
        Date timestamp = new Date(TIMESTAMP_MILLIS);
        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(propertiesWith(timestamp, null));

        copy.getTimestamp().setTime(0);

        assertThat(timestamp).isEqualTo(new Date(TIMESTAMP_MILLIS));
    }

    @Test
    void a_missing_timestamp_stays_missing() {
        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(propertiesWith(null, new HashMap<>()));

        assertThat(copy.getTimestamp()).isNull();
    }

    @Test
    void missing_headers_stay_missing() {
        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(propertiesWith(new Date(TIMESTAMP_MILLIS), null));

        assertThat(copy.getHeaders()).isNull();
    }

    @Test
    void the_other_properties_are_kept() {
        BasicProperties original = new BasicProperties.Builder()
                .messageId("message-1")
                .contentType("application/json")
                .headers(new HashMap<>())
                .build();

        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(original);

        assertThat(copy.getMessageId()).isEqualTo("message-1");
        assertThat(copy.getContentType()).isEqualTo("application/json");
    }

    @Test
    void a_LongString_header_stays_a_LongString_with_the_same_bytes_in_another_instance() {
        LongString original = LongStringHelper.asLongString("published".getBytes(StandardCharsets.UTF_8));

        Object copy = copiedHeader(original);

        assertThat(copy).isInstanceOf(LongString.class).isNotSameAs(original);
        assertThat(((LongString) copy).getBytes()).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void changing_the_bytes_of_a_copied_LongString_header_leaves_the_original_unchanged() {
        LongString original = LongStringHelper.asLongString("published".getBytes(StandardCharsets.UTF_8));

        ((LongString) copiedHeader(original)).getBytes()[0] = 'X';

        assertThat(original.getBytes()).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void a_byte_array_header_keeps_its_content_in_another_array() {
        byte[] original = "published".getBytes(StandardCharsets.UTF_8);

        Object copy = copiedHeader(original);

        assertThat(copy).isInstanceOf(byte[].class).isNotSameAs(original);
        assertThat((byte[]) copy).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void changing_a_copied_byte_array_header_leaves_the_original_unchanged() {
        byte[] original = "published".getBytes(StandardCharsets.UTF_8);

        ((byte[]) copiedHeader(original))[0] = 'X';

        assertThat(original).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void a_Date_header_equals_the_original_and_is_another_instance() {
        Date original = new Date(TIMESTAMP_MILLIS);

        Object copy = copiedHeader(original);

        assertThat(copy).isEqualTo(new Date(TIMESTAMP_MILLIS)).isNotSameAs(original);
    }

    @Test
    void changing_a_copied_Date_header_leaves_the_original_unchanged() {
        Date original = new Date(TIMESTAMP_MILLIS);

        ((Date) copiedHeader(original)).setTime(0);

        assertThat(original).isEqualTo(new Date(TIMESTAMP_MILLIS));
    }

    @Test
    void a_nested_table_header_keeps_its_content_and_its_mutable_values_in_another_map() {
        byte[] bytes = "published".getBytes(StandardCharsets.UTF_8);
        Map<String, Object> original = headersOf("bytes", bytes, "number", 7);

        Object copy = copiedHeader(original);

        assertThat(copy).isInstanceOf(Map.class).isNotSameAs(original);
        Map<String, Object> table = (Map<String, Object>) copy;
        assertThat(table).containsOnlyKeys("bytes", "number").containsEntry("number", 7);
        assertThat(table.get("bytes")).isEqualTo("published".getBytes(StandardCharsets.UTF_8)).isNotSameAs(bytes);
    }

    @Test
    void changing_a_copied_nested_table_header_leaves_the_original_unchanged() {
        byte[] bytes = "published".getBytes(StandardCharsets.UTF_8);
        Map<String, Object> original = headersOf("bytes", bytes);

        Map<String, Object> table = (Map<String, Object>) copiedHeader(original);
        ((byte[]) table.get("bytes"))[0] = 'X';
        table.put("added", "by the mapper");

        assertThat(original).containsOnlyKeys("bytes");
        assertThat(bytes).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void a_list_header_keeps_its_content_and_its_mutable_elements_in_another_list() {
        LongString element = LongStringHelper.asLongString("published".getBytes(StandardCharsets.UTF_8));
        List<Object> original = new ArrayList<>(List.of(element, 7, "text"));

        Object copy = copiedHeader(original);

        assertThat(copy).isInstanceOf(List.class).isNotSameAs(original);
        List<Object> list = (List<Object>) copy;
        assertThat(list).hasSize(3);
        assertThat(list.get(0)).isInstanceOf(LongString.class).isNotSameAs(element);
        assertThat(((LongString) list.get(0)).getBytes()).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
        assertThat(list.subList(1, 3)).containsExactly(7, "text");
    }

    @Test
    void changing_a_copied_list_header_leaves_the_original_unchanged() {
        LongString element = LongStringHelper.asLongString("published".getBytes(StandardCharsets.UTF_8));
        List<Object> original = new ArrayList<>(List.of(element));

        List<Object> list = (List<Object>) copiedHeader(original);
        ((LongString) list.get(0)).getBytes()[0] = 'X';
        list.add("added by the mapper");

        assertThat(original).hasSize(1);
        assertThat(element.getBytes()).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void a_String_header_and_a_number_header_are_kept_as_they_are() {
        Map<String, Object> headers = headersOf("text", "published", "number", 7);

        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(propertiesWith(null, headers));

        assertThat(copy.getHeaders()).containsEntry("text", "published").containsEntry("number", 7);
    }

    @Test
    void a_null_header_value_stays_null() {
        Map<String, Object> headers = headersOf("absent", null);

        BasicProperties copy = RabbitMqDeliveredBytes.copyOf(propertiesWith(null, headers));

        assertThat(copy.getHeaders()).containsKey("absent").containsEntry("absent", null);
    }

    @Test
    void the_copy_of_a_body_has_the_same_content_in_another_array() {
        byte[] body = "published".getBytes(StandardCharsets.UTF_8);

        byte[] copy = RabbitMqDeliveredBytes.copyOf(body);

        assertThat(copy).isEqualTo("published".getBytes(StandardCharsets.UTF_8)).isNotSameAs(body);
    }

    @Test
    void changing_the_copy_of_a_body_leaves_the_original_unchanged() {
        byte[] body = "published".getBytes(StandardCharsets.UTF_8);

        RabbitMqDeliveredBytes.copyOf(body)[0] = 'X';

        assertThat(body).isEqualTo("published".getBytes(StandardCharsets.UTF_8));
    }

    private static Object copiedHeader(Object value) {
        Map<String, Object> headers = headersOf("header", value);
        return RabbitMqDeliveredBytes.copyOf(propertiesWith(null, headers)).getHeaders().get("header");
    }

    private static BasicProperties propertiesWith(Date timestamp, Map<String, Object> headers) {
        return new BasicProperties.Builder().timestamp(timestamp).headers(headers).build();
    }

    private static Map<String, Object> headersOf(String name, Object value) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(name, value);
        return headers;
    }

    private static Map<String, Object> headersOf(String firstName, Object firstValue, String secondName, Object secondValue) {
        Map<String, Object> headers = headersOf(firstName, firstValue);
        headers.put(secondName, secondValue);
        return headers;
    }
}
