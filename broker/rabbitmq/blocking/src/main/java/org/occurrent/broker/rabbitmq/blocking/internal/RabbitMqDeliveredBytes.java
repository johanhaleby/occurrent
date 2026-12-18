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
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Copies of the properties and body a delivery carried, for the inbound mapper. A mapper that changes a header
 * value, the timestamp or the body in place changes the copy, so the parked message keeps the bytes the broker
 * delivered.
 */
public final class RabbitMqDeliveredBytes {
    private RabbitMqDeliveredBytes() {
    }

    public static BasicProperties copyOf(BasicProperties properties) {
        Date timestamp = properties.getTimestamp();
        Map<String, Object> headers = properties.getHeaders();
        return properties.builder()
                .timestamp(timestamp == null ? null : new Date(timestamp.getTime()))
                .headers(headers == null ? null : copyTable(headers))
                .build();
    }

    public static byte[] copyOf(byte[] body) {
        return body.clone();
    }

    private static Map<String, Object> copyTable(Map<String, Object> table) {
        Map<String, Object> copy = new HashMap<>(table.size());
        table.forEach((name, value) -> copy.put(name, copyValue(value)));
        return copy;
    }

    // The mutable types the client reads a header value as. Every other one it reads is immutable
    @SuppressWarnings("unchecked")
    private static @Nullable Object copyValue(@Nullable Object value) {
        if (value instanceof LongString longString) {
            return LongStringHelper.asLongString(longString.getBytes().clone());
        } else if (value instanceof byte[] bytes) {
            return bytes.clone();
        } else if (value instanceof Date date) {
            return new Date(date.getTime());
        } else if (value instanceof Map<?, ?> table) {
            return copyTable((Map<String, Object>) table);
        } else if (value instanceof List<?> array) {
            List<@Nullable Object> copy = new ArrayList<>(array.size());
            array.forEach(element -> copy.add(copyValue(element)));
            return copy;
        }
        return value;
    }
}
