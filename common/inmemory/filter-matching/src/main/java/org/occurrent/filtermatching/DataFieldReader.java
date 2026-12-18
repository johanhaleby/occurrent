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

package org.occurrent.filtermatching;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Reads a field out of a CloudEvent's {@code data} payload, so an in-process store can answer
 * {@link org.occurrent.filter.Filter#data(String, org.occurrent.condition.Condition)}.
 * <p>
 * This is a pluggable interface rather than a built-in parser because reading a payload means parsing it, and the
 * matching module has no parser and no opinion about which one you use. Occurrent ships a Jackson-backed
 * implementation. A store handed no reader keeps refusing a data filter, which is what {@link #refusing()} does.
 * <p>
 * <strong>The path is a dotted path, the same one MongoDB resolves.</strong> {@code Filter.data("person.city", ..)}
 * arrives here as {@code person.city}, without the leading {@code data.}. An implementation should return:
 * <ul>
 *     <li>the value at that path, as a plain Java value, for example a {@link String}, a {@link Number}, a
 *     {@link Boolean}, or a {@link java.util.List} when the field holds an array</li>
 *     <li>{@link Optional#empty()} when the path reaches nothing, including a payload that is not a JSON object, a
 *     field that is absent, and a path that continues past a value that has no fields</li>
 * </ul>
 * Returning the list rather than a match decision is deliberate. The matcher compares an array field by asking whether
 * any element satisfies the condition, the way MongoDB does, and it can only do that if it sees the elements.
 * <p>
 * A value must not be converted to text on the way out. A payload holding {@code {"amount":42}} answers with a number,
 * because {@code Filter.data("amount", eq("42"))} does not match on MongoDB and must not match here either.
 * <p>
 * <strong>A reader must not call the event store it reads for, or a subscription model.</strong> That means no method
 * of that store and no method of any subscription model. {@code InMemoryEventStore} holds its lock while it calls the
 * reader, and {@code CatchupThenPushSubscriptionModel} holds its own lock while it waits for that one, so such a call
 * can deadlock.
 */
@NullMarked
public interface DataFieldReader {

    /**
     * The value at {@code path} inside the event's payload, or empty when the path reaches nothing.
     *
     * @param cloudEvent the event whose payload to read
     * @param path       the dotted path, without the leading {@code data.}
     */
    Optional<Object> read(CloudEvent cloudEvent, String path);

    /**
     * The value at each path in {@code paths}, resolved against the same event, keyed by path. A path that reaches
     * nothing is absent from the returned map, the same outcome {@link #read(CloudEvent, String)} reports as
     * {@link Optional#empty()} for that path. Values keep the contract described on the interface, a plain Java
     * value, or a {@link java.util.List} when the field holds an array.
     * <p>
     * The default calls {@link #read(CloudEvent, String)} once per path, so an existing implementation gains this
     * method without changing behavior. A reader whose read means parsing the payload, for example one backed by a
     * streaming JSON parser, can override this to resolve every path in a single traversal instead of parsing the
     * payload once per path, which is why the method exists on the interface rather than as a caller-side loop.
     *
     * @param cloudEvent the event whose payload to read
     * @param paths      the dotted paths to resolve, each without the leading {@code data.}
     */
    default Map<String, Object> readAll(CloudEvent cloudEvent, Collection<String> paths) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String path : paths) {
            read(cloudEvent, path).ifPresent(value -> result.put(path, value));
        }
        return result;
    }

    /**
     * Whether this reader can actually answer a payload condition. {@link #refusing()} is the only implementation that
     * answers {@code false}; every other reader, including a caller's own, answers a field and so keeps the default.
     * <p>
     * A caller that builds a subscription or a store checks this before the first event arrives, together with
     * whether the filter it was given contains a condition on a {@code data} field at all, so a filter this reader can
     * never honor is refused up front rather than on the first event that would have needed it.
     */
    default boolean supportsPayloadFields() {
        return true;
    }

    /**
     * A reader that refuses, which is how a store or subscription behaves when it was given none. It throws rather
     * than answering empty, because answering empty would report "no event matched" for a question it cannot answer.
     * <p>
     * It throws {@link UnsupportedOperationException} rather than an argument exception because no filter the caller
     * passes makes a payload readable: the reader is a construction-time argument, so the fix is to build the store or
     * subscription model with one. That is the same answer an event store gives for a capability it was not built
     * with.
     */
    static DataFieldReader refusing() {
        return new DataFieldReader() {
            @Override
            public Optional<Object> read(CloudEvent cloudEvent, String path) {
                throw unsupportedPayloadFieldException();
            }

            @Override
            public boolean supportsPayloadFields() {
                return false;
            }
        };
    }

    /**
     * The exception a caller with no working {@link DataFieldReader} raises for a condition on a {@code data} field,
     * whether that is {@link #refusing()} answering a read it cannot perform or a subscription refusing such a filter
     * before one ever reaches it. Both name the same fix, so both word it identically.
     */
    static UnsupportedOperationException unsupportedPayloadFieldException() {
        return new UnsupportedOperationException("This store cannot query the data field, because it was not given a "
                + DataFieldReader.class.getSimpleName() + ". Supply one to filter on a payload field, for example "
                + "the Jackson-backed reader in occurrent-common-inmemory-filter-matching-jackson.");
    }
}
