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

package org.occurrent.eventstore.api.blocking.internal;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;

import java.util.stream.Stream;

/**
 * Internal, not part of the public API. Implemented by a {@link PositionOrderedReader} whose query options can let a read
 * return fewer events than match, such as a sharded MongoDB store configured to allow partial results. A subscription
 * that replays history must not move past events it never read, so it reads through this method when the reader has it.
 * {@link PositionOrderedReader#readInPositionOrder(Filter, PositionRange)} keeps applying the options as configured.
 */
@NullMarked
public interface CompleteHistoryReads {

    /**
     * Reads like {@link PositionOrderedReader#readInPositionOrder(Filter, PositionRange)}, except that the store's query
     * options never allow partial results. A read that can't reach all of its data fails instead of returning less.
     * <b>The returned stream must be closed.</b>
     */
    Stream<CloudEvent> readCompleteInPositionOrder(Filter filter, PositionRange range);
}
