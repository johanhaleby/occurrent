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

package org.occurrent.eventstore.mongodb.migration.positionbackfill;

import org.jspecify.annotations.NullMarked;

/**
 * The outcome of a {@link PositionBackfill#checkStreamOrder()} call. Neither count decides which consumers have to be
 * rebuilt, the section "When a consumer has to be rebuilt" of {@code doc/runbooks/position-backfill.md} does.
 *
 * @param streamsOutOfOrder The number of streams whose positions don't ascend by stream version. {@code 0} after a
 *                          completed {@link PositionBackfill#run()}.
 * @param streamsReordered  The number of streams recorded in {@link PositionBackfill#reorderedStreamsCollectionName(String)}
 *                          as put back in order by {@link PositionBackfill#run()}, over every run since the collection
 *                          was last dropped.
 */
@NullMarked
public record StreamOrderCheck(long streamsOutOfOrder, long streamsReordered) {
}
