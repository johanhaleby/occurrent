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

package org.occurrent.dsl.projection.reactor;

import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.filtermatching.DataFieldReader;
import reactor.core.publisher.Mono;

import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Feeds whose feeder, the test itself, is already in place, so {@code catchUp()} replays at once.
 */
final class ReadyFeeds {

    static <S extends @Nullable Object, E, ID> CatchupProjectionFeed<E> create(
            String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        return ready(CatchupProjectionFeed.create(id, projection, repository, reader, converter, eventId, catchupMarker));
    }

    static <S extends @Nullable Object, E, ID> CatchupProjectionFeed<E> create(
            String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        return ready(CatchupProjectionFeed.create(id, projection, repository, reader, converter, eventId, catchupMarker, options));
    }

    static <E> CatchupProjectionFeed<E> create(
            String id, Function<E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        return ready(CatchupProjectionFeed.create(id, fold, replayFilter, reader, converter, eventId, catchupMarker));
    }

    static <E> CatchupProjectionFeed<E> create(
            String id, Function<E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        return ready(CatchupProjectionFeed.create(id, fold, replayFilter, reader, converter, eventId, catchupMarker, options));
    }

    static <E> CatchupProjectionFeed<E> create(
            String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        return ready(CatchupProjectionFeed.create(id, fold, replayFilter, reader, converter, eventId, catchupMarker));
    }

    static <E> CatchupProjectionFeed<E> create(
            String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        return ready(CatchupProjectionFeed.create(id, fold, replayFilter, reader, converter, eventId, catchupMarker, options));
    }

    static <E> DomainEventFeed<E> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                                                  Function<E, String> eventId) {
        return ready(new DomainEventFeed<>(reader, converter, eventId));
    }

    static <E> DomainEventFeed<E> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                                                  Function<E, String> eventId, @Nullable CheckpointStorage catchupMarker) {
        return ready(new DomainEventFeed<>(reader, converter, eventId, catchupMarker));
    }

    static <E> DomainEventFeed<E> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                                                  Function<E, String> eventId, @Nullable CheckpointStorage catchupMarker,
                                                  CatchupThenLiveOptions options) {
        return ready(new DomainEventFeed<>(reader, converter, eventId, catchupMarker, options));
    }

    static <E> DomainEventFeed<E> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                                                  Function<E, String> eventId, @Nullable CheckpointStorage catchupMarker,
                                                  CatchupThenLiveOptions options, DataFieldReader dataFieldReader) {
        return ready(new DomainEventFeed<>(reader, converter, eventId, catchupMarker, options, dataFieldReader));
    }

    private static <E> CatchupProjectionFeed<E> ready(CatchupProjectionFeed<E> feed) {
        feed.liveFeedReady();
        return feed;
    }

    private static <E> DomainEventFeed<E> ready(DomainEventFeed<E> feed) {
        feed.liveFeedReady();
        return feed;
    }

    private ReadyFeeds() {
    }
}
