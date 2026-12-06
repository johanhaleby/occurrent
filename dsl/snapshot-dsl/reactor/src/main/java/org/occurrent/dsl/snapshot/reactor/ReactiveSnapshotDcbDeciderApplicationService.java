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

package org.occurrent.dsl.snapshot.reactor;

import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.application.service.reactor.dcb.DcbApplicationService;
import org.occurrent.application.service.reactor.dcb.DcbExecuteOptions;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.dsl.snapshot.DcbSnapshotKeys;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.dsl.snapshot.SnapshotDecision;
import org.occurrent.dsl.snapshot.SnapshotOptions;
import org.occurrent.dsl.snapshot.internal.SkippedSaves;
import org.occurrent.dsl.snapshot.internal.SnapshotSupport;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbCriterion;
import org.occurrent.eventstore.api.dcb.DcbSnapshotInvalidException;
import org.occurrent.eventstore.api.dcb.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * The DCB counterpart to {@link ReactiveSnapshotDeciderApplicationService}: runs a {@link DcbDecider} but resumes from a
 * snapshot instead of folding the whole DCB boundary. Construct it once around a reactive {@link DcbApplicationService}
 * and reuse it for every aggregate. Each execute takes a {@link ReactiveSnapshotDcbDecider}, the per-aggregate spec that
 * bundles the decider with its {@link ReactiveSnapshotStore}, {@link SnapshotOptions}, and snapshot-key function.
 * <p>
 * Because DCB has no stream id, the snapshot is keyed by the decider's read boundary. By default the key is a canonical,
 * order-insensitive rendering of the {@link DcbCriteria} that {@link DcbDecider#criteriaFor(List, CloudEventTypeGetter)}
 * resolves for the commands with {@link DcbApplicationService#getCloudEventType(Class)} of the application service
 * ({@link DcbSnapshotKeys#canonicalKey(DcbCriteria)}), the spec's key function overrides it. The snapshot is
 * saved at the marker versions the append reported ({@link DcbAppendResult#markerVersions()}), and the next execute
 * reads only the events appended after them. The resume read still captures the whole boundary's consistency token, so
 * the append condition is unaffected. It loads one snapshot per execute, and costs nothing when no snapshot is used.
 * <p>
 * The snapshot also keeps the position of the append. An event that reserved a position below it can commit after the
 * snapshot was saved, and folding that event last could give another state than a read in position order, so the
 * execute treats it as a refused read.
 * <p>
 * A snapshot is saved only when the store reported marker versions for the append and confirms that the append is
 * committed ({@link DcbApplicationService#isAppendConfirmed(DcbAppendResult)}). Otherwise the save is skipped, and the
 * first skip for each reason is logged as a warning. When the store refuses to read after the saved versions, for
 * example because a marker was pruned, the execute reads the whole boundary from the initial state instead. A wrapper
 * around the service that replaces the domain function makes a refused read after a conflict reach the caller instead.
 * A wrapper that gives the function to a second service as well can run the command again.
 * A snapshot that 0.34 saved at a DCB position is never used, so after an upgrade an execute reads the whole boundary
 * until one can save over it.
 * <p>
 * If an appended event falls outside the resolved criteria, the service skips the snapshot and logs a warning.
 * The decision's state includes that event, which a read of the boundary from the beginning would leave out.
 * The service also skips the save if it cannot verify that the appended events match.
 * <p>
 * An empty result Mono from {@link #execute} means the domain function produced no new events, so nothing is appended and
 * no snapshot is written. {@link #executeAndReturnDecision} still emits the decided state for a no-op, nullable or not.
 * {@link #executeAndReturnState} emits it too, whether or not anything was appended, except a null state, which errors
 * before anything is appended.
 * <p>
 * Deliberate asymmetry with the stream executor: this executor only advances the base when the decision actually
 * appended events, since a no-op decision has no {@link DcbAppendResult} to key the save on.
 * {@link ReactiveSnapshotDeciderApplicationService} instead saves unconditionally after every execute, because a
 * stream write always has a {@code WriteResult} to advance the base from, whether or not new events were appended.
 * Either way a missed save only costs a longer replay on the next execute. It is never a correctness issue.
 *
 * @param <E> the event type
 */
@NullMarked
public final class ReactiveSnapshotDcbDeciderApplicationService<E> {

    private static final Logger log = LoggerFactory.getLogger(ReactiveSnapshotDcbDeciderApplicationService.class);

    private final DcbApplicationService<E> applicationService;
    private final SkippedSaves skippedSaves = new SkippedSaves(log);

    public ReactiveSnapshotDcbDeciderApplicationService(DcbApplicationService<E> applicationService) {
        this.applicationService = Objects.requireNonNull(applicationService, "applicationService cannot be null");
    }

    /**
     * Execute a single command, resuming from the snapshot keyed by the decider's criteria.
     */
    public <C, S extends @Nullable Object> Mono<DcbAppendResult> execute(C command, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return execute(List.of(command), snapshotDcbDecider);
    }

    /**
     * Execute {@code commands} in order, resuming from the snapshot keyed by the decider's criteria.
     */
    public <C, S extends @Nullable Object> Mono<DcbAppendResult> execute(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return doExecute(commands, snapshotDcbDecider).flatMap(executed -> Mono.justOrEmpty(executed.appendResult()));
    }

    /**
     * Execute a single command and emit the folded state plus the events that were decided (even when nothing was appended).
     */
    public <C, S extends @Nullable Object> Mono<Decider.Decision<S, E>> executeAndReturnDecision(C command, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return executeAndReturnDecision(List.of(command), snapshotDcbDecider);
    }

    /**
     * Execute {@code commands} and emit the folded state plus the events that were decided (even when nothing was appended).
     */
    public <C, S extends @Nullable Object> Mono<Decider.Decision<S, E>> executeAndReturnDecision(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return doExecute(commands, snapshotDcbDecider).map(Executed::decision);
    }

    /**
     * Execute a single command and emit the folded state after the decision (even when nothing was appended). The state type
     * {@code S} may be nullable, but a {@link Mono} cannot carry a null value, so a decider that folds to null is refused
     * with a {@link NullPointerException} before anything is written. The blocking
     * {@code org.occurrent.dsl.snapshot.blocking.SnapshotDcbDeciderApplicationService} returns a null state instead. Use
     * {@link #executeAndReturnDecision} for a nullable state.
     */
    public <C, S extends @Nullable Object> Mono<@NonNull S> executeAndReturnState(C command, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return doExecuteAndReturnState(List.of(command), snapshotDcbDecider);
    }

    /**
     * Execute {@code commands} and emit the folded state after the decision (even when nothing was appended). The
     * commands are decided as one unit and appended once, so only the state after the last command is checked. If that
     * state is null, nothing is written, not even the events the earlier commands decided. See
     * {@link #executeAndReturnState(Object, ReactiveSnapshotDcbDecider)}.
     */
    public <C, S extends @Nullable Object> Mono<@NonNull S> executeAndReturnState(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return doExecuteAndReturnState(commands, snapshotDcbDecider);
    }

    private <C, S extends @Nullable Object> Mono<@NonNull S> doExecuteAndReturnState(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return doExecute(commands, snapshotDcbDecider, true).map(executed -> executed.decision().state());
    }

    // A Mono cannot carry null, so a null folded state fails fast with guidance instead of a bare NPE from Reactor.
    private static <S, E> S requireNonNullState(Decider.Decision<S, E> decision) {
        return Objects.requireNonNull(decision.state(), "The decider produced a null state, but a Mono cannot carry null. Use executeAndReturnDecision for a nullable state.");
    }

    /**
     * Execute a single command and emit the new events that were decided.
     */
    public <C, S extends @Nullable Object> Mono<List<E>> executeAndReturnEvents(C command, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return executeAndReturnDecision(command, snapshotDcbDecider).map(Decider.Decision::events);
    }

    /**
     * Execute {@code commands} and emit the new events that were decided.
     */
    public <C, S extends @Nullable Object> Mono<List<E>> executeAndReturnEvents(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return executeAndReturnDecision(commands, snapshotDcbDecider).map(Decider.Decision::events);
    }

    private <C, S extends @Nullable Object> Mono<Executed<S, E>> doExecute(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider) {
        return doExecute(commands, snapshotDcbDecider, false);
    }

    private <C, S extends @Nullable Object> Mono<Executed<S, E>> doExecute(List<C> commands, ReactiveSnapshotDcbDecider<C, S, E> snapshotDcbDecider, boolean refuseNullState) {
        Objects.requireNonNull(commands, "commands cannot be null");
        Objects.requireNonNull(snapshotDcbDecider, "snapshotDcbDecider cannot be null");

        return Mono.defer(() -> {
            DcbDecider<C, S, E> dcbDecider = snapshotDcbDecider.dcbDecider();
            ReactiveSnapshotStore<S> store = snapshotDcbDecider.store();
            SnapshotOptions<S, E> options = snapshotDcbDecider.options();
            Function<DcbCriteria, String> keyFunction = snapshotDcbDecider.keyFunction();

            DcbCriteria criteria = dcbDecider.criteriaFor(commands, applicationService::getCloudEventType);
            String key = Objects.requireNonNull(keyFunction.apply(criteria), "snapshot key cannot be null");
            Decider<C, S, E> decider = dcbDecider.decider();

            return ReactiveSnapshotSupport.resolveDcbBase(store, key, options.schemaVersion(), decider::initialState)
                    .flatMap(base -> {
                        AtomicBoolean lastAttemptMayHaveAppended = new AtomicBoolean();
                        return executeFrom(base, criteria, commands, dcbDecider, refuseNullState, lastAttemptMayHaveAppended)
                            .onErrorResume(DcbSnapshotInvalidException.class, e -> {
                                // After a decision the append may have committed, and reading in full would run the
                                // command twice
                                if (base.markerVersions().isEmpty() || lastAttemptMayHaveAppended.get()) {
                                    return Mono.error(e);
                                }
                                log.debug("Reading the whole boundary of snapshot '{}' since the store can't read after its marker versions: {}", key, e.getMessage());
                                return executeFrom(SnapshotSupport.DcbBase.initial(decider::initialState), criteria, commands, dcbDecider, refuseNullState, new AtomicBoolean());
                            });
                    })
                    .flatMap(executed -> {
                        Optional<DcbAppendResult> appendResult = executed.appendResult();
                        if (appendResult.isEmpty()) {
                            return Mono.just(executed);
                        }
                        DcbAppendResult result = appendResult.get();
                        Decider.Decision<S, E> decision = executed.decision();
                        return ReactiveSnapshotSupport.maybeSaveBestEffort(store, key, options.policy(),
                                        () -> new SnapshotDecision<>(decision.state(), decision.events(), 0, executed.tailSize() + decision.events().size()),
                                        snapshotDecision -> {
                                            if (result.markerVersions().isEmpty()) {
                                                skippedSaves.skip(key, SkippedSaves.Reason.NO_MARKER_VERSIONS);
                                                return Mono.empty();
                                            }
                                            return applicationService.isAppendConfirmed(result).flatMap(confirmed -> {
                                                if (!confirmed) {
                                                    skippedSaves.skip(key, SkippedSaves.Reason.UNCONFIRMED);
                                                    return Mono.empty();
                                                }
                                                if (!appendedEventsMatch(key, criteria, result, executed)) {
                                                    skippedSaves.skip(key, SkippedSaves.Reason.CRITERIA_MATCH_NOT_VERIFIED);
                                                    return Mono.empty();
                                                }
                                                return Mono.just(Snapshot.atMarkerVersions(snapshotDecision.newState(), result.markerVersions().get(), result.lastSequencePosition(), options.schemaVersion()));
                                            });
                                        })
                                .thenReturn(executed);
                    });
        });
    }

    private <C, S extends @Nullable Object> Mono<Executed<S, E>> executeFrom(SnapshotSupport.DcbBase<S> base, DcbCriteria criteria, List<C> commands,
                                                                            DcbDecider<C, S, E> dcbDecider, boolean refuseNullState, AtomicBoolean lastAttemptMayHaveAppended) {
        return Mono.defer(() -> {
            Decider<C, S, E> decider = dcbDecider.decider();
            List<TaggedEvent<E>> taggedEvents = new ArrayList<>();
            DcbExecuteOptions<E> withTags = DcbExecuteOptions.<E>options().tagGenerator(event -> {
                Set<Tag> tags = dcbDecider.tags().tags(event);
                taggedEvents.add(new TaggedEvent<>(event, Set.copyOf(tags)));
                return tags;
            });
            DcbExecuteOptions<E> executeOptions = base.markerVersions().map(markerVersions -> withTags.fromVersions(markerVersions, base.highestFoldedPosition())).orElseGet(withTags::withVersions);
            AtomicReference<Decider.Decision<S, E>> decisionRef = new AtomicReference<>();
            AtomicInteger tailSize = new AtomicInteger();
            Function<List<E>, List<E>> decide = tail -> {
                taggedEvents.clear();
                tailSize.set(tail.size());
                S current = decider.evolve(base.state(), tail);
                Decider.Decision<S, E> decision = decider.decideOnState(current, commands);
                // The decision is known before functionThatCallsDomainModel returns, which is before
                // the application service appends anything, so refusing a null state here (rather
                // than after the append) keeps a rejected command from ever being committed.
                if (refuseNullState) {
                    requireNonNullState(decision);
                }
                decisionRef.set(decision);
                lastAttemptMayHaveAppended.set(true);
                return decision.events();
            };
            return applicationService.execute(criteria, executeOptions, decide)
                    // A refusal marked with this function comes from the read of an attempt, and that attempt appended nothing
                    .doOnError(DcbSnapshotInvalidException.class, e -> {
                        if (e.isBeforeAppendOf(decide)) {
                            lastAttemptMayHaveAppended.set(false);
                        }
                    })
                    .map(result -> new Executed<>(Optional.of(result), requireDecision(decisionRef), tailSize.get(), taggedEvents))
                    // The domain function produced no events, so nothing was appended, but the decider still folded a
                    // decision, so return it for executeAndReturnState/Decision (execute filters it back to empty).
                    .switchIfEmpty(Mono.fromSupplier(() -> new Executed<>(Optional.empty(), requireDecision(decisionRef), tailSize.get(), List.of())));
        });
    }

    private static <S extends @Nullable Object, E> Decider.Decision<S, E> requireDecision(AtomicReference<Decider.Decision<S, E>> decisionRef) {
        return Objects.requireNonNull(decisionRef.get(), "The decider produced no decision");
    }

    private boolean appendedEventsMatch(String key, DcbCriteria criteria, DcbAppendResult result, Executed<?, E> executed) {
        List<TaggedEvent<E>> taggedEvents = executed.taggedEvents();
        List<E> decidedEvents = executed.decision().events();
        if (result.eventCount() != taggedEvents.size() || taggedEvents.size() != decidedEvents.size()) {
            log.debug("Didn't save snapshot '{}' since the appended events could not be verified against the read criteria.", key);
            return false;
        }
        boolean needsType = switch (criteria) {
            case DcbCriteria.MatchAll ignored -> false;
            case DcbCriterion item -> constrainsType(item);
            case DcbCriteria.Items items -> items.items().stream().anyMatch(ReactiveSnapshotDcbDeciderApplicationService::constrainsType);
        };
        for (int i = 0; i < taggedEvents.size(); i++) {
            TaggedEvent<E> tagged = taggedEvents.get(i);
            if (tagged.event() != decidedEvents.get(i)) {
                log.debug("Didn't save snapshot '{}' since the appended events differ from the decided events.", key);
                return false;
            }
            String type = needsType ? cloudEventType(tagged.event()).orElse(null) : tagged.event().getClass().getName();
            if (type == null) {
                log.debug("Didn't save snapshot '{}' since the CloudEvent type for '{}' is unavailable.", key, tagged.event().getClass().getName());
                return false;
            }
            // The append result carries no CloudEvents. The matcher needs only their type and tags.
            var event = CloudEventBuilder.v1().withId("snapshot-check").withSource(URI.create("urn:occurrent:snapshot")).withType(type).build();
            if (!DcbCloudEvents.matches(DcbCloudEvents.withTags(event, tagged.tags()), criteria)) {
                String eventType = needsType ? type : cloudEventType(tagged.event()).orElse(type);
                log.debug("Didn't save snapshot '{}' since appended event type '{}' doesn't match the read criteria.", key, eventType);
                return false;
            }
        }
        return true;
    }

    private static boolean constrainsType(DcbCriterion item) {
        return !item.types().isEmpty() || !item.excludedTypes().isEmpty();
    }

    @SuppressWarnings("unchecked")
    private Optional<String> cloudEventType(E event) {
        try {
            return Optional.of(applicationService.getCloudEventType((Class<? extends E>) event.getClass()));
        } catch (UnsupportedOperationException ignored) {
            return Optional.empty();
        }
    }

    private record TaggedEvent<E>(E event, Set<Tag> tags) {
    }

    private record Executed<S extends @Nullable Object, E>(Optional<DcbAppendResult> appendResult, Decider.Decision<S, E> decision, int tailSize,
                                                          List<TaggedEvent<E>> taggedEvents) {
    }
}
