/*
 *
 *  Copyright 2024 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.springboot.blocking;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.occurrent.annotation.ResumeBehavior;
import org.occurrent.annotation.StartupMode;
import org.occurrent.annotation.StreamSubscription.StartPosition;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.eventstore.api.dcb.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.internal.DcbCatchupReads;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.StartupWorkaround;
import org.occurrent.springboot.common.SubscriptionResumePoints;
import org.occurrent.springboot.common.internal.AsynchronousSubscribables;
import org.occurrent.springboot.common.internal.LiveStartCheckpoints;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DcbStartAt;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.RegisteringSubscribable;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.api.blocking.internal.StartPositionPin;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerSubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.TimeBasedCheckpoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.BeanCurrentlyInCreationException;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.context.ApplicationContext;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME;

/**
 * The blocking-stack start-position and startup logic shared by the annotation registrars: it turns the annotation
 * start knobs into a {@link StartAt}/{@link DcbStartAt} (with the replay-then-resume behavior), decides whether a
 * subscription should block until started, and applies the Spring startup workarounds. The reactive stack rejects
 * time-based start positions, so this logic is deliberately not shared with it.
 * <p>
 * It also holds the start boundary of the application context, the live start the event store reports when its bean
 * is created. A first start that goes straight to live begins there, so an event written while the application starts
 * reaches it. A bean built after startup begins at a boundary read when it is created. Over a checkpoint storage the
 * store starter doesn't know to compare with the boundary, or on a subscription model without a
 * {@link DurableSubscriptionModel}, the start is the one it was in 0.34.0, except NOW under SAME_AS_START_AT, which
 * stores nothing and still begins at the boundary.
 */
class StartPositionSupport {

    private record Boundary(UnaryOperator<@Nullable String> reader, @Nullable String liveStart) {
    }

    private static final Logger log = LoggerFactory.getLogger(StartPositionSupport.class);

    private final ApplicationContext applicationContext;
    // The boundary each unproxied bean that opens catch-up read scopes reported when it was created, by bean name
    private final Map<String, Boundary> boundaries = new ConcurrentHashMap<>();
    private final AtomicBoolean boundaryStoreRequested = new AtomicBoolean();
    // The boundary of each subscription a bean built after startup registers, in place of the context's
    private final Map<String, String> lateLiveStarts = new ConcurrentHashMap<>();

    StartPositionSupport(ApplicationContext applicationContext) {
        this.applicationContext = applicationContext;
    }

    // Read from the bean itself, so reading the boundary invokes no advice and looks nothing up by name. A proxy with a
    // single target is read through that target, and any other proxy is skipped with a warning. Every such bean records
    // its own, and the store the subscription model reads decides which one counts, so a store with no live start, such
    // as the in-memory one, can't stand in for it. A failed read fails the bean, since starting without the boundary
    // would skip what is written during startup.
    //
    // Holds no lock, since creating the store below waits for a thread already creating it, and that thread enters
    // here from the store's own callback.
    void recordStartBoundaryOf(Object bean, String beanName) {
        if (boundaries.containsKey(beanName)) {
            return;
        }
        @Nullable Object target = unproxied(bean, beanName);
        if (target == null) {
            return;
        }
        @Nullable UnaryOperator<@Nullable String> reader = liveStartReaderOf(target);
        if (reader == null) {
            return;
        }
        boundaries.putIfAbsent(beanName, new Boundary(reader, reader.apply(null)));
        createBoundaryStoreOnce();
    }

    private static @Nullable Object unproxied(Object bean, String beanName) {
        if (!AopUtils.isAopProxy(bean)) {
            return bean;
        }
        @Nullable Object target = AopProxyUtils.getSingletonTarget(bean);
        if (target == null && (bean instanceof CatchupReads || bean instanceof DcbCatchupReads)) {
            log.warn("The event store bean {} is a proxy without a single target, so the annotated subscriptions that start live can't begin where the event store was when it was " +
                     "created, and start where the event store is when they subscribe, as in 0.34.0. An event written while the application starts can then be missed.", beanName);
        }
        return target;
    }

    // Another store on the same collection can write while the application starts, before the store the model reads
    // exists. Creating that store at the first store's callback reads its boundary before such a write can happen.
    // Spring refuses to create the bean whose callback this is a second time, which is the usual case of one store, and
    // a store that depends on that bean, and both record their boundary as their own creation finishes.
    private void createBoundaryStoreOnce() {
        if (!boundaryStoreRequested.compareAndSet(false, true)) {
            return;
        }
        try {
            boundaryStoreName();
        } catch (BeanCreationException e) {
            if (!e.contains(BeanCurrentlyInCreationException.class)) {
                throw e;
            }
        }
    }

    // The store the subscription model reads, picked the way Spring resolves the model's EventStoreQueries parameter
    // and DcbEventStore provider, the only one or the @Primary one. Resolving it creates it. Null when there is none,
    // or several and none of them @Primary, where the model's own wiring fails as well.
    private @Nullable String boundaryStoreName() {
        Set<EventStoreCapability> capabilities = applicationContext.getBeanProvider(OccurrentProperties.class).getIfAvailable(OccurrentProperties::new).getEventStore().getCapabilities();
        @Nullable String name = capabilities.contains(EventStoreCapability.STREAM) ? uniqueOrPrimaryBeanName(EventStoreQueries.class) : null;
        return name == null && capabilities.contains(EventStoreCapability.DCB) ? uniqueOrPrimaryBeanName(DcbEventStore.class) : name;
    }

    private @Nullable String uniqueOrPrimaryBeanName(Class<?> type) {
        try {
            return applicationContext.getAutowireCapableBeanFactory().resolveNamedBean(type).getBeanName();
        } catch (NoSuchBeanDefinitionException e) {
            return null;
        }
    }

    private @Nullable Boundary boundaryOfTheStore() {
        @Nullable String name = boundaryStoreName();
        return name == null ? null : boundaries.get(name);
    }

    private static @Nullable UnaryOperator<@Nullable String> liveStartReaderOf(Object bean) {
        if (bean instanceof CatchupReads reads) {
            return notBefore -> {
                try (CatchupReadScope scope = requireScope(reads.openCatchupReadScope(notBefore), bean, "openCatchupReadScope")) {
                    return scope.liveStart();
                }
            };
        } else if (bean instanceof DcbCatchupReads reads) {
            return notBefore -> {
                try (DcbCatchupReadScope scope = requireScope(reads.openDcbCatchupReadScope(notBefore), bean, "openDcbCatchupReadScope")) {
                    return scope.liveStart();
                }
            };
        }
        return null;
    }

    // The Mongo and in-memory event stores always open a scope. A Mockito mock returns null, and the failure says so.
    private static <S> S requireScope(@Nullable S scope, Object bean, String method) {
        if (scope == null) {
            throw new IllegalStateException(("The event store %s returned no scope from %s, so the start boundary of the annotated subscriptions can't be read. " +
                    "A mocked event store has to return a scope from %s.").formatted(bean.getClass().getName(), method, method));
        }
        return scope;
    }

    // The boundary for a bean built after startup, read from the same event store, or null when there is none. A store
    // that reports one never returns one earlier than notBefore
    @Nullable String readLateLiveStart(@Nullable String notBefore) {
        @Nullable Boundary boundary = boundaryOfTheStore();
        return boundary == null ? null : boundary.reader().apply(notBefore);
    }

    void startAtLateBoundary(String subscriptionId, @Nullable String liveStart) {
        if (liveStart != null) {
            lateLiveStarts.put(subscriptionId, liveStart);
        }
    }

    void forgetLateBoundary(String subscriptionId) {
        lateLiveStarts.remove(subscriptionId);
    }

    // TODO Also check resume behavior if subscription exists!
    static boolean shouldWaitUntilStarted(StartPositionToUse startPositionToUse, StartupMode startupMode) {
        return switch (startupMode) {
            case DEFAULT -> switch (startPositionToUse) {
                case StartPositionToUse.StartAtISO8601 ignored -> false;
                case StartPositionToUse.StartAtTimeEpoch ignored -> false;
                case StartPositionToUse.StartAtStartPosition startPosition -> switch (startPosition.startPosition) {
                    case BEGINNING_OF_TIME -> false;
                    case NOW, DEFAULT -> true;
                };
            };
            case WAIT_UNTIL_STARTED -> true;
            case BACKGROUND -> false;
        };
    }

    StartAt generateAgnosticStartAt(String subscriptionId, org.occurrent.annotation.StartPosition startPosition, long startAtGlobalPosition, ResumeBehavior resumeBehavior) {
        return withResumePoint(subscriptionId, agnosticStartAt(subscriptionId, startPosition, startAtGlobalPosition, resumeBehavior));
    }

    // Build the neutral StartAt over the unified global position. BEGINNING replays from global position 0,
    // startAtGlobalPosition replays after a specific position, both applying the same replay-then-resume logic. NOW goes
    // straight to live. DEFAULT is the model default at every layer, so a catch-up reads storage, goes live when nothing
    // is stored and resumes a replay it stored a checkpoint for (issue 1418).
    private StartAt agnosticStartAt(String subscriptionId, org.occurrent.annotation.StartPosition startPosition, long startAtGlobalPosition, ResumeBehavior resumeBehavior) {
        if (startAtGlobalPosition >= 0) {
            return replayThenResumeAgnostic(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(startAtGlobalPosition)), resumeBehavior);
        }
        return switch (startPosition) {
            case NOW -> liveOnlyStart(subscriptionId, true, resumeBehavior);
            case DEFAULT -> liveOnlyStart(subscriptionId, false, resumeBehavior);
            case BEGINNING -> replayThenResumeAgnostic(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), resumeBehavior);
        };
    }

    // A first start at NOW, or at DEFAULT with nothing stored, goes straight to live, so it begins at the start
    // boundary instead of wherever the feed has reached when the model subscribes (issue 979). NOW under
    // SAME_AS_START_AT stores nothing and starts the live model at the boundary. Every other one pins the boundary as
    // the first checkpoint and starts at the checkpoint the pin settled, see startAtTheSettledCheckpoint. Without a
    // boundary, with a stored checkpoint the pin kept, over a storage the store starter doesn't know to compare with
    // the boundary, or on a model without a DurableSubscriptionModel, the start is the one it was before.
    private StartAt liveOnlyStart(String subscriptionId, boolean now, ResumeBehavior resumeBehavior) {
        @Nullable Checkpoint boundary = startBoundaryFor(subscriptionId);
        if (boundary != null) {
            if (now && resumeBehavior == ResumeBehavior.SAME_AS_START_AT) {
                return StartAt.dynamic(ctx -> leavesNowToTheLiveModel(ctx) ? null : StartAt.checkpoint(boundary));
            }
            @Nullable Checkpoint settled = pinOverNothingStored(subscriptionId, boundary);
            if (settled != null) {
                return startAtTheSettledCheckpoint(settled);
            }
        }
        return now ? nowThenResume(resumeBehavior) : StartAt.subscriptionModelDefault();
    }

    private DcbStartAt dcbLiveOnlyStart(String subscriptionId, boolean now, ResumeBehavior resumeBehavior) {
        @Nullable Checkpoint boundary = startBoundaryFor(subscriptionId);
        if (boundary != null) {
            if (now && resumeBehavior == ResumeBehavior.SAME_AS_START_AT) {
                String checkpoint = boundary.asString();
                return DcbStartAt.dynamic(ctx -> leavesNowToTheLiveModel(ctx) ? null : DcbStartAt.checkpoint(checkpoint));
            }
            @Nullable Checkpoint settled = pinOverNothingStored(subscriptionId, boundary);
            if (settled != null) {
                return dcbStartAtTheSettledCheckpoint(settled.asString());
            }
        }
        return now ? dcbNowThenResume(resumeBehavior) : DcbStartAt.subscriptionModelDefault();
    }

    // A competing consumer model asks at subscribe, before it hands the start to the model it wraps, and every ask
    // after that gets the model default as before. The node can get the lease long after this start, and its durable
    // model then resumes from the checkpoint stored by then and stores this node's write version with it. A save from
    // a later position by the node that holds the lease is refused once the pin moved the stored checkpoint earlier
    // (ADR 186). Any other model starts at the checkpoint the pin settled. Its durable model would read storage when it
    // subscribes, and by then a save from a later position by another node can have replaced the pin, since a save
    // without a write version isn't refused. Starting there would skip the events in between.
    private static StartAt startAtTheSettledCheckpoint(Checkpoint settled) {
        AtomicBoolean competes = new AtomicBoolean();
        return StartAt.dynamic(ctx -> {
            if (competes.get() || CompetingConsumerSubscriptionModel.class.isAssignableFrom(ctx.subscriptionModelType())) {
                competes.set(true);
                return StartAt.subscriptionModelDefault();
            }
            return StartAt.checkpoint(settled);
        });
    }

    private static DcbStartAt dcbStartAtTheSettledCheckpoint(String settled) {
        AtomicBoolean competes = new AtomicBoolean();
        return DcbStartAt.dynamic(ctx -> {
            if (competes.get() || CompetingConsumerSubscriptionModel.class.isAssignableFrom(ctx.subscriptionModelType())) {
                competes.set(true);
                return DcbStartAt.subscriptionModelDefault();
            }
            return DcbStartAt.checkpoint(settled);
        });
    }

    // Null when there is no boundary, when the store starter cannot turn it into a checkpoint, and when the
    // application's SubscriptionResumePoints answers for the subscription, since that answer is an explicit start
    private @Nullable Checkpoint startBoundaryFor(String subscriptionId) {
        @Nullable String liveStart = lateLiveStarts.get(subscriptionId);
        if (liveStart == null) {
            @Nullable Boundary boundary = boundaryOfTheStore();
            liveStart = boundary == null ? null : boundary.liveStart();
        }
        if (liveStart == null) {
            return null;
        }
        @Nullable SubscriptionResumePoints resumePoints = applicationContext.getBeanProvider(SubscriptionResumePoints.class).getIfAvailable();
        if (resumePoints != null && resumePoints.resumePointFor(subscriptionId) != null) {
            return null;
        }
        @Nullable LiveStartCheckpoints checkpoints = applicationContext.getBeanProvider(LiveStartCheckpoints.class).getIfUnique();
        return checkpoints == null ? null : checkpoints.checkpointOf(liveStart);
    }

    // Pinned whether or not something is stored, since another node may have pinned its own later boundary, or begun
    // delivering from it, and StartPositionPin settles that race by order. A pin over nothing answers the checkpoint the
    // pin settled. Where a checkpoint was stored already, the existence read ran after the boundary was read, so the
    // stored checkpoint can belong to a node that booted at the same time. When the pin settled on the boundary, the
    // storage proved the stored one later and wrote the boundary over it, and the subscription starts there. Otherwise
    // the stored checkpoint is kept, and the subscription resumes from it as it did before.
    //
    // Nothing is pinned over a storage the store starter doesn't know to compare with the boundary, since it would keep
    // a checkpoint another node stored after the boundary was read. The subscription then starts as in 0.34.0, and its
    // durable model reads storage before it reads the position it records.
    //
    // Nothing is pinned either unless the subscription runs on a DurableSubscriptionModel, the model the pin is a first
    // checkpoint for. Another model can refuse the start, as CatchupThenPushSubscriptionModel refuses every start but
    // its default, and can read any checkpoint stored under the id as its own, so a pin it never took would make its
    // next start skip the history.
    private @Nullable Checkpoint pinOverNothingStored(String subscriptionId, Checkpoint boundary) {
        @Nullable CheckpointStorage checkpointStorage = applicationContext.getBeanProvider(CheckpointStorage.class).getIfUnique();
        @Nullable LiveStartCheckpoints checkpoints = applicationContext.getBeanProvider(LiveStartCheckpoints.class).getIfUnique();
        if (checkpointStorage == null || checkpoints == null || !checkpoints.ordersCheckpointsIn(checkpointStorage) || !runsOnADurableModel()) {
            return null;
        }
        boolean checkpointAlreadyExisted = checkpointStorage.exists(subscriptionId);
        if (!checkpointAlreadyExisted && !checkpointStorage.evaluatesWriteConditionsFor(subscriptionId) && !startWhenFirstPositionCanBeOverwritten()) {
            throw firstPositionCanBeOverwritten(checkpointStorage, subscriptionId);
        }
        @Nullable Checkpoint settled = StartPositionPin.pinOrSaveUnconditionally(checkpointStorage, subscriptionId, checkpointAlreadyExisted, boundary);
        if (!checkpointAlreadyExisted || settled != null && settled.asString().equals(boundary.asString())) {
            return settled;
        }
        return null;
    }

    // Resolved the way the starter's subscription DSLs resolve the model they subscribe through. A model that isn't
    // unique, or a proxy without a single target, counts as no durable model
    private boolean runsOnADurableModel() {
        @Nullable Object model;
        try {
            model = AsynchronousSubscribables.resolve(applicationContext, Subscribable.class, RegisteringSubscribable.class);
        } catch (NoSuchBeanDefinitionException e) {
            return false;
        }
        while (model != null) {
            if (AopUtils.isAopProxy(model)) {
                model = AopProxyUtils.getSingletonTarget(model);
            } else if (model instanceof DurableSubscriptionModel) {
                return true;
            } else if (model instanceof SubscriptionModelWrapper wrapper) {
                model = wrapper.getWrappedSubscriptionModel();
            } else {
                return false;
            }
        }
        return false;
    }

    // Refused before the pin writes anything, where the first checkpoint could only be written unconditionally. The
    // durable model refuses the same subscription the same way when no boundary is pinned
    private IllegalStateException firstPositionCanBeOverwritten(CheckpointStorage checkpointStorage, String subscriptionId) {
        return new IllegalStateException("Checkpoint storage " + checkpointStorage.getClass().getName() + " does not evaluate " +
                                         "write conditions for subscription " + subscriptionId + ", so the start boundary " +
                                         "pinned as its first checkpoint could only be written unconditionally. Two nodes " +
                                         "starting it at the same moment could then overwrite each other's first checkpoint " +
                                         "and lose the events between the two positions. The subscription is therefore " +
                                         "refused before anything is written. Use a CheckpointStorage that evaluates " +
                                         "CheckpointWriteCondition.ifAbsent() and answers true from " +
                                         "evaluatesWriteConditionsFor(String) for this subscription, or set " +
                                         "occurrent.subscription.start-when-first-position-can-be-overwritten=true to start " +
                                         "anyway, accepting that loss.");
    }

    private boolean startWhenFirstPositionCanBeOverwritten() {
        return applicationContext.getBeanProvider(OccurrentProperties.class).getIfAvailable(OccurrentProperties::new)
                .getSubscription().isStartWhenFirstPositionCanBeOverwritten();
    }

    // The competing consumer layer lets the instances compete and the durable layer stores and reads a position. A
    // subscription that starts at the same place on every boot must do neither, so these layers are told to delegate
    // to the parent model.
    private static boolean delegatesItsStart(SubscriptionModelContext ctx) {
        Class<?> type = ctx.subscriptionModelType();
        return CompetingConsumerSubscriptionModel.class.isAssignableFrom(type) || DurableSubscriptionModel.class.isAssignableFrom(type);
    }

    // Replay from replayStart, then on later restarts either resume from the stored position (DEFAULT) or replay again
    // (SAME_AS_START_AT). SAME_AS_START_AT also disables the competing consumer and durable position storage by
    // delegating to the parent subscription model for those layers, so an in-memory read model rebuilt on every boot
    // sees every event and keeps no checkpoint. Mirrors the DCB replayThenResume.
    private StartAt replayThenResumeAgnostic(String subscriptionId, StartAt replayStart, ResumeBehavior resumeBehavior) {
        return switch (resumeBehavior) {
            case SAME_AS_START_AT -> StartAt.dynamic(ctx -> {
                return delegatesItsStart(ctx) ? null : replayStart;
            });
            case DEFAULT -> StartAt.dynamic(ctx -> {
                CheckpointStorage checkpointStorage = applicationContext.getBean(CheckpointStorage.class);
                return checkpointStorage.exists(subscriptionId) ? StartAt.subscriptionModelDefault() : replayStart;
            });
        };
    }

    // NOW is where the subscription starts the first time. Under DEFAULT a restart continues from the stored position,
    // which a plain StartAt.now() leaves to the durable layer. Under SAME_AS_START_AT every start is NOW, so the
    // competing consumer and durable layers are told to stay out, as replayThenResumeAgnostic does for a replay start.
    // The catch-up layer stays out too, since a resume there replays from a catch-up position found in storage.
    private StartAt nowThenResume(ResumeBehavior resumeBehavior) {
        return switch (resumeBehavior) {
            case DEFAULT -> StartAt.now();
            case SAME_AS_START_AT -> StartAt.dynamic(ctx -> leavesNowToTheLiveModel(ctx) ? null : StartAt.now());
        };
    }

    private DcbStartAt dcbNowThenResume(ResumeBehavior resumeBehavior) {
        return switch (resumeBehavior) {
            case DEFAULT -> DcbStartAt.now();
            case SAME_AS_START_AT -> DcbStartAt.dynamic(ctx -> leavesNowToTheLiveModel(ctx) ? null : DcbStartAt.now());
        };
    }

    private static boolean leavesNowToTheLiveModel(SubscriptionModelContext ctx) {
        return delegatesItsStart(ctx) || isCatchupLayer(ctx);
    }

    private static boolean isCatchupLayer(SubscriptionModelContext ctx) {
        return CatchupSubscriptionModel.class.isAssignableFrom(ctx.subscriptionModelType());
    }

    void applyStartupWorkarounds() {
        // These are workarounds for https://github.com/spring-projects/spring-framework/issues/32904
        // Each store starter contributes the beans its own stack has to force into existence, this module knows none.
        applicationContext.getBeanProvider(StartupWorkaround.class).forEach(StartupWorkaround::apply);
        try {
            applicationContext.getBean("springApplicationAdminRegistrar");
        } catch (NoSuchBeanDefinitionException ignored) {
        }
        // End workarounds
    }

    DcbStartAt generateDcbStartAt(String subscriptionId, org.occurrent.annotation.StartPosition startPosition, long startAtDcbPosition, ResumeBehavior resumeBehavior) {
        return withResumePoint(subscriptionId, dcbStartAt(subscriptionId, startPosition, startAtDcbPosition, resumeBehavior));
    }

    @SuppressWarnings("removal")
    private DcbStartAt dcbStartAt(String subscriptionId, org.occurrent.annotation.StartPosition startPosition, long startAtDcbPosition, ResumeBehavior resumeBehavior) {
        if (startAtDcbPosition >= 0) {
            // Start after a specific position, applying the same replay-then-resume logic BEGINNING uses.
            return replayThenResume(subscriptionId, DcbStartAt.afterPosition(startAtDcbPosition), resumeBehavior);
        }
        return switch (startPosition) {
            case NOW -> dcbLiveOnlyStart(subscriptionId, true, resumeBehavior);
            case DEFAULT -> dcbLiveOnlyStart(subscriptionId, false, resumeBehavior);
            case BEGINNING -> replayThenResume(subscriptionId, DcbStartAt.beginning(), resumeBehavior);
        };
    }

    // Replay from replayStart, then on later restarts either resume from the stored position (DEFAULT) or replay again
    // (SAME_AS_START_AT). SAME_AS_START_AT also disables the competing consumer and durable position storage by
    // delegating to the parent subscription model for those layers, so an in-memory read model rebuilt on every boot
    // sees every event and keeps no checkpoint.
    private DcbStartAt replayThenResume(String subscriptionId, DcbStartAt replayStart, ResumeBehavior resumeBehavior) {
        return switch (resumeBehavior) {
            case SAME_AS_START_AT -> DcbStartAt.dynamic(ctx -> {
                return delegatesItsStart(ctx) ? null : replayStart;
            });
            case DEFAULT -> DcbStartAt.dynamic(ctx -> {
                CheckpointStorage checkpointStorage = applicationContext.getBean(CheckpointStorage.class);
                return checkpointStorage.exists(subscriptionId) ? DcbStartAt.subscriptionModelDefault() : replayStart;
            });
        };
    }

    @NonNull StartAt generateStartAt(String subscriptionId, StartPositionToUse startPositionToUse, ResumeBehavior resumeBehavior) {
        return withResumePoint(subscriptionId, streamStartAt(subscriptionId, startPositionToUse, resumeBehavior));
    }

    private StartAt streamStartAt(String subscriptionId, StartPositionToUse startPositionToUse, ResumeBehavior resumeBehavior) {
        return switch (startPositionToUse) {
            case StartPositionToUse.StartAtISO8601 iso8601 -> switch (resumeBehavior) {
                case SAME_AS_START_AT -> StartAt.dynamic(ctx -> {
                    if (delegatesItsStart(ctx)) {
                        // The subscription always starts and resumes at the same place, so it is in-memory only. The competing
                        // consumer must not kick in and the durable model has no position to store, so both delegate to the parent.
                        return null;
                    }
                    return StartAt.checkpoint(TimeBasedCheckpoint.from(iso8601.offsetDateTime()));
                });
                case DEFAULT -> StartAt.dynamic(() -> {
                    // Here we want to start the given IS8601 date/time the first time the subscription is started,
                    // but then return from the lastest stored checkpoint. To figure this out, we load the
                    // default CheckpointStorage bean and check if a checkpoint exists for this subscription.
                    // If it does, we know that it was not the first time the subscription was started, and thus we just let the
                    // subscription model operate according to its default. Otherwise, we explicitly specify the ISO8601 date as
                    // start date.
                    CheckpointStorage checkpointStorage = applicationContext.getBean(CheckpointStorage.class);
                    boolean checkpointExistsForSubscription = checkpointStorage.exists(subscriptionId);
                    if (checkpointExistsForSubscription) {
                        return StartAt.subscriptionModelDefault();
                    } else {
                        return StartAt.checkpoint(TimeBasedCheckpoint.from(iso8601.offsetDateTime()));
                    }
                });
            };
            case StartPositionToUse.StartAtTimeEpoch epoch -> {
                OffsetDateTime offsetDateTime = OffsetDateTime.ofInstant(Instant.ofEpochMilli(epoch.startAtTimeEpoch), ZoneOffset.UTC);
                yield streamStartAt(subscriptionId, new StartPositionToUse.StartAtISO8601(offsetDateTime), resumeBehavior);
            }
            case StartPositionToUse.StartAtStartPosition startAtStartPosition -> switch (startAtStartPosition.startPosition) {
                case BEGINNING_OF_TIME -> switch (resumeBehavior) {
                    case SAME_AS_START_AT -> StartAt.dynamic(ctx -> {
                        if (delegatesItsStart(ctx)) {
                            // The subscription always starts and resumes at the same place, so it is in-memory only. The competing
                            // consumer must not kick in and the durable model has no position to store, so both delegate to the parent.
                            return null;
                        }
                        return StartAt.checkpoint(TimeBasedCheckpoint.beginningOfTime());
                    });
                    case DEFAULT -> {
                        // Here we want to start the beginning of time the first time the subscription is started,
                        // but then return from the lastest stored checkpoint. To figure this out, we load the
                        // default CheckpointStorage bean and check if a checkpoint exists for this subscription.
                        // If it does, we know that it was not the first time the subscription was started, and thus we just let the
                        // subscription model operate according to its default. Otherwise, we explicitly specify "beginning of time" as
                        // start date.
                        CheckpointStorage checkpointStorage = applicationContext.getBean(CheckpointStorage.class);
                        boolean checkpointExistsForSubscription = checkpointStorage.exists(subscriptionId);
                        if (checkpointExistsForSubscription) {
                            yield StartAt.subscriptionModelDefault();
                        } else {
                            yield StartAt.checkpoint(TimeBasedCheckpoint.beginningOfTime());
                        }
                    }
                };
                case NOW -> liveOnlyStart(subscriptionId, true, resumeBehavior);
                // The model default at every layer, as in agnosticStartAt
                case DEFAULT -> liveOnlyStart(subscriptionId, false, resumeBehavior);
            };
        };
    }

    // Asks the application's SubscriptionResumePoints bean, when it declared one, each time a subscription model resolves
    // the start. A non-null answer replaces the annotation's start, except where that start is null for a competing
    // consumer or durable model, as under SAME_AS_START_AT. Those stay off, so a catch-up above them runs from the answer
    // without its live delegate. A null answer resolves what the annotation built.
    private StartAt withResumePoint(String subscriptionId, StartAt startAt) {
        @Nullable SubscriptionResumePoints resumePoints = applicationContext.getBeanProvider(SubscriptionResumePoints.class).getIfAvailable();
        if (resumePoints == null) {
            return startAt;
        }
        return StartAt.dynamic(context -> {
            @Nullable StartAt built = startAt.get(context);
            if (built == null && !isCatchupLayer(context)) {
                return null;
            }
            @Nullable String resumePoint = resumePoints.resumePointFor(subscriptionId);
            return resumePoint == null ? built : StartAt.checkpoint(new StringBasedCheckpoint(resumePoint));
        });
    }

    private DcbStartAt withResumePoint(String subscriptionId, DcbStartAt startAt) {
        @Nullable SubscriptionResumePoints resumePoints = applicationContext.getBeanProvider(SubscriptionResumePoints.class).getIfAvailable();
        if (resumePoints == null) {
            return startAt;
        }
        return DcbStartAt.dynamic(context -> {
            @Nullable DcbStartAt built = resolve(startAt, context);
            if (built == null && !isCatchupLayer(context)) {
                return null;
            }
            @Nullable String resumePoint = resumePoints.resumePointFor(subscriptionId);
            return resumePoint == null ? built : DcbStartAt.checkpoint(resumePoint);
        });
    }

    private static @Nullable DcbStartAt resolve(DcbStartAt startAt, SubscriptionModelContext context) {
        @Nullable DcbStartAt resolved = startAt;
        while (resolved instanceof DcbStartAt.Dynamic dynamic) {
            resolved = dynamic.function().apply(context);
        }
        return resolved;
    }

    static StartPositionToUse findStartPositionToUseOrThrow(String subscriptionId, String startAtISO8601, long startAtTimeEpoch, StartPosition startPosition) {
        StartPositionToUse iso8601 = startAtISO8601.isBlank() ? null : new StartPositionToUse.StartAtISO8601(startAtISO8601);
        StartPositionToUse epoch = startAtTimeEpoch < 0 ? null : new StartPositionToUse.StartAtTimeEpoch(startAtTimeEpoch);
        // Next, we include the start position based on whether a time has also been explicitly defined
        // (because StartPositionToUse is DEFAULT if not specified explicitly)
        boolean timeExplicitlyDefined = iso8601 != null || epoch != null;
        final StartPositionToUse startAtStartPosition;
        if (timeExplicitlyDefined) {
            startAtStartPosition = startPosition == StartPosition.DEFAULT ? null : new StartPositionToUse.StartAtStartPosition(startPosition);
        } else {
            startAtStartPosition = new StartPositionToUse.StartAtStartPosition(startPosition);
        }
        var definedStartPositions = Stream.of(iso8601, epoch, startAtStartPosition).filter(Objects::nonNull).toList();

        if (definedStartPositions.isEmpty()) {
            throw new IllegalArgumentException("You need to specify at least one valid start position for subscription '%s'.".formatted(subscriptionId));
        } else if (definedStartPositions.size() > 1) {
            String startPositionNames = definedStartPositions.stream()
                    .map(position -> switch (position) {
                        case StartPositionToUse.StartAtISO8601 ignored -> "startAtISO8601";
                        case StartPositionToUse.StartAtTimeEpoch ignored -> "startAtTimeEpoch";
                        case StartPositionToUse.StartAtStartPosition ignored -> "startAt";
                    })
                    .collect(Collectors.joining(" and "));
            throw new IllegalArgumentException("You can only specify one start position for subscription '%s', both %s are defined.".formatted(subscriptionId, startPositionNames));
        } else {
            return definedStartPositions.get(0);
        }
    }

    sealed interface StartPositionToUse {
        record StartAtISO8601(OffsetDateTime offsetDateTime) implements StartPositionToUse {

            StartAtISO8601(String iso8601) {
                this(toOffsetDateTime(iso8601));
            }

            static OffsetDateTime toOffsetDateTime(String iso8601) {
                try {
                    // Attempt to parse as OffsetDateTime directly which will fail if timezone is missing
                    return OffsetDateTime.parse(iso8601.trim(), DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                } catch (DateTimeParseException e) {
                    // No timezone, parse as a LocalDateTime and apply UTC
                    try {
                        return LocalDateTime.parse(iso8601.trim(), ISO_LOCAL_DATE_TIME).atOffset(ZoneOffset.UTC);
                    } catch (DateTimeParseException ex) {
                        throw new IllegalArgumentException("Invalid ISO8601 format: '" + iso8601 + "'", ex);
                    }
                }
            }
        }

        record StartAtTimeEpoch(long startAtTimeEpoch) implements StartPositionToUse {
            public StartAtTimeEpoch {
                if (startAtTimeEpoch < 0) {
                    throw new IllegalArgumentException("startAtTimeEpoch cannot be negative");
                }
            }
        }

        record StartAtStartPosition(StartPosition startPosition) implements StartPositionToUse {
        }
    }
}
