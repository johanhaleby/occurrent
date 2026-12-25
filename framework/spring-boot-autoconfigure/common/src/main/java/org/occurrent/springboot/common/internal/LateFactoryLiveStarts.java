/*
 *
 *  Copyright 2026 Johan Haleby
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

package org.occurrent.springboot.common.internal;

import org.jspecify.annotations.Nullable;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Internal, not part of the public API. The start boundary each FactoryBean built after startup read as it was created,
 * for the products it builds.
 * <p>
 * Spring calls a post-processor before a factory's own initialization but none before its {@code getObject}, so the
 * boundary belongs to the creation of the factory. Apart from one case with a prototype factory, described below, a
 * product never takes a boundary read after its {@code getObject} started, so a write the factory or
 * {@code getObject} makes, or one made on another thread meanwhile, reaches it. It can get events written before it was
 * built, and which ones depends on its factory:
 * <ul>
 *     <li>A singleton or scoped factory's product takes the boundary that factory read. When the product is built in
 *     the {@code getBean} call that created the factory, that's every event written from that call on. When the factory
 *     was created in an earlier call, by a {@code getBean} of the factory itself, or the product is a later one of a
 *     factory whose products aren't cached, it's also every event written between the factory's creation and the
 *     product's.</li>
 *     <li>A prototype factory is created in the same call as its product. The product takes the boundary of the oldest
 *     factory under its bean name that was created on its thread, hasn't been claimed by a product and hasn't been
 *     garbage collected. When all of them are collected, it takes the boundary of the oldest one, since the JVM can
 *     collect a prototype factory once its {@code getObject} no longer uses it. A claim can't tell which factory is the
 *     product's own, as its {@code getObject} can create a newer one with {@code getBean} of the factory itself, which
 *     makes no product, so it drops every collected factory under the name and removes the newest of the others. The
 *     product's boundary is earlier than its own factory's when it takes that of an older factory, which is one whose
 *     {@code getObject} asked for this product under its own name, one asked for with {@code getBean} of the factory
 *     itself, or one whose creation failed. The product then also gets every event written since that older factory was
 *     created. A product whose factory was dropped, with no factory left under the name, starts at the boundary of the
 *     context, which is earlier still. The exception is a {@code getObject} that creates another factory under the name
 *     that no product claims, with {@code getBean} of the factory itself or a creation that fails, when its own factory
 *     has been collected or dropped. Its product can then take the boundary of that newer factory, which is later than
 *     its own.</li>
 * </ul>
 * A new prototype factory reads its boundary with {@link #newestUnclaimedLiveStart(String)} as the earliest the event
 * store may return, so of those factories the oldest is the earliest even when two reads of the store could go back,
 * as two MongoDB sessions can when the primary changes. A product whose factory was built before the startup scan
 * ended takes none, and starts at the boundary of the context, so it also gets every event written while the
 * application started and while {@code getObject} ran. A prototype factory built then is recorded with no boundary, so
 * a product that takes that factory's boundary starts there too.
 * <p>
 * Keyed by the factory instance and held weakly, so a factory whose creation failed, or a prototype factory whose
 * product is built, isn't kept alive by this class. A boundary looked up by its factory goes at the next access after
 * the factory is collected. A prototype factory's boundary is also kept with the factory on its thread, until a claim
 * under its name removes it as the newest. A collected factory is dropped at the next claim under its name, or when a
 * new factory is created under that name while the collected one isn't the oldest.
 */
public final class LateFactoryLiveStarts {
    private final LateLiveStarts liveStartByFactory = new LateLiveStarts();
    // Oldest first, and dropped with the thread. No boundary is earlier than one before it, since a factory reads its
    // own no earlier than the newest one, and the factories with none were built before any that read one
    private final ThreadLocal<Map<String, List<UnclaimedFactory>>> unclaimedPrototypeFactoriesOfThisThread =
            new ThreadLocal<>();

    /**
     * Called when a factory under {@code beanName} is created, before its initialization.
     *
     * @param liveStart The boundary the factory read, or null when there is none
     */
    public void factoryCreated(String beanName, Object factory, boolean prototype, @Nullable String liveStart) {
        if (liveStart != null) {
            liveStartByFactory.put(factory, liveStart);
        }
        if (prototype) {
            Map<String, List<UnclaimedFactory>> unclaimedByName = unclaimedPrototypeFactoriesOfThisThread.get();
            if (unclaimedByName == null) {
                unclaimedByName = new HashMap<>();
                unclaimedPrototypeFactoriesOfThisThread.set(unclaimedByName);
            }
            List<UnclaimedFactory> unclaimed = unclaimedByName.computeIfAbsent(beanName, ignored -> new ArrayList<>());
            dropCollectedAfterTheOldest(unclaimed);
            unclaimed.add(new UnclaimedFactory(new WeakReference<>(factory), liveStart));
        }
    }

    /**
     * @return The boundary {@code factory} read when it was created, or null when it was created before the startup
     * scan ended
     */
    public @Nullable String liveStartOf(Object factory) {
        return liveStartByFactory.get(factory);
    }

    /**
     * @return The boundary of the newest unclaimed factory under {@code beanName} on this thread that read one,
     * collected or not, for the next factory under that name to read its own from, or null when there is none
     */
    public @Nullable String newestUnclaimedLiveStart(String beanName) {
        List<UnclaimedFactory> unclaimed = unclaimedOfThisThread(beanName);
        if (unclaimed == null) {
            return null;
        }
        for (int i = unclaimed.size() - 1; i >= 0; i--) {
            UnclaimedFactory factory = unclaimed.get(i);
            if (factory.liveStart() != null) {
                return factory.liveStart();
            }
        }
        return null;
    }

    /**
     * Claims a prototype factory under {@code beanName} on this thread, for a product that has just been built. Every
     * collected factory under that name is dropped and then the newest of the others is removed. The one removed isn't
     * always the product's own, when a factory asked for with {@code getBean} of the factory itself was created after
     * it, so the boundary returned is that of the oldest one that isn't collected.
     *
     * @return The boundary of the oldest unclaimed, uncollected factory under that name on this thread, or of the oldest
     * unclaimed one when all are collected, or null when there is none
     */
    public @Nullable String claimPrototypeFactory(String beanName) {
        Map<String, List<UnclaimedFactory>> unclaimedByName = unclaimedPrototypeFactoriesOfThisThread.get();
        List<UnclaimedFactory> unclaimed = unclaimedByName == null ? null : unclaimedByName.get(beanName);
        if (unclaimed == null) {
            return null;
        }
        UnclaimedFactory oldest = unclaimed.getFirst();
        // A collected factory is passed over while another is left, since it can be one whose creation failed
        unclaimed.removeIf(UnclaimedFactory::collected);
        @Nullable String liveStart = (unclaimed.isEmpty() ? oldest : unclaimed.getFirst()).liveStart();
        if (!unclaimed.isEmpty()) {
            unclaimed.removeLast();
        }
        if (unclaimed.isEmpty()) {
            unclaimedByName.remove(beanName);
        }
        return liveStart;
    }

    // The oldest is kept even when it's collected, since it can be the factory of a product not yet claimed, and no
    // factory after it read an earlier boundary
    private static void dropCollectedAfterTheOldest(List<UnclaimedFactory> unclaimed) {
        if (!unclaimed.isEmpty()) {
            unclaimed.subList(1, unclaimed.size()).removeIf(UnclaimedFactory::collected);
        }
    }

    private @Nullable List<UnclaimedFactory> unclaimedOfThisThread(String beanName) {
        Map<String, List<UnclaimedFactory>> unclaimedByName = unclaimedPrototypeFactoriesOfThisThread.get();
        return unclaimedByName == null ? null : unclaimedByName.get(beanName);
    }

    // The boundary is kept next to the factory, since nothing holds a prototype factory once its getObject has
    // returned and it can be collected before its product claims it
    private record UnclaimedFactory(WeakReference<Object> factory, @Nullable String liveStart) {
        boolean collected() {
            return factory.refersTo(null);
        }
    }
}
