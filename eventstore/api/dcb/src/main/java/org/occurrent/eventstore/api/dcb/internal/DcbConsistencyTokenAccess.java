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

package org.occurrent.eventstore.api.dcb.internal;

import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;

import static java.lang.invoke.MethodType.methodType;

/**
 * Gives Occurrent stores access to the metadata on a DCB consistency token.
 */
public final class DcbConsistencyTokenAccess {
    private static final MethodHandle WITH_PROVENANCE;
    private static final MethodHandle PROVENANCE;

    static {
        try {
            var lookup = MethodHandles.privateLookupIn(DcbConsistencyToken.class, MethodHandles.lookup());
            WITH_PROVENANCE = lookup.findVirtual(DcbConsistencyToken.class, "withProvenance",
                    methodType(DcbConsistencyToken.class, Provenance.class));
            PROVENANCE = lookup.findVirtual(DcbConsistencyToken.class, "provenance", methodType(Provenance.class));
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private DcbConsistencyTokenAccess() {
    }

    /**
     * Information a store records about where its read ran.
     */
    public interface Provenance {
    }

    public static DcbConsistencyToken withProvenance(DcbConsistencyToken token, Provenance provenance) {
        try {
            return (DcbConsistencyToken) WITH_PROVENANCE.invokeExact(token, provenance);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new AssertionError(e);
        }
    }

    public static @Nullable Provenance provenance(DcbConsistencyToken token) {
        try {
            return (Provenance) PROVENANCE.invokeExact(token);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new AssertionError(e);
        }
    }
}
