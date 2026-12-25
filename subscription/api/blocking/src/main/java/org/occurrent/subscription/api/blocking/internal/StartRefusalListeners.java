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

package org.occurrent.subscription.api.blocking.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;

import java.util.List;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. Adds and calls the {@link StartRefusalListener}s of a model. A listener that
 * implements {@link ToldFirst} is called before every listener that doesn't, whichever was added first. Within each
 * group the listeners are called in the order they were added, and
 * {@link #tellEach} calls every listener even when one throws, an {@link Error} included.
 * {@code CompetingConsumerSubscriptionModel} adds a {@link ToldFirst} listener, so a listener the application added to
 * the wrapped model before wrapping it can't keep the competing model from giving back the lease of a refused
 * subscription by never returning.
 */
@NullMarked
public final class StartRefusalListeners {

    private StartRefusalListeners() {
    }

    /**
     * A listener of a wrapping model, told before every listener that is not one. A model that passes its listeners on
     * to the model it wraps passes a {@code ToldFirst} listener on unchanged, so each model it reaches tells it first.
     */
    public interface ToldFirst extends StartRefusalListener {
    }

    /**
     * Adds {@code listener} to {@code listeners}, after the {@link ToldFirst} listeners when it is one, and at the end
     * otherwise.
     */
    public static void add(List<StartRefusalListener> listeners, StartRefusalListener listener) {
        requireNonNull(listener, StartRefusalListener.class.getSimpleName() + " cannot be null");
        synchronized (listeners) {
            if (listener instanceof ToldFirst) {
                int toldFirst = 0;
                while (toldFirst < listeners.size() && listeners.get(toldFirst) instanceof ToldFirst) {
                    toldFirst++;
                }
                listeners.add(toldFirst, listener);
            } else {
                listeners.add(listener);
            }
        }
    }

    /**
     * Removes {@code listener} from {@code listeners}, locked the same way as {@link #add}.
     */
    public static void remove(List<StartRefusalListener> listeners, StartRefusalListener listener) {
        requireNonNull(listener, StartRefusalListener.class.getSimpleName() + " cannot be null");
        synchronized (listeners) {
            listeners.remove(listener);
        }
    }

    /**
     * Calls {@code tell} with each of {@code listeners} in turn. Whatever a call throws is given to {@code failed} and
     * the next listener is told. The first {@link Error} thrown is thrown again once every listener has been told.
     */
    public static void tellEach(List<StartRefusalListener> listeners, Consumer<StartRefusalListener> tell, Consumer<Throwable> failed) {
        @Nullable Error firstError = null;
        for (StartRefusalListener listener : listeners) {
            try {
                tell.accept(listener);
            } catch (Throwable e) {
                failed.accept(e);
                if (e instanceof Error error && firstError == null) {
                    firstError = error;
                }
            }
        }
        if (firstError != null) {
            throw firstError;
        }
    }
}
