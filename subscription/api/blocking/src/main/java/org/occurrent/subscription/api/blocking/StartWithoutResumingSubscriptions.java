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

package org.occurrent.subscription.api.blocking;

import org.jspecify.annotations.NullMarked;

/**
 * A subscription model whose {@code start(false)} touches none of its subscriptions. A catch-up subscription model
 * calls {@code start(false)} so it can decide which subscriptions need replay before they resume live delivery.
 * <p>
 * The model's {@code start(false)} must open no subscription, resume none, and call no code that belongs to one, such
 * as an action, a listener or a {@code StartAt.dynamic(..)} function. A subclass that overrides {@code start(boolean)}
 * has to keep this. A wrapper may implement this only when its {@code start(false)} passes the call straight to a model
 * beneath it that implements it too, and it has to answer {@link #capability(Class)} with nothing when that model
 * doesn't. A model that resumes anything of its own on start, such as a competing consumer that takes back a lease,
 * can't implement it.
 * <p>
 * The model's {@code start(false)} may call the catch-up subscription model that wraps it, such as its
 * {@code start(..)}, {@code stop()} or {@code shutdown()}, as the catch-up's {@code start(..)} describes. When it makes
 * such a call and then throws, the catch-up can be left replaying history for new subscriptions.
 * <p>
 * When {@code start(false)} throws after it started the model, a catch-up that was stopped before the start stays
 * stopped, unless a start of the catch-up made from inside that {@code start(false)} started it again. A replay that handed over to this model while {@code start(false)} ran isn't taken back, so that
 * subscription keeps getting events though the catch-up reports itself stopped.
 * <p>
 * A catch-up subscription model refuses to start, and so does a resume that would start it, when the model it wraps
 * doesn't implement this. Look up this capability with {@link #capability(Class)}.
 */
@NullMarked
public interface StartWithoutResumingSubscriptions extends SubscriptionModelCapability {
}
