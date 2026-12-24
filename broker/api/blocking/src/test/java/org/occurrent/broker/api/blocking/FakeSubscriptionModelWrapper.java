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

package org.occurrent.broker.api.blocking;

import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;

import java.lang.reflect.Proxy;
import java.util.function.Supplier;

/**
 * A {@link SubscriptionModel} that is also a {@link SubscriptionModelWrapper} and answers nothing but what it wraps.
 * The wrapped model is supplied lazily, so that a wrapper chain can be made to loop back on itself.
 */
final class FakeSubscriptionModelWrapper {

    private FakeSubscriptionModelWrapper() {
    }

    static SubscriptionModel wrapping(Supplier<SubscriptionModel> wrapped) {
        return (SubscriptionModel) Proxy.newProxyInstance(FakeSubscriptionModelWrapper.class.getClassLoader(),
                new Class<?>[]{SubscriptionModel.class, SubscriptionModelWrapper.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getWrappedSubscriptionModel")) {
                        return wrapped.get();
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
