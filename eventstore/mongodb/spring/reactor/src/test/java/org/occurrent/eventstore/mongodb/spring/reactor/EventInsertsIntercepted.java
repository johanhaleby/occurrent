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

package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.client.result.InsertManyResult;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;
import org.reactivestreams.Publisher;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.function.Supplier;

/**
 * Wraps a {@link MongoDatabase} so every {@code insertMany} on its "events" collection goes through a hook, which is
 * where the DCB append of the reactor store inserts its events.
 */
final class EventInsertsIntercepted {

    private EventInsertsIntercepted() {
    }

    /**
     * Receives the real insert as a supplier, so it can run it, fail instead of it or signal around it.
     */
    interface InsertHook {
        Publisher<InsertManyResult> around(Supplier<Publisher<InsertManyResult>> insert);
    }

    static MongoDatabase over(MongoDatabase database, InsertHook hook) {
        return databaseProxy(database, hook);
    }

    private static MongoDatabase databaseProxy(MongoDatabase delegate, InsertHook hook) {
        return (MongoDatabase) Proxy.newProxyInstance(MongoDatabase.class.getClassLoader(), new Class<?>[]{MongoDatabase.class}, (proxy, method, args) -> {
            Object result = invoke(method, delegate, args);
            if (result instanceof MongoCollection<?> collection && "events".equals(args[0])) {
                return collectionProxy(collection, hook);
            }
            // The withX methods return a new database that must stay proxied
            return result instanceof MongoDatabase other ? databaseProxy(other, hook) : result;
        });
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<?> collectionProxy(MongoCollection<?> delegate, InsertHook hook) {
        return (MongoCollection<?>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            if (method.getName().equals("insertMany")) {
                return hook.around(() -> {
                    try {
                        return (Publisher<InsertManyResult>) invoke(method, delegate, args);
                    } catch (Throwable e) {
                        throw new IllegalStateException(e);
                    }
                });
            }
            Object result = invoke(method, delegate, args);
            // The withX methods return a new collection that must stay proxied
            return result instanceof MongoCollection<?> other ? collectionProxy(other, hook) : result;
        });
    }

    private static Object invoke(Method method, Object delegate, Object[] args) throws Throwable {
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
