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

package org.occurrent.testsupport.mongodb;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.TransactionBody;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

import static java.util.Objects.requireNonNull;

/**
 * A {@link MongoClient} that runs a hook at a point of a write of the native {@code MongoEventStore}, so a test can
 * park the write while it holds a position that nothing has committed.
 * <p>
 * Two points are available. {@link #beforeEachCommit} holds a write after its transaction body has run and before the
 * transaction commits, which is where a stream write has reserved its positions and inserted its events without making
 * them visible. {@link #beforeEachSession} runs before a session starts, which is before a stream write has reserved
 * anything but after a DCB append has, and which is also where a test injects a failure to start a session.
 */
public final class HoldingMongoClient {

    private HoldingMongoClient() {
    }

    /**
     * Wraps {@code delegate} so that {@code hook} runs on the calling thread before every {@code startSession}. The
     * hook decides whether to block, and a hook that returns lets the call through.
     */
    public static MongoClient beforeEachSession(MongoClient delegate, Runnable hook) {
        requireNonNull(delegate, "delegate cannot be null");
        requireNonNull(hook, "hook cannot be null");
        return proxy(MongoClient.class, (method, args) -> {
            if (method.getName().equals("startSession")) {
                hook.run();
            }
            return invoke(delegate, method, args);
        });
    }

    /**
     * Wraps {@code delegate} so that {@code hook} runs on the calling thread after the body of every
     * {@code withTransaction} of a session it starts has returned, and before the driver commits the transaction. A
     * body that throws skips the hook, since that transaction aborts and has nothing to hold.
     * <p>
     * A stream write of the store reserves its positions and inserts its events in that body, so a hook that blocks on
     * its first call holds the write with its positions assigned and its events invisible. A DCB append reserves its
     * positions before it opens the session and inserts its events and updates its markers in the body, so the same
     * point holds it with its marker writes uncommitted, and an append that touches one of those markers waits for it.
     * A hook that returns lets the commit through. Only {@code withTransaction} is wrapped. A transaction a caller
     * starts and commits by hand on the session is not held.
     */
    public static MongoClient beforeEachCommit(MongoClient delegate, Runnable hook) {
        requireNonNull(delegate, "delegate cannot be null");
        requireNonNull(hook, "hook cannot be null");
        return proxy(MongoClient.class, (method, args) -> {
            Object result = invoke(delegate, method, args);
            if (method.getName().equals("startSession")) {
                return holdingSession((ClientSession) result, hook);
            }
            return result;
        });
    }

    private static ClientSession holdingSession(ClientSession session, Runnable hook) {
        return proxy(ClientSession.class, (method, args) -> {
            if (method.getName().equals("withTransaction") && args != null && args.length > 0 && args[0] instanceof TransactionBody<?> body) {
                Object[] holdingArgs = args.clone();
                holdingArgs[0] = (TransactionBody<Object>) () -> {
                    Object result = body.execute();
                    hook.run();
                    return result;
                };
                return invoke(session, method, holdingArgs);
            }
            return invoke(session, method, args);
        });
    }

    private static <T> T proxy(Class<T> type, Handler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> handler.handle(method, args)));
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    @FunctionalInterface
    private interface Handler {
        Object handle(Method method, Object[] args) throws Throwable;
    }
}
