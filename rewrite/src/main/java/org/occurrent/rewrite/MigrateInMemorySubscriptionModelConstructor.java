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
package org.occurrent.rewrite;

import org.openrewrite.ExecutionContext;
import org.openrewrite.Recipe;
import org.openrewrite.TreeVisitor;
import org.openrewrite.java.JavaVisitor;
import org.openrewrite.java.MethodMatcher;
import org.openrewrite.java.tree.*;

import java.util.ArrayList;
import java.util.List;

/**
 * Rewrites a call to a removed {@code InMemorySubscriptionModel} constructor that passes the library's own defaults,
 * {@code Executors.newCachedThreadPool()} and {@code LinkedBlockingQueue::new}, into the constructor that takes what
 * is left. {@code new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy)} becomes
 * {@code new InMemorySubscriptionModel(retryStrategy)}, and a {@code DataFieldReader} after the queue is kept. A call
 * with any other executor or queue is left alone, since what it relied on needs the manual steps in
 * doc/migration/upgrading-to-0.35.0.md. Java only.
 */
public class MigrateInMemorySubscriptionModelConstructor extends Recipe {

    private static final String IN_MEMORY_SUBSCRIPTION_MODEL = "org.occurrent.subscription.inmemory.InMemorySubscriptionModel";
    private static final String EXECUTORS = "java.util.concurrent.Executors";
    private static final String LINKED_BLOCKING_QUEUE = "java.util.concurrent.LinkedBlockingQueue";
    private static final MethodMatcher NEW_CACHED_THREAD_POOL = new MethodMatcher(EXECUTORS + " newCachedThreadPool()");

    @Override
    public String getDisplayName() {
        return "Drop the default executor and queue from an `InMemorySubscriptionModel` constructor";
    }

    @Override
    public String getDescription() {
        return "The `InMemorySubscriptionModel` constructors that take an `ExecutorService` and a queue supplier are gone, " +
               "since each subscription runs on its own thread now. This rewrites a call that passes " +
               "`Executors.newCachedThreadPool()`, and `LinkedBlockingQueue::new` if it passes a queue, into the constructor " +
               "that takes the remaining `RetryStrategy` and `DataFieldReader`. A call with any other executor or queue is " +
               "left alone. See doc/migration/upgrading-to-0.35.0.md. Java only.";
    }

    @Override
    public TreeVisitor<?, ExecutionContext> getVisitor() {
        return new JavaVisitor<>() {

            @Override
            public J visitNewClass(J.NewClass newClass, ExecutionContext ctx) {
                J visited = super.visitNewClass(newClass, ctx);
                if (!(visited instanceof J.NewClass n) || !isJavaSource() || n.getClazz() == null
                    || !TypeUtils.isOfClassType(n.getClazz().getType(), IN_MEMORY_SUBSCRIPTION_MODEL)) {
                    return visited;
                }
                List<Expression> args = n.getArguments();
                if (args.size() < 2 || args.size() > 4 || !NEW_CACHED_THREAD_POOL.matches(args.get(0))
                    || args.size() >= 3 && !isLinkedBlockingQueueConstructor(args.get(2))) {
                    return n;
                }
                List<Expression> kept = new ArrayList<>();
                kept.add(args.get(1).withPrefix(Space.EMPTY));
                if (args.size() == 4) {
                    kept.add(args.get(3));
                }
                maybeRemoveImport(EXECUTORS);
                maybeRemoveImport(LINKED_BLOCKING_QUEUE);
                return n.withArguments(kept);
            }

            private boolean isLinkedBlockingQueueConstructor(Expression expression) {
                return expression instanceof J.MemberReference reference
                       && "new".equals(reference.getReference().getSimpleName())
                       && TypeUtils.isOfClassType(reference.getContaining().getType(), LINKED_BLOCKING_QUEUE);
            }

            // rewrite-kotlin represents a Kotlin call with the same J nodes the Java LST uses, and K.CompilationUnit
            // is not a J.CompilationUnit, so this keeps the rewrite off a Kotlin source
            private boolean isJavaSource() {
                return getCursor().firstEnclosing(J.CompilationUnit.class) != null;
            }
        };
    }
}
