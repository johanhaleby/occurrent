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

import org.junit.jupiter.api.Test;
import org.openrewrite.java.JavaParser;
import org.openrewrite.test.RecipeSpec;
import org.openrewrite.test.RewriteTest;
import org.openrewrite.test.TypeValidation;

import static org.occurrent.rewrite.DcbMarkerVersionsStubs.CLOUD_EVENT;
import static org.occurrent.rewrite.InMemorySubscriptionModelStubs.DATA_FIELD_READER;
import static org.occurrent.rewrite.InMemorySubscriptionModelStubs.IN_MEMORY_SUBSCRIPTION_MODEL;
import static org.occurrent.rewrite.InMemorySubscriptionModelStubs.RETRY_STRATEGY;
import static org.openrewrite.java.Assertions.java;

/**
 * Every source here is a 0.34.0 caller meeting the {@link InMemorySubscriptionModelStubs} classpath. A call that passes
 * the library's default executor, and default queue if it passes one, is rewritten. Any other call is left alone.
 */
class MigrateInMemorySubscriptionModelConstructor_0_35Test implements RewriteTest {

    @Override
    public void defaults(RecipeSpec spec) {
        spec.recipe(new MigrateInMemorySubscriptionModelConstructor())
                .parser(JavaParser.fromJavaVersion().dependsOn(CLOUD_EVENT, RETRY_STRATEGY, DATA_FIELD_READER, IN_MEMORY_SUBSCRIPTION_MODEL))
                .typeValidationOptions(TypeValidation.builder().identifiers(false).build());
    }

    @Test
    void dropsTheDefaultExecutorAndItsImport() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.Executors;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy);
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(retryStrategy);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void dropsTheDefaultExecutorAndQueueAndTheirImports() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.Executors;
                        import java.util.concurrent.LinkedBlockingQueue;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy, LinkedBlockingQueue::new);
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(retryStrategy);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void keepsTheDataFieldReaderWhenDroppingTheDefaultExecutorAndQueue() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.filtermatching.DataFieldReader;
                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.Executors;
                        import java.util.concurrent.LinkedBlockingQueue;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy, DataFieldReader dataFieldReader) {
                                return new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy, LinkedBlockingQueue::new, dataFieldReader);
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.filtermatching.DataFieldReader;
                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy, DataFieldReader dataFieldReader) {
                                return new InMemorySubscriptionModel(retryStrategy, dataFieldReader);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void dropsTheDefaultExecutorFromAnAnonymousSubclass() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.Executors;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy r) {
                                return new InMemorySubscriptionModel(Executors.newCachedThreadPool(), r) { };
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy r) {
                                return new InMemorySubscriptionModel(r) { };
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAFixedThreadPoolUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.Executors;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(Executors.newFixedThreadPool(2), retryStrategy);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAnExecutorVariableUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.ExecutorService;

                        class Subscriptions {
                            InMemorySubscriptionModel build(ExecutorService executor, RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(executor, retryStrategy);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesACustomQueueUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        import java.util.concurrent.ArrayBlockingQueue;
                        import java.util.concurrent.Executors;

                        class Subscriptions {
                            InMemorySubscriptionModel build(RetryStrategy retryStrategy) {
                                return new InMemorySubscriptionModel(Executors.newCachedThreadPool(), retryStrategy, () -> new ArrayBlockingQueue<>(10));
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAlreadyMigratedCallsUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.filtermatching.DataFieldReader;
                        import org.occurrent.retry.RetryStrategy;
                        import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

                        class Subscriptions {
                            void build(RetryStrategy retryStrategy, DataFieldReader dataFieldReader) {
                                new InMemorySubscriptionModel();
                                new InMemorySubscriptionModel(retryStrategy);
                                new InMemorySubscriptionModel(dataFieldReader);
                            }
                        }
                        """
                )
        );
    }
}
