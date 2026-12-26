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

/**
 * The 0.34.0 shape of {@code InMemorySubscriptionModel}, with the constructors that take an {@code ExecutorService} and
 * a queue supplier, for the constructor migration tests. The source under test is a 0.34.0 caller. The models also need
 * {@link DcbMarkerVersionsStubs#CLOUD_EVENT} on the classpath.
 */
final class InMemorySubscriptionModelStubs {

    private InMemorySubscriptionModelStubs() {
    }

    static final String RETRY_STRATEGY = """
            package org.occurrent.retry;

            public interface RetryStrategy {
                static RetryStrategy none() {
                    return null;
                }
            }
            """;

    static final String DATA_FIELD_READER = """
            package org.occurrent.filtermatching;

            public interface DataFieldReader {
            }
            """;

    static final String IN_MEMORY_SUBSCRIPTION_MODEL = """
            package org.occurrent.subscription.inmemory;

            import io.cloudevents.CloudEvent;
            import org.occurrent.filtermatching.DataFieldReader;
            import org.occurrent.retry.RetryStrategy;

            import java.util.concurrent.BlockingQueue;
            import java.util.concurrent.ExecutorService;
            import java.util.function.Supplier;

            public class InMemorySubscriptionModel {
                public InMemorySubscriptionModel() {
                }

                public InMemorySubscriptionModel(RetryStrategy retryStrategy) {
                }

                public InMemorySubscriptionModel(DataFieldReader dataFieldReader) {
                }

                public InMemorySubscriptionModel(ExecutorService cloudEventDispatcher, RetryStrategy retryStrategy) {
                }

                public InMemorySubscriptionModel(ExecutorService cloudEventDispatcher, RetryStrategy retryStrategy,
                                                 Supplier<BlockingQueue<CloudEvent>> queueSupplier) {
                }

                public InMemorySubscriptionModel(ExecutorService cloudEventDispatcher, RetryStrategy retryStrategy,
                                                 Supplier<BlockingQueue<CloudEvent>> queueSupplier, DataFieldReader dataFieldReader) {
                }
            }
            """;
}
