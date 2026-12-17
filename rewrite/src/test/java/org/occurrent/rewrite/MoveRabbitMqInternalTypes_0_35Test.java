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

import static org.openrewrite.java.Assertions.java;

class MoveRabbitMqInternalTypes_0_35Test implements RewriteTest {

    private static final String DELIVERY_WORKER = """
            package org.occurrent.broker.rabbitmq.blocking;

            public class RabbitMqDeliveryWorker {
            }
            """;

    private static final String DELIVERY_FAILURE_ACTION = """
            package org.occurrent.broker.rabbitmq.blocking;

            public interface RabbitMqDeliveryFailureAction {
            }
            """;

    @Override
    public void defaults(RecipeSpec spec) {
        spec.recipeFromResource("/META-INF/rewrite/rabbitmq-internal-0_35.yml", "org.occurrent.MoveRabbitMqInternalTypes_0_35")
                .parser(JavaParser.fromJavaVersion().dependsOn(DELIVERY_WORKER, DELIVERY_FAILURE_ACTION));
    }

    @Test
    void movesAnImportOfEachMovedTypeToTheInternalPackage() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryFailureAction;
                        import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker;

                        class Foo {
                            RabbitMqDeliveryWorker worker;
                            RabbitMqDeliveryFailureAction action;
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
                        import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;

                        class Foo {
                            RabbitMqDeliveryWorker worker;
                            RabbitMqDeliveryFailureAction action;
                        }
                        """
                )
        );
    }

    @Test
    void movesAFullyQualifiedReferenceToTheInternalPackage() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        class Foo {
                            org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker worker;
                            org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryFailureAction action;
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
                        import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;

                        class Foo {
                            RabbitMqDeliveryWorker worker;
                            RabbitMqDeliveryFailureAction action;
                        }
                        """
                )
        );
    }

    @Test
    void leavesAnUnrelatedTypeWithTheSameSimpleNameInAnotherPackageAlone() {
        rewriteRun(
                java(
                        """
                        package com.other;

                        public class RabbitMqDeliveryWorker {
                        }
                        """
                ),
                java(
                        """
                        package com.example;

                        import com.other.RabbitMqDeliveryWorker;

                        class Foo {
                            RabbitMqDeliveryWorker worker;
                            com.other.RabbitMqDeliveryWorker qualified;
                        }
                        """
                )
        );
    }
}
