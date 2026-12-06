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

import static org.occurrent.rewrite.DcbDeciderStubs.DCB_CRITERIA;
import static org.occurrent.rewrite.DcbDeciderStubs.DECIDER;
import static org.occurrent.rewrite.DcbDeciderStubs.TAG_GENERATOR;
import static org.occurrent.rewrite.DcbDecider_0_35Stubs.DCB_DECIDER;
import static org.occurrent.rewrite.DcbDecider_0_35Stubs.DECISION_BOUNDARY;
import static org.openrewrite.java.Assertions.java;

/**
 * Every case here is 0.35.0 code, a {@code new DcbDecider<>(decider, boundary, tags)} whose second argument returns a
 * {@code DecisionBoundary}, meeting the {@link DcbDecider_0_35Stubs} classpath. The recipe must not touch it.
 */
class MigrateDcbDeciderConstructor_0_35Test implements RewriteTest {

    @Override
    public void defaults(RecipeSpec spec) {
        spec.recipe(new MigrateDcbDeciderConstructor())
                .parser(JavaParser.fromJavaVersion().dependsOn(DECIDER, TAG_GENERATOR, DCB_CRITERIA, DECISION_BOUNDARY, DCB_DECIDER))
                .typeValidationOptions(TypeValidation.builder().identifiers(false).build());
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsALambdaReturningADecisionBoundaryUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        class Deciders {
                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, c -> DecisionBoundary.<Object>forType("order"), tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsAFunctionVariableReturningADecisionBoundaryUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, Function<String, DecisionBoundary<Object>> boundary, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesARawConstructorCallWhoseBoundaryIsAFunctionReturningADecisionBoundaryUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            DcbDecider build(Decider<String, Integer, Object> decider, Function<String, DecisionBoundary<Object>> boundary, TagGenerator<Object> tags) {
                                return new DcbDecider(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsANonGenericClassImplementingAFunctionReturningADecisionBoundaryUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            static class Boundary implements Function<String, DecisionBoundary<Object>> {
                                public DecisionBoundary<Object> apply(String c) {
                                    return DecisionBoundary.<Object>forType("order");
                                }
                            }

                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, Boundary boundary, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsAnInterfaceExtendingAFunctionOverItsOwnTypeParameterUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            interface B<C> extends Function<C, DecisionBoundary<Object>> {
                            }

                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, B<String> boundary, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsAnInterfaceExtendingAFunctionOverBothItsTypeParametersUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            interface B<C, E> extends Function<C, DecisionBoundary<E>> {
                            }

                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, B<String, Object> boundary, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsAnInterfaceExtendingAFunctionOverBothItsTypeParametersAsInputAndOutputUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            interface BoundaryFn<C, R> extends Function<C, R> {
                            }

                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, BoundaryFn<String, DecisionBoundary<Object>> boundary, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallWhoseBoundaryIsAnInterfaceExtendingAFunctionOverItsOwnReturnTypeParameterUntouched() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.dcb.DecisionBoundary;
                        import org.occurrent.dsl.decider.Decider;

                        import java.util.function.Function;

                        class Deciders {
                            interface B<R> extends Function<String, R> {
                            }

                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, B<DecisionBoundary<Object>> boundary, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, boundary, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void stillRewritesAConstructorCallWhoseBoundaryIsAFunctionReturningDcbCriteria() {
        rewriteRun(
                spec -> spec.typeValidationOptions(TypeValidation.builder().identifiers(false).constructorInvocations(false).build()),
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.function.Function;

                        class Deciders {
                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, Function<String, DcbCriteria> criteria, TagGenerator<Object> tags) {
                                return new DcbDecider<>(decider, criteria, tags);
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.function.Function;

                        class Deciders {
                            DcbDecider<String, Integer, Object> build(Decider<String, Integer, Object> decider, Function<String, DcbCriteria> criteria, TagGenerator<Object> tags) {
                                return DcbDecider.from(decider, criteria, tags);
                            }
                        }
                        """
                )
        );
    }
}
