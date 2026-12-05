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
import static org.occurrent.rewrite.DcbDeciderStubs.DCB_DECIDER;
import static org.occurrent.rewrite.DcbDeciderStubs.DECIDER;
import static org.occurrent.rewrite.DcbDeciderStubs.OTHER_DCB_DECIDER;
import static org.occurrent.rewrite.DcbDeciderStubs.TAG_GENERATOR;
import static org.openrewrite.java.Assertions.java;

/**
 * Every case here is a 0.34.0 caller's {@code new DcbDecider<>(decider, criteria, tags)} meeting the
 * {@link DcbDeciderStubs} classpath, where the second component is a {@code criteria} function returning a
 * {@code DcbCriteria}.
 * <p>
 * Identifier type validation is off for the same reason as in {@link MigrateDcbMarkerVersionsRecordPatternTest}.
 */
class MigrateDcbDeciderConstructorTest implements RewriteTest {

    @Override
    public void defaults(RecipeSpec spec) {
        spec.recipe(new MigrateDcbDeciderConstructor())
                .parser(JavaParser.fromJavaVersion().dependsOn(DECIDER, TAG_GENERATOR, DCB_CRITERIA, DCB_DECIDER, OTHER_DCB_DECIDER))
                .typeValidationOptions(TypeValidation.builder().identifiers(false).build());
    }

    @Test
    void replacesAConstructorCallWithADiamondWithFrom() {
        rewriteRun(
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

    @Test
    void movesExplicitTypeArgumentsToTheFromCall() {
        rewriteRun(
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
                                return new DcbDecider<String, Integer, Object>(decider, criteria, tags);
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
                                return DcbDecider.<String, Integer, Object>from(decider, criteria, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void replacesAConstructorCallOfTheRawType() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.function.Function;

                        class Deciders {
                            @SuppressWarnings({"rawtypes", "unchecked"})
                            DcbDecider build(Decider decider, Function criteria, TagGenerator tags) {
                                return new DcbDecider(decider, criteria, tags);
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
                            @SuppressWarnings({"rawtypes", "unchecked"})
                            DcbDecider build(Decider decider, Function criteria, TagGenerator tags) {
                                return DcbDecider.from(decider, criteria, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void replacesAFullyQualifiedConstructorCall() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.function.Function;

                        class Deciders {
                            Object build(Decider<String, Integer, Object> decider, Function<String, DcbCriteria> criteria, TagGenerator<Object> tags) {
                                return new org.occurrent.dsl.dcb.DcbDecider<>(decider, criteria, tags);
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.function.Function;

                        class Deciders {
                            Object build(Decider<String, Integer, Object> decider, Function<String, DcbCriteria> criteria, TagGenerator<Object> tags) {
                                return org.occurrent.dsl.dcb.DcbDecider.from(decider, criteria, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void replacesAConstructorCallPassedAsAnArgumentToAnotherCall() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.List;
                        import java.util.function.Function;

                        class Deciders {
                            List<DcbDecider<String, Integer, Object>> build(Decider<String, Integer, Object> decider, Function<String, DcbCriteria> criteria, TagGenerator<Object> tags) {
                                return List.of(new DcbDecider<>(decider, criteria, tags));
                            }
                        }
                        """,
                        """
                        package com.example;

                        import org.occurrent.application.service.dcb.TagGenerator;
                        import org.occurrent.dsl.dcb.DcbDecider;
                        import org.occurrent.dsl.decider.Decider;
                        import org.occurrent.eventstore.api.dcb.DcbCriteria;

                        import java.util.List;
                        import java.util.function.Function;

                        class Deciders {
                            List<DcbDecider<String, Integer, Object>> build(Decider<String, Integer, Object> decider, Function<String, DcbCriteria> criteria, TagGenerator<Object> tags) {
                                return List.of(DcbDecider.from(decider, criteria, tags));
                            }
                        }
                        """
                )
        );
    }

    @Test
    void aSecondRunLeavesAnAlreadyMigratedCallUnchanged() {
        rewriteRun(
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
                                return DcbDecider.from(decider, criteria, tags);
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesARecordPatternUnchanged() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import org.occurrent.dsl.dcb.DcbDecider;

                        class Deciders {
                            Object describe(Object value) {
                                if (value instanceof DcbDecider<?, ?, ?>(var decider, var criteria, var tags)) {
                                    return criteria;
                                }
                                return null;
                            }
                        }
                        """
                )
        );
    }

    @Test
    void leavesAConstructorCallOfAnotherClassNamedDcbDeciderUnchanged() {
        rewriteRun(
                java(
                        """
                        package com.example;

                        import com.other.DcbDecider;

                        class Deciders {
                            DcbDecider<String, Integer, Object> build(Object decider, Object criteria, Object tags) {
                                return new DcbDecider<>(decider, criteria, tags);
                            }
                        }
                        """
                )
        );
    }
}
