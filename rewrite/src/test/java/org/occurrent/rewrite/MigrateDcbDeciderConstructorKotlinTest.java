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
import org.openrewrite.test.RecipeSpec;
import org.openrewrite.test.RewriteTest;
import org.openrewrite.test.TypeValidation;

import static org.openrewrite.kotlin.Assertions.kotlin;

/**
 * Proves the constructor migration is Java only. rewrite-kotlin builds a Kotlin call out of the same J nodes the Java
 * LST uses, so a type check alone would match one, and the template this recipe inserts is Java syntax. A Kotlin
 * caller does the edit by hand, see doc/migration/upgrading-to-0.35.0.md.
 */
class MigrateDcbDeciderConstructorKotlinTest implements RewriteTest {

    @Override
    public void defaults(RecipeSpec spec) {
        spec.recipe(new MigrateDcbDeciderConstructor())
                .typeValidationOptions(TypeValidation.builder().identifiers(false).methodInvocations(false).build());
    }

    @Test
    void leavesAKotlinCallerOfTheCanonicalConstructorUntouched() {
        rewriteRun(
                kotlin(
                        """
                        package org.occurrent.dsl.decider

                        interface Decider<C, S, E>
                        """
                ),
                kotlin(
                        """
                        package org.occurrent.application.service.dcb

                        interface TagGenerator<E>
                        """
                ),
                kotlin(
                        """
                        package org.occurrent.eventstore.api.dcb

                        interface DcbCriteria
                        """
                ),
                kotlin(
                        """
                        package org.occurrent.dsl.dcb

                        import org.occurrent.application.service.dcb.TagGenerator
                        import org.occurrent.dsl.decider.Decider
                        import org.occurrent.eventstore.api.dcb.DcbCriteria

                        data class DcbDecider<C, S, E>(val decider: Decider<C, S, E>, val criteria: (C) -> DcbCriteria, val tags: TagGenerator<E>)
                        """
                ),
                kotlin(
                        """
                        package com.example

                        import org.occurrent.application.service.dcb.TagGenerator
                        import org.occurrent.dsl.dcb.DcbDecider
                        import org.occurrent.dsl.decider.Decider
                        import org.occurrent.eventstore.api.dcb.DcbCriteria

                        fun build(decider: Decider<String, Int, Any>, criteria: (String) -> DcbCriteria, tags: TagGenerator<Any>): DcbDecider<String, Int, Any> {
                            return DcbDecider(decider, criteria, tags)
                        }
                        """
                )
        );
    }
}
