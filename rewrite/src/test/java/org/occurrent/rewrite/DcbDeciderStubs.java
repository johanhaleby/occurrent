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
 * The 0.34.0 shape of {@code DcbDecider}, a record whose second component is a {@code criteria} function returning a
 * {@code DcbCriteria}, for the constructor migration tests. The source under test is a 0.34.0 caller's
 * {@code new DcbDecider<>(...)}, and {@code from} is on the stub because the rewritten call has to resolve against it.
 * {@link #OTHER_DCB_DECIDER} is an unrelated class with the same simple name, which the recipe must leave alone.
 */
final class DcbDeciderStubs {

    private DcbDeciderStubs() {
    }

    static final String DECIDER = """
            package org.occurrent.dsl.decider;

            public interface Decider<C, S, E> {
            }
            """;

    static final String TAG_GENERATOR = """
            package org.occurrent.application.service.dcb;

            public interface TagGenerator<E> {
            }
            """;

    static final String DCB_CRITERIA = """
            package org.occurrent.eventstore.api.dcb;

            public interface DcbCriteria {
            }
            """;

    static final String DCB_DECIDER = """
            package org.occurrent.dsl.dcb;

            import org.occurrent.application.service.dcb.TagGenerator;
            import org.occurrent.dsl.decider.Decider;
            import org.occurrent.eventstore.api.dcb.DcbCriteria;

            import java.util.function.Function;

            public record DcbDecider<C, S, E>(Decider<C, S, E> decider, Function<C, DcbCriteria> criteria, TagGenerator<E> tags) {

                public static <C, S, E> DcbDecider<C, S, E> from(Decider<C, S, E> decider, Function<C, DcbCriteria> criteria, TagGenerator<E> tags) {
                    return new DcbDecider<>(decider, criteria, tags);
                }
            }
            """;

    static final String OTHER_DCB_DECIDER = """
            package com.other;

            public record DcbDecider<C, S, E>(Object decider, Object criteria, Object tags) {
            }
            """;
}
