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
 * The 0.35.0 shape of {@code DcbDecider}, a record whose second component is a {@code boundary} function returning a
 * {@code DecisionBoundary}, for the tests proving the constructor migration leaves 0.35.0 code alone. It shares the
 * {@code DcbDecider} class name with {@link DcbDeciderStubs#DCB_DECIDER}, so the two never meet on one classpath.
 */
final class DcbDecider_0_35Stubs {

    private DcbDecider_0_35Stubs() {
    }

    static final String DECISION_BOUNDARY = """
            package org.occurrent.dsl.dcb;

            public interface DecisionBoundary<E> {

                static <E> DecisionBoundary<E> forType(String type) {
                    return null;
                }
            }
            """;

    static final String DCB_DECIDER = """
            package org.occurrent.dsl.dcb;

            import org.occurrent.application.service.dcb.TagGenerator;
            import org.occurrent.dsl.decider.Decider;

            import java.util.function.Function;

            public record DcbDecider<C, S, E>(Decider<C, S, E> decider, Function<C, DecisionBoundary<E>> boundary, TagGenerator<E> tags) {
            }
            """;
}
