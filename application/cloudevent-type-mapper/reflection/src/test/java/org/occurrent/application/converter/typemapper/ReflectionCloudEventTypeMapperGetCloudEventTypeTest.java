/*
 *
 *  Copyright 2021 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.application.converter.typemapper;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReflectionCloudEventTypeMapperGetCloudEventTypeTest {

    private static final Class<?> MAPPED = org.occurrent.application.converter.typemapper.simplemapping.mapped.MappedEvent.class;
    private static final Class<?> SAME_NAMED_IN_OTHER_PACKAGE = org.occurrent.application.converter.typemapper.simplemapping.other.MappedEvent.class;
    private static final Class<?> ONLY_IN_OTHER_PACKAGE = org.occurrent.application.converter.typemapper.simplemapping.other.OnlyInOtherPackage.class;
    private static final Class<?> NESTED = org.occurrent.application.converter.typemapper.simplemapping.mapped.Outer.Inner.class;
    private static final Class<?> OTHER_INTERFACE = org.occurrent.application.converter.typemapper.simplemapping.other.OtherRoot.class;
    private static final Class<?> OTHER_ABSTRACT_CLASS = org.occurrent.application.converter.typemapper.simplemapping.other.OtherAbstractRoot.class;

    private static ReflectionCloudEventTypeMapper<Object> simpleMapperOfTheMappedPackage() {
        return ReflectionCloudEventTypeMapper.fromClassName(ClassName.simple(MAPPED));
    }

    @Nested
    class Simple_mapper {

        @Test
        void returns_the_simple_name_of_a_top_level_class_that_maps_back_to_itself() {
            assertThat(simpleMapperOfTheMappedPackage().getCloudEventType(MAPPED)).isEqualTo("MappedEvent");
        }

        @Test
        void returns_the_simple_name_when_created_from_a_class_and_the_event_class_is_in_its_package() {
            ReflectionCloudEventTypeMapper<org.occurrent.application.converter.typemapper.simplemapping.mapped.MappedEvent> mapper =
                    ReflectionCloudEventTypeMapper.simple(org.occurrent.application.converter.typemapper.simplemapping.mapped.MappedEvent.class);

            assertThat(mapper.getCloudEventType(org.occurrent.application.converter.typemapper.simplemapping.mapped.MappedEvent.class)).isEqualTo("MappedEvent");
        }

        @Test
        void returns_the_simple_name_of_an_interface_in_another_package_without_checking_it() {
            assertThat(simpleMapperOfTheMappedPackage().getCloudEventType(OTHER_INTERFACE)).isEqualTo("OtherRoot");
        }

        @Test
        void returns_the_simple_name_of_an_abstract_class_in_another_package_without_checking_it() {
            assertThat(simpleMapperOfTheMappedPackage().getCloudEventType(OTHER_ABSTRACT_CLASS)).isEqualTo("OtherAbstractRoot");
        }

        @Test
        void refuses_a_class_in_another_package_and_names_the_class_the_type_the_class_it_maps_back_to_and_the_way_out() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            assertThatThrownBy(() -> mapper.getCloudEventType(SAME_NAMED_IN_OTHER_PACKAGE))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + SAME_NAMED_IN_OTHER_PACKAGE.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to " + MAPPED.getName())
                    .hasMessageContaining("ReflectionCloudEventTypeMapper.qualified()");
        }

        @Test
        void refuses_a_class_in_another_package_that_has_no_same_named_counterpart_and_keeps_the_failed_lookup_as_the_cause() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            assertThatThrownBy(() -> mapper.getCloudEventType(ONLY_IN_OTHER_PACKAGE))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + ONLY_IN_OTHER_PACKAGE.getName() + " the CloudEvent type \"OnlyInOtherPackage\"")
                    .hasMessageContaining("maps back to no class")
                    .hasMessageContaining("ReflectionCloudEventTypeMapper.qualified()")
                    .hasCauseInstanceOf(RuntimeException.class);
        }

        @Test
        void refuses_a_nested_class_in_the_mapped_package() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            assertThatThrownBy(() -> mapper.getCloudEventType(NESTED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + NESTED.getName() + " the CloudEvent type \"Inner\"")
                    .hasMessageContaining("maps back to no class")
                    .hasMessageContaining("ReflectionCloudEventTypeMapper.qualified()")
                    .hasCauseInstanceOf(RuntimeException.class);
        }

        @Test
        void refuses_again_on_every_call_for_a_class_it_refused() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            assertThatThrownBy(() -> mapper.getCloudEventType(SAME_NAMED_IN_OTHER_PACKAGE)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> mapper.getCloudEventType(SAME_NAMED_IN_OTHER_PACKAGE)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    class Simple_mapper_with_a_function {

        @Test
        void returns_the_simple_name_when_the_function_returns_the_class_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> MAPPED);

            assertThat(mapper.getCloudEventType(MAPPED)).isEqualTo("MappedEvent");
        }

        @Test
        void refuses_a_class_when_the_function_returns_another_class_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> SAME_NAMED_IN_OTHER_PACKAGE);

            assertThatThrownBy(() -> mapper.getCloudEventType(MAPPED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to " + SAME_NAMED_IN_OTHER_PACKAGE.getName())
                    .hasMessageContaining("ReflectionCloudEventTypeMapper.qualified()");
        }

        @Test
        void refuses_a_class_when_the_function_returns_null() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> null);

            assertThatThrownBy(() -> mapper.getCloudEventType(MAPPED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to no class");
        }

        @Test
        void refuses_a_class_when_the_function_throws_and_keeps_what_it_threw_as_the_cause() {
            IllegalStateException thrownByFunction = new IllegalStateException("no class for " + MAPPED.getSimpleName());
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> {
                throw thrownByFunction;
            });

            assertThatThrownBy(() -> mapper.getCloudEventType(MAPPED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("maps back to no class")
                    .hasCause(thrownByFunction);
        }
    }

    @Nested
    class Qualified_mapper {

        @Test
        void returns_the_fully_qualified_name_of_every_class_a_simple_mapper_refuses_or_skips_the_check_for() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.qualified();

            for (Class<?> type : new Class<?>[]{MAPPED, SAME_NAMED_IN_OTHER_PACKAGE, ONLY_IN_OTHER_PACKAGE, NESTED, OTHER_INTERFACE, OTHER_ABSTRACT_CLASS}) {
                assertThat(mapper.getCloudEventType(type)).as("[CloudEvent type of %s]", type.getName()).isEqualTo(type.getName());
            }
        }
    }
}
