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
import org.occurrent.application.converter.typemapper.simplemapping.mapped.StaticInitializationRecorder;
import org.occurrent.application.converter.typemapper.simplemapping.mapped.StaticInitializationRecordingEvent;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Array;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReflectionCloudEventTypeMapperGetCloudEventTypeTest {

    private static final Class<?> MAPPED = org.occurrent.application.converter.typemapper.simplemapping.mapped.MappedEvent.class;
    private static final Class<?> SAME_NAMED_IN_OTHER_PACKAGE = org.occurrent.application.converter.typemapper.simplemapping.other.MappedEvent.class;
    private static final Class<?> ONLY_IN_OTHER_PACKAGE = org.occurrent.application.converter.typemapper.simplemapping.other.OnlyInOtherPackage.class;
    private static final Class<?> NESTED = org.occurrent.application.converter.typemapper.simplemapping.mapped.Outer.Inner.class;
    private static final Class<?> OTHER_INTERFACE = org.occurrent.application.converter.typemapper.simplemapping.other.OtherRoot.class;
    private static final Class<?> SEALED_ROOT = org.occurrent.application.converter.typemapper.simplemapping.mapped.SealedRoot.class;
    private static final Class<?> SEALED_LEAF = org.occurrent.application.converter.typemapper.simplemapping.mapped.SealedLeaf.class;
    private static final Class<?> OTHER_ABSTRACT_CLASS =org.occurrent.application.converter.typemapper.simplemapping.other.OtherAbstractRoot.class;

    private static final Class<?> CONCRETE_BASE = org.occurrent.application.converter.typemapper.simplemapping.mapped.ConcreteBase.class;
    private static final Class<?> EXTENDS_CONCRETE_BASE = org.occurrent.application.converter.typemapper.simplemapping.other.ConcreteBase.class;
    private static final Class<?> ABSTRACT_BASE = org.occurrent.application.converter.typemapper.simplemapping.mapped.AbstractBase.class;
    private static final Class<?> EXTENDS_ABSTRACT_BASE = org.occurrent.application.converter.typemapper.simplemapping.other.AbstractBase.class;
    private static final Class<?> EVENT_CONTRACT = org.occurrent.application.converter.typemapper.simplemapping.mapped.EventContract.class;
    private static final Class<?> IMPLEMENTS_EVENT_CONTRACT = org.occurrent.application.converter.typemapper.simplemapping.other.EventContract.class;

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
        void refuses_a_class_that_extends_a_concrete_class_of_the_same_simple_name_in_the_mapped_package_and_names_both() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.fromClassName(ClassName.simple(CONCRETE_BASE));

            assertThatThrownBy(() -> mapper.getCloudEventType(EXTENDS_CONCRETE_BASE))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + EXTENDS_CONCRETE_BASE.getName() + " the CloudEvent type \"ConcreteBase\"")
                    .hasMessageContaining("maps back to " + CONCRETE_BASE.getName())
                    .hasMessageContaining("ReflectionCloudEventTypeMapper.qualified()");
        }

        @Test
        void refuses_a_class_that_extends_a_concrete_class_of_the_same_simple_name_in_a_package_given_by_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.fromClassName(ClassName.simple(CONCRETE_BASE.getPackageName()));

            assertThatThrownBy(() -> mapper.getCloudEventType(EXTENDS_CONCRETE_BASE))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + EXTENDS_CONCRETE_BASE.getName() + " the CloudEvent type \"ConcreteBase\"")
                    .hasMessageContaining("maps back to " + CONCRETE_BASE.getName());
        }

        @Test
        void returns_the_simple_name_of_a_class_that_extends_an_abstract_class_of_the_same_simple_name_in_the_mapped_package() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.fromClassName(ClassName.simple(ABSTRACT_BASE));

            assertThat(mapper.getCloudEventType(EXTENDS_ABSTRACT_BASE)).isEqualTo("AbstractBase");
        }

        @Test
        void returns_the_simple_name_of_a_class_that_implements_an_interface_of_the_same_simple_name_in_the_mapped_package() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.fromClassName(ClassName.simple(EVENT_CONTRACT));

            assertThat(mapper.getCloudEventType(IMPLEMENTS_EVENT_CONTRACT)).isEqualTo("EventContract");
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
        void returns_the_simple_name_when_the_function_returns_a_sealed_root_of_the_class_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> SEALED_ROOT);

            AtomicReference<String> cloudEventType = new AtomicReference<>();
            Throwable refusal = catchThrowable(() -> cloudEventType.set(mapper.getCloudEventType(SEALED_LEAF)));

            assertThat(refusal).as("[the round-trip check's refusal]").isNull();
            assertThat(cloudEventType).hasValue("SealedLeaf");
        }

        @Test
        void refuses_a_class_when_the_function_returns_a_concrete_superclass_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> CONCRETE_BASE);

            assertThatThrownBy(() -> mapper.getCloudEventType(EXTENDS_CONCRETE_BASE))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + EXTENDS_CONCRETE_BASE.getName() + " the CloudEvent type \"ConcreteBase\"")
                    .hasMessageContaining("maps back to " + CONCRETE_BASE.getName());
        }

        @Test
        void refuses_a_class_when_the_function_returns_Object_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> Object.class);

            assertThatThrownBy(() -> mapper.getCloudEventType(MAPPED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to " + Object.class.getName());
        }

        @Test
        void returns_the_simple_name_when_the_function_returns_an_abstract_root_of_the_class_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> ABSTRACT_BASE);

            assertThat(mapper.getCloudEventType(EXTENDS_ABSTRACT_BASE)).isEqualTo("AbstractBase");
        }

        @Test
        void refuses_a_class_when_the_function_returns_an_unrelated_interface_for_its_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> OTHER_INTERFACE);

            assertThatThrownBy(() -> mapper.getCloudEventType(MAPPED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to " + OTHER_INTERFACE.getName())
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

        @Test
        void refuses_a_class_on_a_later_call_when_the_function_has_stopped_returning_the_class_for_its_simple_name() {
            AtomicReference<Class<?>> answer = new AtomicReference<>(MAPPED);
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> answer.get());

            assertThat(mapper.getCloudEventType(MAPPED)).isEqualTo("MappedEvent");

            answer.set(SAME_NAMED_IN_OTHER_PACKAGE);

            assertThatThrownBy(() -> mapper.getCloudEventType(MAPPED))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to " + SAME_NAMED_IN_OTHER_PACKAGE.getName());
        }
    }

    @Nested
    class Array_events {

        @Test
        void a_simple_mapper_refuses_an_array_of_a_mapped_class_because_its_name_maps_back_to_no_class() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();
            Object event = Array.newInstance(MAPPED, 0);

            assertThatThrownBy(() -> mapper.getCloudEventType(event))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.arrayType().getName() + " the CloudEvent type \"MappedEvent[]\"")
                    .hasMessageContaining("maps back to no class");
        }

        @Test
        void a_simple_mapper_refuses_an_array_of_a_class_outside_the_mapped_package_because_its_name_maps_back_to_no_class() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();
            Object event = new String[0];

            assertThatThrownBy(() -> mapper.getCloudEventType(event))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("the CloudEvent type \"String[]\"")
                    .hasMessageContaining("maps back to no class");
        }

        @Test
        void a_simple_mapper_with_a_function_returns_the_simple_name_of_an_array_class_the_function_returns_for_it() {
            Class<?> arrayType = MAPPED.arrayType();
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> name.equals("MappedEvent[]") ? arrayType : null);
            Object event = Array.newInstance(MAPPED, 0);

            assertThat(mapper.getCloudEventType(event)).isEqualTo("MappedEvent[]");
        }
    }

    @Nested
    class Static_initialization {

        @Test
        void a_simple_mapper_of_a_package_does_not_initialize_the_event_class_it_gives_a_simple_name() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            String cloudEventType = mapper.getCloudEventType(StaticInitializationRecordingEvent.class);

            assertThat(cloudEventType).isEqualTo("StaticInitializationRecordingEvent");
            assertThat(StaticInitializationRecorder.INITIALIZED).isFalse();
        }
    }

    @Nested
    class Another_class_loader {

        // Stands in for the restart class loader of Spring Boot DevTools, which loads the application's classes
        // child-first while the parent loads the library
        private final Class<?> childCopyOfMapped = new ChildFirstClassLoader(MAPPED.getClassLoader(), MAPPED.getName()).loadChildCopy();

        @Test
        void the_child_copy_is_a_different_class_with_the_same_name_as_the_mapped_class() {
            assertThat(childCopyOfMapped).isNotSameAs(MAPPED);
            assertThat(childCopyOfMapped.getName()).isEqualTo(MAPPED.getName());
            assertThat(childCopyOfMapped.getClassLoader()).isNotSameAs(MAPPED.getClassLoader());
        }

        @Test
        void a_simple_mapper_of_a_package_maps_the_simple_name_back_to_the_parent_copy_not_the_child_copy() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            assertThat(mapper.<Object>getDomainEventType(childCopyOfMapped.getSimpleName())).isSameAs(MAPPED);
        }

        @Test
        void a_simple_mapper_of_a_package_refuses_the_child_copy_because_its_name_maps_back_to_the_parent_copy() {
            ReflectionCloudEventTypeMapper<Object> mapper = simpleMapperOfTheMappedPackage();

            assertThatThrownBy(() -> mapper.getCloudEventType(childCopyOfMapped))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot give " + MAPPED.getName() + " the CloudEvent type \"MappedEvent\"")
                    .hasMessageContaining("maps back to " + MAPPED.getName() + " from another class loader");
        }

        @Test
        void a_simple_mapper_with_a_function_returns_the_simple_name_of_the_child_copy_when_the_function_returns_it() {
            ReflectionCloudEventTypeMapper<Object> mapper = ReflectionCloudEventTypeMapper.simple(name -> childCopyOfMapped);

            assertThat(mapper.getCloudEventType(childCopyOfMapped)).isEqualTo("MappedEvent");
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

    // Defines one class from its own bytes and delegates every other name to the parent
    private static final class ChildFirstClassLoader extends ClassLoader {
        private final String childFirstClassName;

        ChildFirstClassLoader(ClassLoader parent, String childFirstClassName) {
            super(parent);
            this.childFirstClassName = childFirstClassName;
        }

        Class<?> loadChildCopy() {
            try {
                return loadClass(childFirstClassName);
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.equals(childFirstClassName)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    byte[] bytes = bytesOfClassFile(name);
                    loaded = defineClass(name, bytes, 0, bytes.length);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }

        private byte[] bytesOfClassFile(String name) throws ClassNotFoundException {
            try (InputStream classFile = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                if (classFile == null) {
                    throw new ClassNotFoundException(name);
                }
                return classFile.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
