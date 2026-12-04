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

import org.jspecify.annotations.Nullable;

import java.lang.reflect.Modifier;
import java.util.Objects;
import java.util.function.Function;

/**
 * A reflection-based {@link CloudEventTypeMapper} that uses either the qualified or simple name of a domain event class
 * as cloud event type.
 * <p>
 * A simple mapper gives a concrete event class its simple name only when {@link #getDomainEventType} maps that name
 * back to the class itself or to a superclass or interface of it other than {@code Object}. A {@code simple(Function)}
 * function may return a sealed interface, an abstract class or a concrete base class for every name of its hierarchy,
 * for instance when the converter reads the concrete class from the payload. A concrete base reads back as the subtype
 * only with a polymorphic decoder, such as Jackson with {@code @JsonTypeInfo}. A plain decoder reads it as the base.
 * For any other concrete class {@link #getCloudEventType} throws an {@link IllegalArgumentException}, because an event
 * written under that name would be read back as another class, or as none. That covers a class whose name maps back to
 * {@code Object}, a class in another package than the one the mapper maps back to, a nested, local or anonymous class,
 * a class in the unnamed package, the same class loaded by another class loader, and a class whose simple name the
 * {@code simple(Function)} function maps to an unrelated class.
 * {@link #getCloudEventType} makes the check on every call. The function must keep returning the same class for a type
 * name for as long as events written under that name are stored, because a read asks it again for every event, and an
 * answer that changes makes those events decode as the other class or fail. When the lookup itself fails, that failure
 * is the cause. An interface or an abstract class gets its simple name without the check, since no event is written
 * under its type.
 * Use {@link #qualified()} when the event classes are not all top-level classes in one package.
 *
 * @param <T> The base-type of your domain events
 */
public class ReflectionCloudEventTypeMapper<T> implements CloudEventTypeMapper<T> {
    private final ClassName className;

    public ReflectionCloudEventTypeMapper(ClassName className) {
        Objects.requireNonNull(className, ClassName.class.getSimpleName() + " cannot be null");
        this.className = className;
    }

    /**
     * {@inheritDoc}
     *
     * <p>
     * A simple mapper reads a name back as the class the lookup returns. When that is a superclass or interface of
     * {@code type}, the event is read back as {@code type} only by a polymorphic decoder, and a plain decoder reads it
     * as that superclass or interface.
     *
     * @throws IllegalArgumentException when this is a simple mapper and {@code type} is a concrete class whose simple
     *                                  name maps back to neither {@code type} nor a superclass or interface of it other
     *                                  than {@code Object}
     */
    @Override
    public String getCloudEventType(Class<? extends T> type) {
        return switch (className) {
            case ClassName.Simple<?> ignored -> isWrittenUnderItsOwnType(type) ? simpleNameThatMapsBack(type) : type.getSimpleName();
            case ClassName.Qualified ignored -> type.getName();
        };
    }

    @SuppressWarnings("unchecked")
    @Override
    public <E extends T> Class<E> getDomainEventType(String cloudEventType) {
        return switch (className) {
            case ClassName.Simple<?> simple -> (Class<E>) simple.domainEventTypeFromCloudEventType().apply(cloudEventType);
            case ClassName.Qualified ignored -> {
                try {
                    yield (Class<E>) Class.forName(cloudEventType);
                } catch (ClassNotFoundException e) {
                    throw new RuntimeException(e);
                }
            }
        };
    }

    // An event's class is never an interface or abstract, so no event is written under the type of one. An array class
    // reports itself abstract, and an array can be an event, so it is checked
    private static boolean isWrittenUnderItsOwnType(Class<?> type) {
        return type.isArray() || (!type.isInterface() && !Modifier.isAbstract(type.getModifiers()));
    }

    private String simpleNameThatMapsBack(Class<?> type) {
        String cloudEventType = type.getSimpleName();
        Class<?> mapsBackTo;
        try {
            mapsBackTo = getDomainEventType(cloudEventType);
        } catch (RuntimeException | LinkageError e) {
            throw cannotMapBack(type, cloudEventType, null, e);
        }
        // A polymorphic decoder can read a supertype back as the subtype it picks from the payload, so any supertype is
        // accepted. Object is not, since the lookup then names no event class at all
        boolean readsBackAsType = mapsBackTo == type || (mapsBackTo != null && mapsBackTo != Object.class && mapsBackTo.isAssignableFrom(type));
        if (!readsBackAsType) {
            throw cannotMapBack(type, cloudEventType, mapsBackTo, null);
        }
        return cloudEventType;
    }

    private static IllegalArgumentException cannotMapBack(Class<?> type, String cloudEventType, @Nullable Class<?> mapsBackTo, @Nullable Throwable cause) {
        final String readBack;
        if (mapsBackTo == null) {
            readBack = "maps back to no class, so an event written under it could not be read";
        } else {
            String other = mapsBackTo.getName().equals(type.getName()) ? mapsBackTo.getName() + " from another class loader" : mapsBackTo.getName();
            readBack = "maps back to " + other + ", so an event written under it would be read as " + other;
        }
        return new IllegalArgumentException(("ReflectionCloudEventTypeMapper cannot give %s the CloudEvent type \"%s\", because \"%s\" %s. "
                + "A simple mapper maps a simple name back to a top-level class in one package. "
                + "Use ReflectionCloudEventTypeMapper.qualified(), keep every event class as a top-level class in that one package, "
                + "or with simple(Function) return %s, or a superclass or interface of it other than Object, for \"%s\".")
                .formatted(type.getName(), cloudEventType, cloudEventType, readBack, type.getName(), cloudEventType), cause);
    }

    /**
     * Create an instance of {@link ReflectionCloudEventTypeMapper} that uses the simple name of a class as cloud event type.
     * <p>
     * When getting the domain event type from the cloud event, the {@link ReflectionCloudEventTypeMapper} will prepend the {@code packageName} from the supplied {@code domainEventType}.
     * So every event class must be a top-level class in that package, or implement or extend an interface or class of
     * the same simple name there. {@link #getCloudEventType} throws an {@link IllegalArgumentException} for a
     * concrete class that does neither, as the class documentation describes. A concrete base class reads back as the
     * subtype only with a polymorphic decoder, and a plain decoder reads it as the base.
     *
     * @return An instance of {@link ReflectionCloudEventTypeMapper} that uses the simple name of a class as cloud event type
     */
    public static <T> ReflectionCloudEventTypeMapper<T> simple(Class<T> domainEventType) {
        return new ReflectionCloudEventTypeMapper<>(ClassName.simple(domainEventType));
    }

    /**
     * Create an instance of {@link ReflectionCloudEventTypeMapper} that uses the simple name of a class as cloud event type.
     * <p>
     * When getting the domain event type from the cloud event, the {@link ReflectionCloudEventTypeMapper} calls
     * {@code packageNameFromCloudEventType} with the simple name. {@link #getCloudEventType} throws an
     * {@link IllegalArgumentException} for a concrete class whose simple name the function maps to neither that class
     * nor a superclass or interface of it other than {@code Object}, which includes an unrelated class and a function
     * that returns {@code null} or throws, as the class documentation describes. A concrete base class reads back as
     * the subtype only with a polymorphic decoder, and a plain decoder reads it as the base.
     * <p>
     * The function must keep returning the same class for a type name for as long as events written under that name
     * are stored. The mapper keeps no record of the types it wrote and a read asks the function again for every event,
     * so an answer that changes makes those events decode as the other class or fail.
     *
     * @return An instance of {@link ReflectionCloudEventTypeMapper} that uses the simple name of a class as cloud event type
     */
    public static <T> ReflectionCloudEventTypeMapper<T> simple(Function<String, Class<? extends T>> packageNameFromCloudEventType) {
        return new ReflectionCloudEventTypeMapper<>(ClassName.simple(packageNameFromCloudEventType));
    }

    /**
     * @return An instance of {@link ReflectionCloudEventTypeMapper} that uses the fully qualified name of a class as cloud event type
     */
    public static <T> ReflectionCloudEventTypeMapper<T> qualified() {
        return new ReflectionCloudEventTypeMapper<>(ClassName.qualified());
    }

    /**
     * @return An instance of {@link ReflectionCloudEventTypeMapper} that uses the supplied configuration from {@link ClassName}.
     */
    public static <T> ReflectionCloudEventTypeMapper<T> fromClassName(ClassName className) {
        return new ReflectionCloudEventTypeMapper<>(className);
    }
}
