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

import java.util.Objects;
import java.util.function.Function;

/**
 * The different class name options available for the {@link ReflectionCloudEventTypeMapper}.
 */
public sealed interface ClassName {

    record Simple<T>(Function<String, Class<? extends T>> domainEventTypeFromCloudEventType) implements ClassName {
        public Simple {
            Objects.requireNonNull(domainEventTypeFromCloudEventType, "packageNameFromCloudEventType cannot be null");
        }
    }


    record Qualified() implements ClassName {
    }

    /**
     * Use the simple name of a class to represent the cloud event type.
     * When getting the domain event type from the cloud event, prepend the {@code packageName}.
     * {@link ReflectionCloudEventTypeMapper#getCloudEventType} refuses a concrete event class that is not a top-level
     * class in that package, unless it implements or extends an interface or abstract class of that simple name there.
     */
    static <T> Simple<T> simple(String packageName) {
        String packageNameBeforeDots = packageName == null ? "" : packageName.trim();
        final String packageNameToUse;
        if (packageNameBeforeDots.endsWith(".")) {
            packageNameToUse = packageNameBeforeDots;
        } else {
            packageNameToUse = packageNameBeforeDots + ".";
        }

        return simple(simpleName -> {
            try {
                //noinspection unchecked
                // Not initialized, since getCloudEventType looks the name up when a filter is derived from the class
                return (Class<T>) Class.forName(packageNameToUse + simpleName, false, ClassName.class.getClassLoader());
            } catch (ClassNotFoundException e) {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * Use the simple name of a class to represent the cloud event type.
     * <p>
     * When getting the domain event type from the cloud event, prepend the {@code packageName} from the supplied {@code domainEventType}.
     * {@link ReflectionCloudEventTypeMapper#getCloudEventType} refuses a concrete event class that is not a top-level
     * class in that package, unless it implements or extends an interface or abstract class of that simple name there.
     */
    static <T> Simple<T> simple(Class<?> domainEventType) {
        Objects.requireNonNull(domainEventType, "domainEventType cannot be null");
        return simple(domainEventType.getPackage());
    }

    /**
     * Use the name of a package to represent the cloud event type.
     * <p>
     * When getting the domain event type from the cloud event, prepend the {@code packageName} from the supplied {@code domainEventPackage}.
     * {@link ReflectionCloudEventTypeMapper#getCloudEventType} refuses a concrete event class that is not a top-level
     * class in that package, unless it implements or extends an interface or abstract class of that simple name there.
     */
    static <T> Simple<T> simple(Package domainEventPackage) {
        Objects.requireNonNull(domainEventPackage, "domainEventPackage cannot be null");
        return simple(domainEventPackage.getName());
    }

    /**
     * Use the simple name of a class to represent the cloud event type and use the {@code packageNameFromCloudEventType} function
     * to reconstructs the domain event type from the simple class name of the domain event type.
     *
     * {@link ReflectionCloudEventTypeMapper#getCloudEventType} refuses a concrete event class whose simple name the
     * function maps to neither that class nor an interface or abstract class it implements or extends.
     *
     * @param packageNameFromCloudEventType A function that returns the fully-qualified domain event class name from the simple domain event class name (i.e. the cloud event type).
     */
    static <T> Simple<T> simple(Function<String, Class<? extends T>> packageNameFromCloudEventType) {
        return new Simple<>(packageNameFromCloudEventType);
    }

    /**
     * Use the (fully) qualified name of a class to represent the cloud event type.
     * This is not recommended in production systems.
     */
    static Qualified qualified() {
        return new Qualified();
    }
}