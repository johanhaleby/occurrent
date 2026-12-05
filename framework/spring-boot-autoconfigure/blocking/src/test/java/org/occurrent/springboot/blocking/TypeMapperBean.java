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

package org.occurrent.springboot.blocking;

import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Makes a mocked {@link ApplicationContext} answer the {@link CloudEventTypeMapper} bean the registrar looks up, the
 * given mapper or none when it is null.
 */
final class TypeMapperBean {

    private TypeMapperBean() {
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static ApplicationContext on(ApplicationContext applicationContext, @Nullable CloudEventTypeMapper<?> typeMapper) {
        ObjectProvider<CloudEventTypeMapper> provider = mock(ObjectProvider.class);
        when(provider.getIfUnique()).thenReturn(typeMapper);
        when(applicationContext.getBeanProvider(CloudEventTypeMapper.class)).thenReturn(provider);
        return applicationContext;
    }
}
