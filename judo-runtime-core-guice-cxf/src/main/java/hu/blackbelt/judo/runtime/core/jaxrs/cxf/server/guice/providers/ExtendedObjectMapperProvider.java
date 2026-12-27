package hu.blackbelt.judo.runtime.core.jaxrs.cxf.server.guice.providers;

/*-
 * #%L
 * CXF JAX-RS application manager
 * %%
 * Copyright (C) 2018 - 2023 BlackBelt Technology
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Provider;
import hu.blackbelt.judo.runtime.core.jackson.ObjectMapperFactory;

public class ExtendedObjectMapperProvider implements Provider<ObjectMapper> {

    public static ObjectMapper getExtendedObjectMapper() {
        return ObjectMapperFactory.createObjectMapperWithoutDiscovery();
    }

    @Override
    public ObjectMapper get() {
        return getExtendedObjectMapper();
    }
}
