package hu.blackbelt.judo.runtime.core.guice.dispatcher;

/*-
 * #%L
 * JUDO Runtime Core :: Parent
 * %%
 * Copyright (C) 2018 - 2022 BlackBelt Technology
 * %%
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the Eclipse
 * Public License, v. 2.0 are satisfied: GNU General Public License, version 2
 * with the GNU Classpath Exception which is
 * available at https://www.gnu.org/software/classpath/license.html.
 *
 * SPDX-License-Identifier: EPL-2.0 OR GPL-2.0 WITH Classpath-exception-2.0
 * #L%
 */

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Provides;
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.dispatcher.api.Sequence;
import hu.blackbelt.judo.dispatcher.api.VariableResolver;
import hu.blackbelt.judo.runtime.core.DataTypeManager;
import hu.blackbelt.judo.runtime.core.dispatcher.context.ThreadContext;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.mapper.api.ExtendableCoercer;
import hu.blackbelt.mapper.impl.DefaultCoercer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;

/**
 * JNG-6487: the variables of the current user are registered, as on Karaf.
 */
class DefaultVariableResolverProviderTest {

    private Context context;
    private VariableResolver resolver;
    private boolean dispatcherCreated;

    @BeforeEach
    void init() throws Exception {
        final DataTypeManager dataTypeManager = new DataTypeManager(new DefaultCoercer());
        context = new ThreadContext(dataTypeManager);
        final JudoModelLoader models = JudoModelLoader.empty();
        resolver = Guice.createInjector(new AbstractModule() {
            @Override
            protected void configure() {
                bind(DataTypeManager.class).toInstance(dataTypeManager);
                bind(Context.class).toInstance(context);
                bind(Sequence.class).toInstance(mock(Sequence.class));
                bind(JudoModelLoader.class).toInstance(models);
                bind(VariableResolver.class).toProvider(DefaultVariableResolverProvider.class);
            }

            @Provides
            Dispatcher dispatcher() {
                dispatcherCreated = true;
                return mock(Dispatcher.class);
            }
        }).getInstance(VariableResolver.class);
    }

    @Test
    void actorAttribute() {
        context.put(Dispatcher.ACTOR_KEY, Map.of("userName", "admin"));
        assertThat(resolver.resolve(String.class, "ACTOR", "userName"), equalTo("admin"));
    }

    @Test
    void nobodyIsLoggedIn() {
        assertThat(resolver.resolve(String.class, "ACTOR", "userName"), nullValue());
        assertThat(resolver.resolve(String.class, "PRINCIPAL", "userName"), nullValue());
        assertThat(resolver.resolve(String.class, "USER", "email"), nullValue());
    }

    @Test
    void resolverDoesNotNeedTheDispatcherToStart() {
        assertThat("the dispatcher itself needs the resolver", dispatcherCreated, equalTo(false));
    }
}
