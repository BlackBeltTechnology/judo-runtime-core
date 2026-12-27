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

import hu.blackbelt.judo.runtime.core.guice.JudoConfigurationQualifiers;
import javax.annotation.Nullable;
import java.time.ZoneId;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.inject.Inject;
import com.google.inject.Provider;
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.dispatcher.api.Sequence;
import hu.blackbelt.judo.dispatcher.api.VariableResolver;
import hu.blackbelt.judo.runtime.core.DataTypeManager;
import hu.blackbelt.judo.runtime.core.dispatcher.environment.*;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;

import java.util.function.Function;

public class DefaultVariableResolverProvider implements Provider<VariableResolver> {

    @Inject
    DataTypeManager dataTypeManager;

    @Inject
    Context context;

    @SuppressWarnings("rawtypes")
    @Inject
    Sequence sequence;

    /** Default zone of the JVM is used when it is not bound. */
    @Inject(optional = true)
    @JudoConfigurationQualifiers.PlatformZoneId
    @Nullable
    private ZoneId zoneId = ZoneId.systemDefault();

    @Inject
    JudoModelLoader models;

    /** The dispatcher needs this resolver itself, so it is looked up at the first use. */
    @Inject
    Provider<Dispatcher> dispatcher;

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Override
    public VariableResolver get() {
        DefaultVariableResolver variableResolver = new DefaultVariableResolver(dataTypeManager, context);
        variableResolver.registerSupplier("SYSTEM", "current_timestamp", new CurrentTimestampProvider(), false);
        variableResolver.registerSupplier("SYSTEM", "current_date", new CurrentDateProvider(zoneId), false);
        variableResolver.registerSupplier("SYSTEM", "current_time", new CurrentTimeProvider(zoneId), false);
        variableResolver.registerFunction("ENVIRONMENT", new EnvironmentVariableProvider(), true);
        variableResolver.registerFunction("SEQUENCE", new SequenceProvider(sequence), false);
        variableResolver.registerFunction("REQUEST", new RequestParametersVariableProvider(context), false);
        variableResolver.registerFunction("ACTOR", new ActorVariableProvider(context), false);
        variableResolver.registerFunction("USER", new AccessTokenVariableProvider(context), false);
        final Supplier<PrincipalVariableProvider> principal = Suppliers.memoize(() -> PrincipalVariableProvider.builder()
                .context(context)
                .asmModel(models.getAsmModel())
                .dispatcher(dispatcher.get())
                .build());
        variableResolver.registerFunction("PRINCIPAL", (Function<String, Object>) key -> principal.get().apply(key), false);

        return variableResolver;
    }
}
