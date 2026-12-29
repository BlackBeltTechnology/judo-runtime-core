package hu.blackbelt.judo.runtime.core.component;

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
import com.google.inject.Binding;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import hu.blackbelt.judo.runtime.core.component.ApplicationComponent.Services;
import hu.blackbelt.judo.runtime.core.component.ApplicationComponent.Use;
import org.osgi.framework.Constants;
import org.osgi.framework.FrameworkUtil;
import org.osgi.framework.InvalidSyntaxException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.jar.Attributes;
import java.util.jar.Manifest;
import java.util.regex.Pattern;

/**
 * Binds an application without OSGi. Each jar names its generated modules in the manifest header {@value #GUICE_MODULES}.
 * Everything is fixed before the injector exists; nothing appears or disappears later.
 * <p>
 * Order: all components are created, then {@link #start(Injector)} connects all of them, then it activates them. So
 * components may need each other.
 */
public final class ApplicationModule extends AbstractModule {

    public static final String GUICE_MODULES = "Judo-Guice-Modules";
    private static final String MANIFEST = "META-INF/MANIFEST.MF";
    private static final Pattern FILTER_ATTRIBUTE = Pattern.compile("\\(\\s*([^()&|!=<>~]+?)\\s*[<>~]?=");
    private static final Logger log = LoggerFactory.getLogger(ApplicationModule.class);

    /** A service of a component, with the properties of the component. */
    public record Provided<T>(T instance, Map<String, Object> properties) {
    }

    private final Map<String, Map<String, Object>> configurations;
    private final Set<String> usedConfigurations = new HashSet<>();
    private final Hashtable<String, Object> platform;
    private final List<Module> modules = new ArrayList<>();
    private final List<ApplicationComponent<?>> components = new ArrayList<>();
    private final Map<Class<?>, List<ApplicationComponent<?>>> providers = new LinkedHashMap<>();
    private final Map<Class<?>, String> withoutConfiguration = new HashMap<>();
    private final List<ApplicationComponent<?>> active = new ArrayList<>();

    /**
     * @param modelName      the only model of the application
     * @param configurations properties by the name (pid) of the configuration
     */
    public ApplicationModule(final String modelName, final Map<String, Map<String, Object>> configurations) {
        this.configurations = Map.copyOf(configurations);
        platform = new Hashtable<>(Map.of("judo.model.name", modelName, "name", modelName, "type", "composite"));
    }

    /**
     * @param manifests selects the jars of the application
     */
    public ApplicationModule scan(final ClassLoader loader, final Predicate<URL> manifests) throws IOException {
        final List<String> problems = new ArrayList<>();
        for (URL manifest : new LinkedHashSet<>(Collections.list(loader.getResources(MANIFEST)))) {
            if (manifests.test(manifest)) {
                final Attributes attributes = read(manifest);
                final String names = attributes.getValue(GUICE_MODULES);
                if (names != null) {
                    for (String name : names.trim().split("\\s*,\\s*")) {
                        add(module(name, loader));
                    }
                } else if (attributes.getValue("Service-Component") != null) {
                    problems.add(manifest.toString());
                }
            }
        }
        fail("Jars that are only built for Karaf, without " + GUICE_MODULES, problems);
        return this;
    }

    private static Attributes read(final URL manifest) throws IOException {
        try (InputStream in = manifest.openStream()) {
            return new Manifest(in).getMainAttributes();
        }
    }

    private static Module module(final String name, final ClassLoader loader) {
        try {
            return (Module) Class.forName(name, true, loader).getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new IllegalStateException("Invalid Guice module in " + GUICE_MODULES + ": " + name, e);
        }
    }

    public ApplicationModule add(final Module module) {
        modules.add(module);
        if (module instanceof ComponentModule jar) {
            jar.components().forEach(this::add);
        }
        return this;
    }

    private void add(final ApplicationComponent<?> component) {
        final String pid = component.getConfigurationPid();
        final Map<String, Object> configuration = new HashMap<>();
        if (pid != null && configurations.containsKey(pid)) {
            usedConfigurations.add(pid);
            configuration.putAll(configurations.get(pid));
            configuration.put(Constants.SERVICE_PID, pid);
        } else if (component.isConfigurationRequired()) {
            component.getProvided().forEach(type -> withoutConfiguration.put(type, component.getName() + " has no configuration " + pid));
            log.info("Component {} does not start: it has no configuration {}", component.getName(), pid);
            return;
        }
        component.getUses().forEach(use -> checkFilter(component, use));
        component.create(configuration);
        components.add(component);
        component.getProvided().forEach(type -> providers.computeIfAbsent(type, t -> new ArrayList<>()).add(component));
    }

    /** There is one model and one service of each type, so a filter may only select this model. Other attributes are never compared, not even in a negation. */
    private void checkFilter(final ApplicationComponent<?> component, final Use use) {
        try {
            if (use.filter() != null && (!FrameworkUtil.createFilter(use.filter()).match(platform)
                    || !FILTER_ATTRIBUTE.matcher(use.filter()).results().allMatch(attribute -> platform.containsKey(attribute.group(1))))) {
                throw new IllegalStateException("Without Karaf a filter can only select the model of the application: " + use.filter()
                        + " for " + use.type().getName() + " in " + component.getName());
            }
        } catch (InvalidSyntaxException e) {
            throw new IllegalArgumentException("Invalid filter " + use.filter() + " in " + component.getName(), e);
        }
    }

    @Override
    protected void configure() {
        modules.forEach(this::install);
        providers.forEach((type, all) -> {
            if (all.size() == 1) {
                bind(all.get(0), type);
            }
        });
    }

    /** As a provider, because Guice shall not inject members of the instance. */
    @SuppressWarnings("unchecked")
    private void bind(final ApplicationComponent<?> component, final Class<?> type) {
        final Object instance = component.getInstance();
        binder().withSource("component " + component.getName()).bind((Class<Object>) type).toProvider(() -> instance);
    }

    /** All services of a type, also if there are several components that provide it. */
    public <T> List<Provided<T>> getAll(final Class<T> type) {
        return providers.getOrDefault(type, List.of()).stream()
                .map(component -> new Provided<>(type.cast(component.getInstance()), component.publicProperties())).toList();
    }

    /**
     * Connects and activates the components, each one after the components that it uses. If one fails, the others are
     * stopped again.
     *
     * @throws IllegalStateException lists every service that is missing
     */
    public void start(final Injector injector) {
        configurations.keySet().stream().filter(pid -> !usedConfigurations.contains(pid)).sorted()
                .forEach(pid -> log.warn("No component uses the configuration {}", pid));
        final Map<Key<?>, Binding<?>> bindings = injector.getBindings();
        fail("Components with missing services", components.stream().flatMap(component -> component.getUses().stream()
                .filter(use -> !bindings.containsKey(Key.get(use.type())))
                .filter(use -> !use.optional() || providers.containsKey(use.type()))
                .map(use -> component.getName() + " needs " + use.type().getName() + reason(use.type()))).toList());

        final Services services = new Services() {
            @Override
            public boolean has(final Class<?> type) {
                return bindings.containsKey(Key.get(type));
            }

            @Override
            public <S> S get(final Class<S> type) {
                return injector.getInstance(type);
            }
        };
        components.forEach(component -> component.connect(services));
        try {
            final Set<ApplicationComponent<?>> visited = new HashSet<>();
            components.forEach(component -> activate(component, visited));
        } catch (RuntimeException | Error e) {
            stop();
            throw e;
        }
        log.info("{} components of the application are active", active.size());
    }

    private String reason(final Class<?> type) {
        final List<ApplicationComponent<?>> all = providers.getOrDefault(type, List.of());
        return all.size() > 1 ? ", but there are several: " + all.stream().map(ApplicationComponent::getName).toList()
                : withoutConfiguration.containsKey(type) ? " (" + withoutConfiguration.get(type) + ")" : "";
    }

    private void activate(final ApplicationComponent<?> component, final Set<ApplicationComponent<?>> visited) {
        if (visited.add(component)) {
            component.getUses().forEach(use -> providers.getOrDefault(use.type(), List.of()).forEach(provider -> activate(provider, visited)));
            component.activate();
            active.add(component);
        }
    }

    /** Deactivates the components in the reverse order. */
    public void stop() {
        for (int i = active.size() - 1; i >= 0; i--) {
            try {
                active.get(i).deactivate();
            } catch (RuntimeException | Error e) {
                log.warn("Component {} failed to stop", active.get(i).getName(), e);
            }
        }
        active.clear();
    }

    private static void fail(final String what, final List<String> problems) {
        if (!problems.isEmpty()) {
            throw new IllegalStateException(what + ": " + problems.size() + String.join("", problems.stream().map(problem -> "\n  " + problem).toList()));
        }
    }
}
