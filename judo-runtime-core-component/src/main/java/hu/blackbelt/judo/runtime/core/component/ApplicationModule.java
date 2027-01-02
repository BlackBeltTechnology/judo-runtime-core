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
import com.google.inject.binder.AnnotatedBindingBuilder;
import hu.blackbelt.judo.runtime.core.component.ApplicationComponent.Services;
import hu.blackbelt.judo.runtime.core.component.ApplicationComponent.Use;
import org.osgi.framework.Constants;
import org.osgi.framework.Filter;
import org.osgi.framework.FrameworkUtil;
import org.osgi.framework.InvalidSyntaxException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.time.Duration;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.jar.Attributes;
import java.util.jar.Manifest;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Binds an application without OSGi. Each jar names its generated modules in the manifest header {@value #GUICE_MODULES}.
 * Everything is fixed before the injector exists; nothing appears or disappears later.
 * <p>
 * A component can declare with {@code @Capability} that it registers a service when it is activated, for example the
 * messages of the application. The others get a stand-in for it, so the wiring is complete before that. See {@link #register}.
 * A class cannot have a stand-in: components that use such a service are connected after its component is active.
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

    /** In the place of a service that a component registers later. */
    private static final class StandIn implements InvocationHandler {

        private final Class<?> type;
        private final ApplicationComponent<?> component;
        private final CountDownLatch registered = new CountDownLatch(1);
        private volatile Object instance;

        private StandIn(final Class<?> type, final ApplicationComponent<?> component) {
            this.type = type;
            this.component = component;
        }

        private void register(final Object service) {
            instance = service;
            registered.countDown();
        }

        private Object get() {
            if (instance == null) {
                throw new IllegalStateException(type.getName() + " is used before " + component.getName() + " registers it");
            }
            return instance;
        }

        /** Karaf starts the components that need the service when it appears. */
        private void await(final Duration timeout) {
            if (component.isRegisteringItself() && instance == null) {
                log.info("Waiting up to {} seconds until {} registers {}", timeout.toSeconds(), component.getName(), type.getName());
                try {
                    registered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (instance == null) {
                throw new IllegalStateException("Component " + component.getName() + " did not register " + type.getName() + ", which it declares with @Capability");
            }
        }

        @Override
        public Object invoke(final Object proxy, final Method method, final Object[] arguments) throws Throwable {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "equals" -> proxy == arguments[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    default -> type.getName() + " of " + component.getName();
                };
            }
            final Object service = get();
            try {
                // the interface can be private to its package
                method.trySetAccessible();
                return method.invoke(service, arguments);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }

    private final Map<String, Map<String, Object>> configurations;
    private final Set<String> usedConfigurations = new HashSet<>();
    private final Hashtable<String, Object> platform;
    private final List<Module> modules = new ArrayList<>();
    private final List<ApplicationComponent<?>> components = new ArrayList<>();
    private final Map<Class<?>, List<ApplicationComponent<?>>> providers = new LinkedHashMap<>();
    private final Map<Class<?>, StandIn> standIns = new LinkedHashMap<>();
    private final Map<Class<?>, String> withoutConfiguration = new HashMap<>();
    private final List<ApplicationComponent<?>> active = new ArrayList<>();
    /** For a service that a component registers in another thread. */
    Duration registrationTimeout = Duration.ofMinutes(1);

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
            Stream.concat(component.getProvided().stream(), component.getRegistered().stream())
                    .forEach(type -> withoutConfiguration.put(type, component.getName() + " has no configuration " + pid));
            log.info("Component {} does not start: it has no configuration {}", component.getName(), pid);
            return;
        }
        component.getUses().forEach(use -> checkFilter(component, use));
        component.setRegistry(this::registered);
        component.create(configuration);
        components.add(component);
        component.getProvided().forEach(type -> providers.computeIfAbsent(type, t -> new ArrayList<>()).add(component));
        component.getRegistered().forEach(type -> standIns.putIfAbsent(type, new StandIn(type, component)));
    }

    /** There is only one model, so a filter for the model has to select this one. */
    private void checkFilter(final ApplicationComponent<?> component, final Use use) {
        try {
            if (use.filter() != null && !FrameworkUtil.createFilter(use.filter()).match(platform) && !selectsComponent(use.filter())) {
                throw new IllegalStateException("The application has another model: " + use.filter() + " for " + use.type().getName() + " in " + component.getName());
            }
        } catch (InvalidSyntaxException e) {
            throw new IllegalArgumentException("Invalid filter " + use.filter() + " in " + component.getName(), e);
        }
    }

    /** A filter with other attributes than those of the model can only mean the properties of a component, also in a negation. */
    private boolean selectsComponent(final String filter) {
        return filter != null && !FILTER_ATTRIBUTE.matcher(filter).results().allMatch(attribute -> platform.containsKey(attribute.group(1)));
    }

    /** The components with the property values of the filter. Their properties never change. */
    private List<ApplicationComponent<?>> selected(final Class<?> type, final String filter) {
        try {
            final Filter selection = FrameworkUtil.createFilter(filter);
            return providers.getOrDefault(type, List.of()).stream().filter(component -> selection.match(new Hashtable<>(component.publicProperties()))).toList();
        } catch (InvalidSyntaxException e) {
            throw new IllegalArgumentException("Invalid filter " + filter, e);
        }
    }

    @Override
    protected void configure() {
        modules.forEach(this::install);
        standIns.keySet().removeIf(type -> providers.containsKey(type)
                || components.stream().flatMap(component -> component.getUses().stream()).noneMatch(use -> use.type() == type));
        standIns.values().forEach(this::bind);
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

    @SuppressWarnings("unchecked")
    private void bind(final StandIn standIn) {
        final AnnotatedBindingBuilder<Object> builder = binder().withSource("component " + standIn.component.getName()).bind((Class<Object>) standIn.type);
        if (standIn.type.isInterface()) {
            builder.toInstance(Proxy.newProxyInstance(standIn.type.getClassLoader(), new Class<?>[]{standIn.type}, standIn));
        } else {
            builder.toProvider(standIn::get);
        }
    }

    /**
     * For the services of the platform that register a service for a component, as {@code I18nService}. Nothing happens if
     * no component declares and no component uses it.
     */
    public <T> void register(final Class<T> type, final T instance) {
        registered(type, instance);
    }

    private void registered(final Class<?> type, final Object instance) {
        final StandIn standIn = standIns.get(type);
        if (standIn == null) {
            log.debug("No component needs {}, or none declares it with @Capability", type.getName());
        } else {
            standIn.register(instance);
        }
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
        final boolean readByName = components.stream().flatMap(component -> component.getUses().stream()).anyMatch(use -> use.type().getName().equals("org.osgi.service.cm.ConfigurationAdmin"));
        configurations.keySet().stream().filter(pid -> !usedConfigurations.contains(pid)).sorted().forEach(pid -> {
            if (readByName) {
                log.info("No component is configured by {}, it can only be read with the ConfigurationAdmin", pid);
            } else {
                log.warn("No component uses the configuration {}", pid);
            }
        });
        fail("Services that several components register", standIns.keySet().stream().filter(type -> registrars(type).size() > 1)
                .map(type -> type.getName() + ": " + names(registrars(type))).toList());
        final Map<Key<?>, Binding<?>> bindings = injector.getBindings();
        fail("Components with missing services", components.stream().flatMap(component -> component.getUses().stream()
                .filter(use -> selectsComponent(use.filter()) ? selected(use.type(), use.filter()).size() != 1 : !bindings.containsKey(Key.get(use.type())))
                .filter(use -> !use.optional() || (selectsComponent(use.filter()) ? !selected(use.type(), use.filter()).isEmpty() : providers.containsKey(use.type())))
                .map(use -> component.getName() + " needs " + use.type().getName() + reason(use))).toList());

        final Services services = new Services() {
            @Override
            public boolean has(final Class<?> type) {
                return bindings.containsKey(Key.get(type));
            }

            @Override
            public <S> S get(final Class<S> type) {
                return injector.getInstance(type);
            }

            @Override
            public boolean has(final Class<?> type, final String filter) {
                return selectsComponent(filter) ? !selected(type, filter).isEmpty() : has(type);
            }

            @Override
            public <S> S get(final Class<S> type, final String filter) {
                return selectsComponent(filter) ? type.cast(selected(type, filter).get(0).getInstance()) : get(type);
            }
        };
        final Set<ApplicationComponent<?>> late = components.stream().filter(component -> component.getUses().stream().map(Use::type)
                .anyMatch(type -> standIns.containsKey(type) && !type.isInterface())).collect(Collectors.toSet());
        components.stream().filter(component -> !late.contains(component)).forEach(component -> component.connect(services));
        try {
            final Set<ApplicationComponent<?>> visited = new HashSet<>();
            components.forEach(component -> activate(component, visited, late, services));
        } catch (RuntimeException | Error e) {
            stop();
            throw e;
        }
        log.info("{} components of the application are active", active.size());
    }

    private String reason(final Use use) {
        final Class<?> type = use.type();
        final List<ApplicationComponent<?>> all = providers.getOrDefault(type, List.of());
        return selectsComponent(use.filter()) ? " with " + use.filter() + ", selected of " + names(all) + ": " + names(selected(type, use.filter()))
                : all.size() > 1 ? ", but there are several: " + names(all)
                : withoutConfiguration.containsKey(type) ? " (" + withoutConfiguration.get(type) + ")" : "";
    }

    private List<ApplicationComponent<?>> registrars(final Class<?> type) {
        return components.stream().filter(component -> component.getRegistered().contains(type)).toList();
    }

    private static List<String> names(final List<ApplicationComponent<?>> components) {
        return components.stream().map(ApplicationComponent::getName).toList();
    }

    private void activate(final ApplicationComponent<?> component, final Set<ApplicationComponent<?>> visited, final Set<ApplicationComponent<?>> late, final Services services) {
        if (visited.add(component)) {
            if (late.contains(component)) {
                // before the others: if they need this component too, they can call it when they are activated
                component.getUses().stream().map(Use::type).filter(type -> standIns.containsKey(type) && !type.isInterface())
                        .forEach(type -> activate(standIns.get(type).component, visited, late, services));
                component.connect(services);
            }
            component.getUses().forEach(use -> {
                providers.getOrDefault(use.type(), List.of()).forEach(provider -> activate(provider, visited, late, services));
                if (standIns.containsKey(use.type())) {
                    activate(standIns.get(use.type()).component, visited, late, services);
                }
            });
            component.activate();
            active.add(component);
            standIns.values().stream().filter(standIn -> standIn.component == component).forEach(standIn -> standIn.await(registrationTimeout));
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
