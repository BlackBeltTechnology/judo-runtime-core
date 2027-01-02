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

import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceFactory;
import org.osgi.framework.ServiceRegistration;
import org.osgi.service.component.ComponentContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * One component of an application. {@code ComponentProcessor} generates the implementation from the OSGi annotations.
 */
public abstract class ApplicationComponent<T> {

    /** The services of the platform and of the other components. */
    public interface Services {

        boolean has(Class<?> type);

        <S> S get(Class<S> type);

        boolean has(Class<?> type, String filter);

        <S> S get(Class<S> type, String filter);
    }

    record Use(Class<?> type, boolean optional, String filter) {
    }

    private static final Logger log = LoggerFactory.getLogger(ApplicationComponent.class);

    private final String name;
    private final Map<String, Object> properties = new HashMap<>();
    private final List<Class<?>> provided = new ArrayList<>();
    private final List<Class<?>> registered = new ArrayList<>();
    private final List<Use> uses = new ArrayList<>();
    private String configurationPid;
    private boolean configurationRequired;
    private BiConsumer<Class<?>, Object> registry;
    private volatile boolean registersItself;
    private T instance;

    protected ApplicationComponent(final String name) {
        this.name = name;
        properties.put("component.name", name);
    }

    protected final void property(final String property, final Object value) {
        properties.put(property, value);
    }

    protected final void configuration(final String pid, final boolean required) {
        configurationPid = pid;
        configurationRequired = required;
    }

    protected final void provides(final Class<?> type) {
        provided.add(type);
    }

    /** The component does not implement the service, it registers an instance when it is activated. */
    protected final void registers(final Class<?> type) {
        registered.add(type);
    }

    protected final void uses(final Class<?> type, final String filter) {
        uses.add(new Use(type, false, filter));
    }

    protected final void mayUse(final Class<?> type, final String filter) {
        uses.add(new Use(type, true, filter));
    }

    protected abstract T create() throws Exception;

    protected void connect(final T component, final Services services) throws Exception {
    }

    protected void activate(final T component) throws Exception {
    }

    protected void deactivate(final T component) throws Exception {
    }

    protected final Map<String, Object> properties() {
        return Collections.unmodifiableMap(properties);
    }

    /** What others may see: properties that begin with a dot are private to the component. */
    final Map<String, Object> publicProperties() {
        final Map<String, Object> visible = new HashMap<>(properties);
        visible.keySet().removeIf(property -> property.startsWith("."));
        return Collections.unmodifiableMap(visible);
    }

    /** The parameter of an activation method that is an annotation type. */
    protected final <C> C properties(final Class<C> type) {
        return type.cast(PropertyType.create(type, properties));
    }

    /** Components use it to read their properties and to register services. Everything else of it belongs to the lifecycle of OSGi. */
    protected final ComponentContext context() {
        return only(ComponentContext.class, (proxy, method, arguments) -> switch (method.getName()) {
            case "getProperties" -> new Hashtable<>(properties);
            case "getBundleContext" -> bundleContext();
            default -> throw unavailable(ComponentContext.class, method.getName());
        });
    }

    private BundleContext bundleContext() {
        registersItself = true;
        return only(BundleContext.class, (proxy, method, arguments) -> {
            if (!method.getName().equals("registerService") || arguments[1] instanceof ServiceFactory) {
                throw unavailable(BundleContext.class, method.getName());
            }
            for (Object type : arguments[0] instanceof Object[] types ? types : new Object[]{arguments[0]}) {
                register(type instanceof Class<?> declared ? declared.getName() : type.toString(), arguments[1]);
            }
            // everything lives as long as the application
            return only(ServiceRegistration.class, (registration, call, parameters) -> {
                if (call.getName().equals("unregister") || call.getName().equals("setProperties")) {
                    return null;
                }
                throw unavailable(ServiceRegistration.class, call.getName());
            });
        });
    }

    private void register(final String type, final Object service) {
        registered.stream().filter(declared -> declared.getName().equals(type)).findFirst().ifPresentOrElse(declared -> registry.accept(declared, service),
                () -> log.warn("Component {} registers {} without @Capability, so no other component gets it", name, type));
    }

    private static <S> S only(final Class<S> type, final InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(ApplicationComponent.class.getClassLoader(), new Class<?>[]{type}, (proxy, method, arguments) ->
                method.getDeclaringClass() != Object.class ? handler.invoke(proxy, method, arguments) : switch (method.getName()) {
                    case "equals" -> proxy == arguments[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    default -> type.getSimpleName() + " without Karaf";
                }));
    }

    private UnsupportedOperationException unavailable(final Class<?> type, final String method) {
        return new UnsupportedOperationException(type.getSimpleName() + "." + method + " is not available without Karaf, called by " + name);
    }

    /** Only for private fields. All others are set directly by the generated code. */
    protected static void set(final Object component, final Class<?> declaring, final String name, final Object value) {
        try {
            final Field field = declaring.getDeclaredField(name);
            field.setAccessible(true);
            field.set(component, value);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot set " + declaring.getName() + "." + name, e);
        }
    }

    final String getName() {
        return name;
    }

    /** @param registry gets the services that the component registers by the {@code BundleContext} */
    final void setRegistry(final BiConsumer<Class<?>, Object> registry) {
        this.registry = registry;
    }

    /** It has asked for the {@code BundleContext}, so it may register its services later, in another thread. */
    final boolean isRegisteringItself() {
        return registersItself;
    }

    final String getConfigurationPid() {
        return configurationPid;
    }

    final boolean isConfigurationRequired() {
        return configurationRequired;
    }

    final List<Class<?>> getProvided() {
        return provided;
    }

    final List<Class<?>> getRegistered() {
        return registered;
    }

    final List<Use> getUses() {
        return uses;
    }

    final T getInstance() {
        return instance;
    }

    /** The configuration overrides the declared properties. */
    final void create(final Map<String, Object> configuration) {
        configuration.keySet().stream().filter(property -> property.endsWith(".target")).findFirst().ifPresent(property -> {
            throw new IllegalStateException("A filter in a configuration needs Karaf: " + property + " of " + name);
        });
        properties.putAll(configuration);
        properties.put("component.name", name);
        try {
            instance = create();
        } catch (Exception e) {
            throw new IllegalStateException("Component " + name + " cannot be created", e);
        }
    }

    final void connect(final Services services) {
        try {
            connect(instance, services);
        } catch (Exception e) {
            throw new IllegalStateException("Component " + name + " cannot be connected", e);
        }
    }

    final void activate() {
        try {
            activate(instance);
        } catch (Exception e) {
            throw new IllegalStateException("Component " + name + " cannot start", e);
        }
    }

    final void deactivate() {
        try {
            deactivate(instance);
        } catch (Exception e) {
            throw new IllegalStateException("Component " + name + " cannot stop", e);
        }
    }
}
