package hu.blackbelt.judo.runtime.core.component.bridge;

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
import org.osgi.framework.ServiceReference;
import org.osgi.framework.ServiceRegistration;
import org.osgi.service.component.ComponentContext;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Dictionary;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The part of the OSGi API that components of applications call. Every other method throws an exception with its name.
 */
final class OsgiApi {

    private interface Implementation {
        Object call(String method, Object[] arguments);
    }

    private OsgiApi() {
    }

    /** @param registered gets the services that the component registers itself */
    static ComponentContext componentContext(final String component, final Map<String, Object> properties, final ServiceRegistry registry,
                                             final Consumer<ServiceRegistry.Service> registered) {
        final BundleContext bundleContext = proxy(BundleContext.class, component, (method, arguments) -> {
            if (!method.equals("registerService") || arguments[1] instanceof ServiceFactory) {
                throw new UnsupportedOperationException();
            }
            final ServiceRegistry.Service service = registry.register(interfaces(arguments[0]), arguments[1], toMap((Dictionary<?, ?>) arguments[2]));
            registered.accept(service);
            return registration(component, registry, service);
        });
        return proxy(ComponentContext.class, component, (method, arguments) -> switch (method) {
            case "getBundleContext" -> bundleContext;
            case "getProperties" -> new Hashtable<>(properties);
            default -> throw new UnsupportedOperationException();
        });
    }

    static ServiceReference<?> reference(final String component, final ServiceRegistry.Service service) {
        return proxy(ServiceReference.class, component, (method, arguments) -> switch (method) {
            case "getProperty" -> service.getProperties().get((String) arguments[0]);
            case "getPropertyKeys" -> service.getProperties().keySet().toArray(String[]::new);
            default -> throw new UnsupportedOperationException();
        });
    }

    private static ServiceRegistration<?> registration(final String component, final ServiceRegistry registry, final ServiceRegistry.Service service) {
        return proxy(ServiceRegistration.class, component, (method, arguments) -> switch (method) {
            case "getReference" -> reference(component, service);
            case "unregister" -> {
                if (!registry.unregister(service)) {
                    throw new IllegalStateException("Service already unregistered.");
                }
                yield null;
            }
            default -> throw new UnsupportedOperationException();
        });
    }

    private static Collection<String> interfaces(final Object argument) {
        return argument instanceof Class<?> type ? List.of(type.getName())
                : argument instanceof String name ? List.of(name) : Arrays.asList((String[]) argument);
    }

    private static Map<String, Object> toMap(final Dictionary<?, ?> dictionary) {
        final Map<String, Object> map = new HashMap<>();
        if (dictionary != null) {
            Collections.list(dictionary.keys()).forEach(key -> map.put((String) key, dictionary.get(key)));
        }
        return map;
    }

    private static <T> T proxy(final Class<T> type, final String component, final Implementation implementation) {
        final InvocationHandler handler = (proxy, method, arguments) -> {
            if (method.getDeclaringClass() == Object.class) {
                return ofObject(type, component, proxy, method, arguments);
            }
            try {
                return implementation.call(method.getName(), arguments);
            } catch (UnsupportedOperationException e) {
                throw new UnsupportedOperationException("The component bridge does not support " + type.getSimpleName() + "." + method.getName()
                        + ", called by " + component);
            }
        };
        return type.cast(Proxy.newProxyInstance(OsgiApi.class.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static Object ofObject(final Class<?> type, final String component, final Object proxy, final Method method, final Object[] arguments) {
        return switch (method.getName()) {
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> proxy == arguments[0];
            default -> type.getSimpleName() + " of " + component;
        };
    }
}
