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

import java.lang.reflect.Array;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Component property types: the {@code Config config} parameter of an activation method. The descriptor contains the
 * default values, so a missing property is 0, false, an empty array or null, as in the OSGi specification.
 */
final class PropertyType {

    private static final List<Class<?>> SUPPORTED = List.of(String.class, boolean.class, int.class, long.class, double.class, float.class, short.class, byte.class);

    private PropertyType() {
    }

    static boolean isSupported(final Class<?> type) {
        if (!type.isAnnotation()) {
            return false;
        }
        for (Method method : type.getDeclaredMethods()) {
            final Class<?> value = method.getReturnType().isArray() ? method.getReturnType().getComponentType() : method.getReturnType();
            if (!SUPPORTED.contains(value) && !value.isEnum()) {
                return false;
            }
        }
        return true;
    }

    static Object create(final Class<?> type, final Map<String, Object> properties) {
        final Map<String, Object> values = new HashMap<>();
        for (Method method : type.getDeclaredMethods()) {
            final String property = propertyName(method.getName());
            try {
                values.put(method.getName(), convert(method.getReturnType(), properties.get(property)));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Property " + property + " has to be of type " + method.getReturnType().getSimpleName()
                        + ", but it is '" + properties.get(property) + "'", e);
            }
        }
        final InvocationHandler handler = (proxy, method, arguments) -> {
            if (values.containsKey(method.getName()) && method.getParameterCount() == 0) {
                return values.get(method.getName());
            }
            return switch (method.getName()) {
                case "annotationType" -> type;
                case "hashCode" -> System.identityHashCode(proxy);
                case "equals" -> proxy == arguments[0];
                default -> "@" + type.getName() + values.keySet();
            };
        };
        return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler);
    }

    /** {@code scheduler_expression} is the property "scheduler.expression", {@code a__b} is "a_b", {@code $int} is "int". */
    static String propertyName(final String method) {
        final StringBuilder name = new StringBuilder();
        for (int i = 0; i < method.length(); i++) {
            final char c = method.charAt(i);
            final boolean twice = i + 1 < method.length() && method.charAt(i + 1) == c;
            if (c == '_' || c == '$') {
                if (twice) {
                    name.append(c);
                    i++;
                } else if (c == '_') {
                    name.append('.');
                }
            } else {
                name.append(c);
            }
        }
        return name.toString();
    }

    private static Object convert(final Class<?> type, final Object value) {
        final Object[] values = value == null ? new Object[0]
                : value instanceof Collection<?> collection ? collection.toArray()
                : value instanceof Object[] array ? array : new Object[]{value};
        if (!type.isArray()) {
            return convertSingle(type, values.length == 0 ? null : values[0]);
        }
        final Object array = Array.newInstance(type.getComponentType(), values.length);
        for (int i = 0; i < values.length; i++) {
            Array.set(array, i, convertSingle(type.getComponentType(), values[i]));
        }
        return array;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object convertSingle(final Class<?> type, final Object value) {
        if (type == String.class) {
            return value == null ? null : value.toString();
        }
        if (type.isEnum()) {
            return value == null ? null : Enum.valueOf((Class) type, value.toString());
        }
        final String text = value == null ? null : value.toString().trim();
        if (type == boolean.class) {
            return Boolean.parseBoolean(text);
        }
        if (text == null) {
            return Array.get(Array.newInstance(type, 1), 0);
        }
        if (type == double.class) {
            return Double.valueOf(text);
        }
        if (type == float.class) {
            return Float.valueOf(text);
        }
        return type == long.class ? (Object) Long.valueOf(text)
                : type == int.class ? (Object) Integer.valueOf(text)
                : type == short.class ? (Object) Short.valueOf(text) : Byte.valueOf(text);
    }
}
