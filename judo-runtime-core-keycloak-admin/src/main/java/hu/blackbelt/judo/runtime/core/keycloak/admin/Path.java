package hu.blackbelt.judo.runtime.core.keycloak.admin;

/*-
 * #%L
 * JUDO Runtime Core :: Keycloak admin client
 * %%
 * Copyright (C) 2018 - 2027 BlackBelt Technology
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

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Fills the {@code {name}} places of a path. Values are encoded, so they cannot change which address is called.
 */
final class Path {

    private static final Pattern PLACE = Pattern.compile("\\{\\w+}");

    private Path() {
    }

    static String of(String template, Object... values) {
        int query = template.indexOf('?');
        Matcher matcher = PLACE.matcher(template);
        StringBuilder path = new StringBuilder();
        int index = 0;
        while (matcher.find()) {
            if (index == values.length) {
                throw new IllegalArgumentException("Value is missing for " + matcher.group() + " in " + template);
            }
            Object value = values[index++];
            boolean segment = query < 0 || matcher.start() < query;
            // "." and ".." stay the same when encoded, and a server or proxy resolves them to another address
            if (value == null || segment && value.toString().matches("\\.{0,2}")) {
                throw new IllegalArgumentException("Invalid value for " + matcher.group() + " in " + template);
            }
            matcher.appendReplacement(path, Matcher.quoteReplacement(encode(value.toString())));
        }
        if (index != values.length) {
            throw new IllegalArgumentException("Too many values for " + template);
        }
        return matcher.appendTail(path).toString();
    }

    static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    static String decode(String value) {
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }
}
