package hu.blackbelt.judo.runtime.core.filestore.guice;

/*-
 * #%L
 * JUDO Runtime Core :: Guice :: File store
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

import org.apache.sling.commons.mime.MimeTypeService;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * MIME types of the Sling bundle, which Karaf uses. The service of the bundle itself needs OSGi classes. The first
 * mapping of an extension or a type wins, as there.
 */
class MimeTypes implements MimeTypeService {

    private final Map<String, String> typeByExtension = new ConcurrentHashMap<>();
    private final Map<String, String> extensionByType = new ConcurrentHashMap<>();

    MimeTypes() throws IOException {
        for (String file : new String[]{"/META-INF/core_mime.types", "/META-INF/mime.types"}) {
            // of the bundle: many jars contain a META-INF/mime.types
            final String bundle = MimeTypeService.class.getResource("MimeTypeService.class").toString();
            try (InputStream types = new java.net.URL(bundle.substring(0, bundle.lastIndexOf('!') + 1) + file).openStream()) {
                registerMimeType(types);
            }
        }
    }

    @Override
    public String getMimeType(final String name) {
        return name == null ? null : typeByExtension.get(name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT));
    }

    @Override
    public String getExtension(final String mimeType) {
        return mimeType == null ? null : extensionByType.get(mimeType.toLowerCase(Locale.ROOT));
    }

    @Override
    public void registerMimeType(final String mimeType, final String... extensions) {
        if (mimeType == null || mimeType.isEmpty() || extensions == null) {
            return;
        }
        final String type = mimeType.toLowerCase(Locale.ROOT);
        for (String extension : extensions) {
            if (extension != null && !extension.isEmpty() && typeByExtension.putIfAbsent(extension.toLowerCase(Locale.ROOT), type) == null) {
                extensionByType.putIfAbsent(type, extension.toLowerCase(Locale.ROOT));
            }
        }
    }

    /** Lines with a type and its extensions, {@code #} starts a comment. */
    @Override
    public void registerMimeType(final InputStream types) throws IOException {
        final BufferedReader reader = new BufferedReader(new InputStreamReader(types, StandardCharsets.ISO_8859_1));
        for (String line = reader.readLine(); line != null; line = reader.readLine()) {
            final String[] words = line.trim().split("\\s+");
            if (words.length > 1 && !words[0].startsWith("#")) {
                registerMimeType(words[0], Arrays.copyOfRange(words, 1, words.length));
            }
        }
    }
}
