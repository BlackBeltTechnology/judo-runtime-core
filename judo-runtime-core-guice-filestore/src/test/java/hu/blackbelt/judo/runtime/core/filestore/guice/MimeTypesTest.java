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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** The values are the answers of the service on Karaf. */
class MimeTypesTest {

    private final MimeTypes types = new MimeTypes();

    MimeTypesTest() throws Exception {
    }

    @ParameterizedTest
    @CsvSource({"a.pdf,application/pdf", "Report.PDF,application/pdf", "pdf,application/pdf", "a.b.png,image/png", "a.txt,text/plain",
            // in both files, the first one wins
            "a.xls,application/vnd.ms-excel", "a.docx,application/vnd.openxmlformats-officedocument.wordprocessingml.document"})
    void typeOfAName(final String name, final String type) {
        assertEquals(type, types.getMimeType(name));
    }

    @Test
    void unknownNamesHaveNoType() {
        assertNull(types.getMimeType("a.xyzzy"));
        assertNull(types.getMimeType(""));
        assertNull(types.getMimeType(null));
    }

    @ParameterizedTest
    @CsvSource({"image/png,png", "APPLICATION/PDF,pdf", "text/plain,txt"})
    void extensionOfAType(final String type, final String extension) {
        assertEquals(extension, types.getExtension(type));
    }
}
