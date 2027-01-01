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

import java.io.Serial;

/**
 * A call was refused by Keycloak or got no answer. The message contains the call and the reason given by Keycloak,
 * never the data that was sent.
 */
public class KeycloakAdminException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final int status;

    KeycloakAdminException(String message, int status) {
        super(message);
        this.status = status;
    }

    KeycloakAdminException(String message, Throwable cause) {
        super(message, cause);
        this.status = 0;
    }

    /**
     * HTTP status of the answer, or 0 if there was no answer. Without an answer a change may or may not have happened.
     */
    public int getStatus() {
        return status;
    }
}
