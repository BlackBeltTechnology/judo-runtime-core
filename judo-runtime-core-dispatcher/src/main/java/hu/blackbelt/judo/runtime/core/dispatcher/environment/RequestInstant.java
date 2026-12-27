package hu.blackbelt.judo.runtime.core.dispatcher.environment;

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

import java.time.Instant;
import java.util.Optional;

/**
 * The instant all current date, time and timestamp variables of a request are derived from. It is owned by the outermost
 * dispatcher call of the thread and must not outlive it: a leftover instant would stop the clock of a pooled thread.
 * Without a dispatcher call (direct DAO usage) there is no request instant and the variables follow the system clock.
 * <p>
 * Not stored in the {@link hu.blackbelt.judo.dispatcher.api.Context}: threads inherit that by reference, so workers of a
 * pool would share the instant of each other's requests.
 */
public final class RequestInstant {

    private static final ThreadLocal<Instant> CURRENT = new ThreadLocal<>();

    private RequestInstant() {
    }

    /**
     * Start a request unless one is already running on the current thread.
     *
     * @return true if the caller owns the request instant and has to {@link #close()} it
     */
    public static boolean open() {
        return open(Instant.now());
    }

    static boolean open(final Instant instant) {
        if (CURRENT.get() != null) {
            return false;
        }
        CURRENT.set(instant);
        return true;
    }

    public static void close() {
        CURRENT.remove();
    }

    static Optional<Instant> get() {
        return Optional.ofNullable(CURRENT.get());
    }
}
