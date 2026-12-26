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

import lombok.*;

import java.time.*;
import java.util.function.Supplier;

/**
 * Current timestamp in UTC. Stored timestamps are UTC by convention and are serialized as such, so unlike
 * {@link CurrentDateProvider} and {@link CurrentTimeProvider} this does not depend on any configured time zone.
 */
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class CurrentTimestampProvider implements Supplier<LocalDateTime> {

    /**
     * Not used, kept for callers that still configure it: timestamps are stored in UTC.
     */
    @Builder.Default
    @Setter
    private ZoneId zoneId = ZoneId.systemDefault();

    @Override
    public LocalDateTime get() {
        return LocalDateTime.now(ZoneOffset.UTC);
    }
}
