package hu.blackbelt.judo.runtime.core.dao.rdbms;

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

import javax.sql.DataSource;
import java.time.ZoneId;

public interface Dialect {

    String getName();

    String getDualTable();

    /**
     * Prepare the database for converting timestamps between UTC and the given zone. It is called once, when the DAO is
     * created, before the first query.
     *
     * @param dataSource data source of the DAO
     * @param zoneId     time zone of expressions, see {@link hu.blackbelt.judo.runtime.core.PlatformTimeZone}
     */
    default void prepareTimeZone(DataSource dataSource, ZoneId zoneId) {
    }

}
