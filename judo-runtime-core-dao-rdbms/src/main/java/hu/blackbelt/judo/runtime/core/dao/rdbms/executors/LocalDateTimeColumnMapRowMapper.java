package hu.blackbelt.judo.runtime.core.dao.rdbms.executors;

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

import org.springframework.jdbc.core.ColumnMapRowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;

/**
 * Reads timestamp columns as {@link LocalDateTime}. Stored timestamps are UTC without a zone, but
 * {@link Timestamp} interprets them in the JVM time zone and moves values falling in its daylight saving gap by an hour.
 */
class LocalDateTimeColumnMapRowMapper extends ColumnMapRowMapper {

    @Override
    protected Object getColumnValue(final ResultSet rs, final int index) throws SQLException {
        final Object value = super.getColumnValue(rs, index);
        if (value instanceof Timestamp) {
            try {
                return rs.getObject(index, LocalDateTime.class);
            } catch (SQLException ex) {
                // PostgreSQL driver refuses it for timestamptz columns. They cannot be recognized by their SQL type, and
                // asking for the type name queries the database catalog for each computed column.
                return value;
            }
        }
        return value;
    }
}
