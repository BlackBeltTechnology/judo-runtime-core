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

import hu.blackbelt.judo.runtime.core.jetty.guice.JettyContainer;
import hu.blackbelt.osgi.filestore.api.FileStoreService;
import hu.blackbelt.osgi.filestore.security.api.TokenIssuer;
import hu.blackbelt.osgi.filestore.security.api.TokenValidator;
import hu.blackbelt.osgi.filestore.servlet.DownloadServlet;
import hu.blackbelt.osgi.filestore.servlet.FileStoreServletSettings;
import hu.blackbelt.osgi.filestore.servlet.UploadServlet;
import org.eclipse.jetty.ee10.servlet.ServletHolder;

import javax.inject.Inject;
import jakarta.servlet.http.HttpServlet;

/** Mounts {@code /<name>/upload} and {@code /<name>/download}. Both always require a token, as on Karaf. */
class FileStoreServlets {

    @Inject
    FileStoreServlets(final JettyContainer server, final FileStoreService files, final TokenValidator validator, final TokenIssuer issuer,
                      final JudoFileStoreModule.JudoFileStoreModuleConfiguration configuration) {
        final String upload = "/" + configuration.getName() + "/upload";
        final String download = "/" + configuration.getName() + "/download";
        mount(server, upload, new UploadServlet(files, validator, issuer, settings(configuration, upload)));
        mount(server, download, new DownloadServlet(files, validator, settings(configuration, download)));
    }

    private static void mount(final JettyContainer server, final String path, final HttpServlet servlet) {
        final ServletHolder holder = new ServletHolder(servlet);
        holder.setName(path);
        server.getServletContextHandler().addServlet(holder, path);
    }

    private static FileStoreServletSettings settings(final JudoFileStoreModule.JudoFileStoreModuleConfiguration configuration, final String path) {
        return FileStoreServletSettings.builder()
                .servletPath(path)
                .tokenRequired(true)
                .maxSize(configuration.getUploadMaxSize())
                .maxFileSize(configuration.getUploadMaxSize())
                .slowUploads(configuration.getSlowUploadDelay())
                .noDataTimeout(configuration.getUploadNoDataTimeout())
                .corsAllowOrigin(configuration.getCorsAllowOrigin())
                .corsAllowCredentials(configuration.isCorsAllowCredentials())
                .corsAllowHeaders(configuration.getCorsAllowHeaders())
                .corsExposeHeaders(configuration.getCorsExposeHeaders())
                .corsMaxAge(configuration.getCorsMaxAge())
                .corsPreflightErrorStatus(configuration.getCorsPreflightErrorStatus())
                .build();
    }
}
