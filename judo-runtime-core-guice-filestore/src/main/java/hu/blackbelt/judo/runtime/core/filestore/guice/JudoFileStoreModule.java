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

import com.google.inject.AbstractModule;
import com.google.inject.Provider;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import hu.blackbelt.osgi.filestore.api.FileStoreService;
import hu.blackbelt.osgi.filestore.filesystem.FileSystemFileStoreService;
import hu.blackbelt.osgi.filestore.rdbms.RdbmsFileStoreService;
import hu.blackbelt.osgi.filestore.s3.S3FileStoreService;
import hu.blackbelt.osgi.filestore.security.DefaultKeyProvider;
import hu.blackbelt.osgi.filestore.security.DefaultTokenIssuer;
import hu.blackbelt.osgi.filestore.security.DefaultTokenValidator;
import hu.blackbelt.osgi.filestore.security.KeyProvider;
import hu.blackbelt.osgi.filestore.security.api.TokenIssuer;
import hu.blackbelt.osgi.filestore.security.api.TokenValidator;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;
import org.apache.sling.commons.mime.MimeTypeService;

import javax.sql.DataSource;
import java.io.IOException;
import java.util.Locale;

/**
 * File store of an application: {@link FileStoreService}, issuer and validator of the upload and download tokens, and the
 * servlets {@code /<name>/upload} and {@code /<name>/download} on the web server of {@code JudoJettyModule}.
 * <p>
 * Without a type there is no store and there are no servlets. The tokens are still available, as on Karaf.
 */
public class JudoFileStoreModule extends AbstractModule {

    /** Seconds. Default of the OSGi component, Karaf does not change it. */
    private static final int ALLOWED_CLOCK_SKEW = 60;

    private final JudoFileStoreModuleConfiguration configuration;

    public JudoFileStoreModule(@NonNull final JudoFileStoreModuleConfiguration configuration) {
        this.configuration = configuration;
    }

    /** The defaults are those of Karaf. */
    @Value
    @Builder
    public static class JudoFileStoreModuleConfiguration {

        /** Name of the model. It is part of the paths, the tokens, the URLs and the name of the table. */
        @NonNull
        String name;

        /** null: no file store. */
        FileStoreType type;

        /** Only for {@link FileStoreType#FILESYSTEM}, null or empty: {@code file-store} in the home directory of the user. */
        String directory;

        String s3Bucket;
        @Builder.Default
        String s3Region = "us-east-1";
        String s3AccessKey;
        String s3SecretKey;
        /** URL of a service other than AWS. */
        String s3Endpoint;

        /** JWT signature algorithm of the tokens. */
        @Builder.Default
        String tokenAlgorithm = "HS512";
        /** BASE64 coded, for HMAC algorithms. Without it the tokens are valid only until the next start. */
        String tokenSecret;
        /** BASE64 coded JSON of the key pair, for RSA and EC algorithms. */
        String tokenKeys;
        /** Minutes. */
        @Builder.Default
        int tokenExpiry = 1440;

        /** Bytes. */
        @Builder.Default
        long uploadMaxSize = 52428800;
        /** Milliseconds. */
        @Builder.Default
        int slowUploadDelay = 0;
        /** Milliseconds. */
        @Builder.Default
        int uploadNoDataTimeout = 20000;

        @Builder.Default
        String corsAllowOrigin = "*";
        @Builder.Default
        boolean corsAllowCredentials = true;
        @Builder.Default
        String corsAllowHeaders = "Content-Type,Origin,Accept,Authorization";
        @Builder.Default
        String corsExposeHeaders = "Content-Disposition,Content-Type";
        @Builder.Default
        int corsMaxAge = -1;
        @Builder.Default
        int corsPreflightErrorStatus = 400;
    }

    @Override
    protected void configure() {
        bind(JudoFileStoreModuleConfiguration.class).toInstance(configuration);
        if (configuration.getType() == null) {
            return;
        }
        switch (configuration.getType()) {
            case FILESYSTEM -> bind(FileStoreService.class).toProvider(filesystem(getProvider(MimeTypeService.class))).in(Singleton.class);
            case RDBMS -> bind(FileStoreService.class).toProvider(rdbms(getProvider(MimeTypeService.class), getProvider(DataSource.class))).in(Singleton.class);
            case S3 -> bind(FileStoreService.class).toProvider(s3(getProvider(MimeTypeService.class))).in(Singleton.class);
        }
        bind(FileStoreServlets.class).asEagerSingleton();
    }

    private Provider<FileStoreService> filesystem(final Provider<MimeTypeService> mimeTypes) {
        return () -> new FileSystemFileStoreService(mimeTypes.get(), protocol(), configuration.getDirectory());
    }

    private Provider<FileStoreService> rdbms(final Provider<MimeTypeService> mimeTypes, final Provider<DataSource> dataSource) {
        return () -> {
            // here and not in the two users: one of them converts with the language of the JVM
            final String table = ("STORE_" + configuration.getName()).toUpperCase(Locale.ROOT);
            FileStoreTable.createIfMissing(dataSource.get(), table);
            return new RdbmsFileStoreService(dataSource.get(), mimeTypes.get(), protocol(), table);
        };
    }

    private Provider<FileStoreService> s3(final Provider<MimeTypeService> mimeTypes) {
        return () -> new S3FileStoreService(mimeTypes.get(), protocol(), configuration.getS3Bucket(), configuration.getS3Region(),
                configuration.getS3AccessKey(), configuration.getS3SecretKey(), configuration.getS3Endpoint());
    }

    private String protocol() {
        return configuration.getName() + "store";
    }

    @Provides
    @Singleton
    KeyProvider tokenKey() {
        return new DefaultKeyProvider(configuration.getTokenAlgorithm(), configuration.getTokenSecret(), configuration.getTokenKeys());
    }

    @Provides
    @Singleton
    TokenIssuer tokenIssuer(final KeyProvider key) {
        return new DefaultTokenIssuer(key, configuration.getTokenAlgorithm(), configuration.getName(), configuration.getName() + "-", configuration.getTokenExpiry());
    }

    @Provides
    @Singleton
    TokenValidator tokenValidator(final KeyProvider key) {
        return new DefaultTokenValidator(key, configuration.getTokenAlgorithm(), configuration.getName(), configuration.getName() + "-", configuration.getTokenExpiry(), ALLOWED_CLOCK_SKEW);
    }

    @Provides
    @Singleton
    MimeTypeService mimeTypes() throws IOException {
        return new MimeTypes();
    }
}
