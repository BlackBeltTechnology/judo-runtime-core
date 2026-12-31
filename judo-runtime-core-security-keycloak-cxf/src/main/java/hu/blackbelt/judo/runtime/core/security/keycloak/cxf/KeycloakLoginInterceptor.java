package hu.blackbelt.judo.runtime.core.security.keycloak.cxf;

/*-
 * #%L
 * JUDO Services Keycloak Security for CXF
 * %%
 * Copyright (C) 2018 - 2023 BlackBelt Technology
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

import hu.blackbelt.judo.dao.api.ValidationResult;
import hu.blackbelt.judo.dispatcher.api.JudoPrincipal;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.keycloak.AttributeBinding;
import hu.blackbelt.judo.meta.keycloak.runtime.KeycloakModel;
import hu.blackbelt.judo.runtime.core.exception.AuthenticationRequiredException;
import hu.blackbelt.judo.runtime.core.security.OpenIdConfigurationProvider;
import hu.blackbelt.judo.runtime.core.security.RealmExtractor;
import hu.blackbelt.judo.tatami.core.TransformationTraceService;
import lombok.Builder;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.cxf.interceptor.Interceptor;
import org.apache.cxf.interceptor.security.AuthenticationException;
import org.apache.cxf.message.Message;
import org.apache.cxf.phase.AbstractPhaseInterceptor;
import org.apache.cxf.phase.Phase;
import org.apache.cxf.security.SecurityContext;
import org.eclipse.emf.common.util.ECollections;
import org.eclipse.emf.common.util.EMap;
import org.eclipse.emf.ecore.EAttribute;
import org.eclipse.emf.ecore.EClass;
import org.osgi.service.component.annotations.*;
import org.slf4j.MDC;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Slf4j
public class KeycloakLoginInterceptor extends AbstractPhaseInterceptor<Message> {

    private static final String AUTHORIZATION = "Authorization";
    private static final String BEARER = "Bearer";
    private static final String CLIENT_CLAIM = "azp";
    private static final String USERNAME_CLAIM = "preferred_username";

    RealmExtractor realmExtractor;

    AsmModel asmModel;

    OpenIdConfigurationProvider openIdConfigurationProvider;

    TransformationTraceService transformationTraceService;

    private String authServerUrl;

    private final Map<String, KeycloakTokenVerifier> tokenVerifiers = new ConcurrentHashMap<>();

    public KeycloakLoginInterceptor() {
        super(Phase.UNMARSHAL);
    }

    private AsmUtils asmUtils;


    private Map<String, String> clientToActorMap;

    @Builder
    public KeycloakLoginInterceptor(
            @NonNull RealmExtractor realmExtractor,
            @NonNull AsmModel asmModel,
            @NonNull OpenIdConfigurationProvider openIdConfigurationProvider,
            @NonNull TransformationTraceService transformationTraceService,
            Map<String, String> clientToActorMap) {
        super(Phase.UNMARSHAL);
        this.realmExtractor = realmExtractor;
        this.asmModel = asmModel;
        this.openIdConfigurationProvider = openIdConfigurationProvider;
        this.transformationTraceService = transformationTraceService;
        this.authServerUrl = openIdConfigurationProvider.getServerUrl();
        this.clientToActorMap = clientToActorMap;
        asmUtils = new AsmUtils(asmModel.getResourceSet());
    }

    public void handleMessage(final Message message) {
        HttpServletRequest request = (HttpServletRequest) message.get("HTTP.REQUEST");
        final Optional<EClass> actorType = realmExtractor.extractActorType(request);

        final Optional<String> realm = actorType.isPresent() ? actorType.map(a -> AsmUtils.getExtensionAnnotationValue(a, "realm", false).orElse(null)) : Optional.empty();
        if (realm.isPresent()) {
            final Optional<String> bearerToken = extractBearerToken(request);
            if (bearerToken != null && bearerToken.isPresent()) {
                try {
                    final Map<String, Object> token = tokenVerifiers
                            .computeIfAbsent(realm.get(), name -> new KeycloakTokenVerifier(authServerUrl, name))
                            .verify(bearerToken.get());

                    // map token (Keycloak) data to actor attributes
                    final EMap<String, EAttribute> mapping = ECollections.asEMap(actorType.get().getEAllAttributes().stream()
                            .collect(Collectors.toMap(claim -> ((AttributeBinding) transformationTraceService.getDescendantOfInstanceByModelType(asmModel.getName(), KeycloakModel.class, claim).get(0)).getAttributeName(), claim -> claim)));
                    // username is added to token as preferred_username by Keycloak
                    final EAttribute usernameClaim = mapping.get("username");
                    if (usernameClaim != null && "USERNAME".equals(AsmUtils.getExtensionAnnotationValue(usernameClaim, "claim", true).orElse("-"))) {
                        mapping.put(USERNAME_CLAIM, usernameClaim);
                    }
                    final Map<String, Object> attributes = attributes(token, mapping);

                    final String resolvedClient = resolveClient((String) token.get(CLIENT_CLAIM));

                    final String username = (String) token.get(USERNAME_CLAIM);
                    MDC.put("user", username);
                    message.put(SecurityContext.class, KeycloakSecurityContext.builder()
                            .userPrincipal(JudoPrincipal.builder()
                                    .name(username)
                                    .realm(realm.get())
                                    .client(resolvedClient)
                                    .attributes(Collections.unmodifiableMap(attributes))
                                    .build())
                            .build());
                } catch (KeycloakTokenVerifier.InvalidTokenException ex) {
                    log.info("Authentication failed: {}", ex.getMessage());
                    if (ex.isOutsideValidity()) {
                        throw new AuthenticationRequiredException(ValidationResult.builder()
                                .code("ACCESS_TOKEN_EXPIRED")
                                .level(ValidationResult.Level.ERROR)
                                .build());
                    }
                    throw new AuthenticationException("Authentication failed");
                } catch (RuntimeException ex) {
                    log.error("Authentication failed", ex);
                    throw new AuthenticationException("Authentication failed");
                }
            }
        }
    }

    /**
     * Claims by the name of the attribute they are mapped to, the other claims by their own name.
     */
    static Map<String, Object> attributes(final Map<String, Object> token, final EMap<String, EAttribute> mapping) {
        final Map<String, Object> attributes = new HashMap<>(token);
        attributes.keySet().removeAll(mapping.keySet());
        token.forEach((claim, value) -> {
            if (mapping.containsKey(claim)) {
                attributes.put(mapping.get(claim).getName(), value);
            }
        });
        // the actor has to be the user the principal is named after, also if the token has a claim "username"
        if (mapping.containsKey(USERNAME_CLAIM) && token.containsKey(USERNAME_CLAIM)) {
            attributes.put(mapping.get(USERNAME_CLAIM).getName(), token.get(USERNAME_CLAIM));
        }
        return attributes;
    }

    private static Optional<String> extractBearerToken(final HttpServletRequest httpServletRequest) {
        final String authorization = httpServletRequest.getHeader(AUTHORIZATION);
        if (authorization != null) {
            if (authorization.toLowerCase().startsWith(BEARER.toLowerCase() + " ")) {
                return Optional.of(authorization.substring(BEARER.length() + 1));
            } else {
                log.warn("Authorization is not a " + BEARER + " token");
                return Optional.empty();
            }
        } else {
            return Optional.empty();
        }
    }

    private String resolveClient(final String clientName) {
        final String normalized = convertClientToActorName(clientName);
        if (clientToActorMap != null && normalized != null && clientToActorMap.containsKey(normalized)) {
            return clientToActorMap.get(normalized);
        }
        return normalized;
    }

    private static String convertClientToActorName(final String clientName) {
        return clientName != null ? clientName.replaceAll("-", ".").trim() : null;
    }
}
