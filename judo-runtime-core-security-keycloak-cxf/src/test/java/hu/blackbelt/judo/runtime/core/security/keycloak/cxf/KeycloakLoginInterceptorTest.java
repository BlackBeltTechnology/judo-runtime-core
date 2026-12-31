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
import hu.blackbelt.judo.runtime.core.exception.AuthenticationRequiredException;
import hu.blackbelt.judo.runtime.core.security.OpenIdConfigurationProvider;
import hu.blackbelt.judo.tatami.core.TransformationTraceService;
import org.apache.cxf.interceptor.security.AuthenticationException;
import org.apache.cxf.message.Message;
import org.apache.cxf.message.MessageImpl;
import org.apache.cxf.security.SecurityContext;
import org.eclipse.emf.ecore.EClass;
import org.eclipse.emf.ecore.EPackage;
import org.eclipse.emf.ecore.EcoreFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.servlet.http.HttpServletRequest;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6564
 */
class KeycloakLoginInterceptorTest {

    private TestRealm realm;
    private KeycloakLoginInterceptor interceptor;

    @BeforeEach
    void start() throws Exception {
        realm = new TestRealm();
        final AsmModel asmModel = AsmModel.buildAsmModel().build();
        final EPackage model = EcoreFactory.eINSTANCE.createEPackage();
        model.setName("test");
        asmModel.addContent(model);
        final EClass actor = EcoreFactory.eINSTANCE.createEClass();
        actor.setName("Actor");
        model.getEClassifiers().add(actor);
        AsmUtils.addExtensionAnnotation(actor, "realm", "r");
        interceptor = KeycloakLoginInterceptor.builder()
                .realmExtractor(request -> Optional.of(actor))
                .asmModel(asmModel)
                .openIdConfigurationProvider(stub(OpenIdConfigurationProvider.class, Map.of("getServerUrl", realm.serverUrl())))
                .transformationTraceService(stub(TransformationTraceService.class, Map.of()))
                .clientToActorMap(Map.of("test.Actor", "test.Mapped"))
                .build();
    }

    @AfterEach
    void stop() {
        realm.close();
    }

    @Test
    void validToken() {
        final JudoPrincipal principal = (JudoPrincipal) handle("Bearer " + realm.token("email", "a@b.hu")).get(SecurityContext.class).getUserPrincipal();

        assertEquals("admin", principal.getName());
        assertEquals("r", principal.getRealm());
        assertEquals("test.Mapped", principal.getClient());
        assertEquals("a@b.hu", principal.getAttributes().get("email"));
    }

    @Test
    void expiredToken() {
        final AuthenticationRequiredException ex = assertThrows(AuthenticationRequiredException.class, () -> handle("Bearer " + realm.token("exp", 1)));
        assertEquals("ACCESS_TOKEN_EXPIRED", ((ValidationResult) ex.getDetails()).getCode());
    }

    @Test
    void forgedToken() {
        assertThrows(AuthenticationException.class, () -> handle("Bearer "
                + TestRealm.token("RS256", "SHA256withRSA", "k1", TestRealm.rsa().getPrivate(), TestRealm.claims())));
    }

    @Test
    void keycloakNotAvailableAtFirst() {
        realm.available = false;
        assertThrows(AuthenticationException.class, () -> handle("Bearer " + realm.token()));
        realm.available = true;
        assertEquals("admin", handle("Bearer " + realm.token()).get(SecurityContext.class).getUserPrincipal().getName());
    }

    @Test
    void noToken() {
        assertNull(handle(null).get(SecurityContext.class));
        assertNull(handle("Basic YTpi").get(SecurityContext.class));
    }

    private Message handle(final String authorization) {
        final Message message = new MessageImpl();
        message.put("HTTP.REQUEST", stub(HttpServletRequest.class, authorization != null ? Map.of("getHeader", authorization) : Map.of()));
        interceptor.handleMessage(message);
        return message;
    }

    @SuppressWarnings("unchecked")
    private static <T> T stub(final Class<T> type, final Map<String, Object> results) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, arguments) -> results.get(method.getName()));
    }
}
