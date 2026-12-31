package hu.blackbelt.judo.runtime.core.jaxrs.cxf.server.guice.providers;


import org.apache.cxf.ext.logging.event.DefaultLogEventMapper;
import org.apache.cxf.ext.logging.event.LogEvent;
import org.apache.cxf.message.ExchangeImpl;
import org.apache.cxf.message.Message;
import org.apache.cxf.message.MessageImpl;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class HeaderMaskingEventSenderTest {

    private final List<LogEvent> sent = new ArrayList<>();
    private final HeaderMaskingEventSender sender = new HeaderMaskingEventSender(sent::add);

    @Test
    void valuesOfSensitiveHeadersAreMasked() {
        for (final String name : List.of("Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie", "X-Token")) {
            for (final String sentAs : List.of(name, name.toLowerCase(), name.toUpperCase())) {
                assertEquals("***", log(sentAs, "secret").get(sentAs), sentAs);
            }
        }
    }

    @Test
    void otherHeadersAreLogged() {
        assertEquals("application/json", log("Content-Type", "application/json").get("Content-Type"));
    }

    @Test
    void eventWithoutHeaders() {
        sender.send(new LogEvent());

        assertNull(sent.get(0).getHeaders());
    }

    @Test
    void requestIsNotChanged() {
        final Map<String, List<String>> headers = new TreeMap<>();
        headers.put("authorization", Collections.singletonList("Bearer secret"));

        send(headers);

        assertEquals(Collections.singletonList("Bearer secret"), headers.get("authorization"));
    }

    private Map<String, String> log(final String name, final String value) {
        send(Collections.singletonMap(name, Collections.singletonList(value)));
        return sent.get(sent.size() - 1).getHeaders();
    }

    private void send(final Map<String, List<String>> headers) {
        final Message message = new MessageImpl();
        message.setExchange(new ExchangeImpl());
        message.put(Message.PROTOCOL_HEADERS, headers);
        sender.send(new DefaultLogEventMapper().map(message, Collections.emptySet()));
    }
}
