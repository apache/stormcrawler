/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.stormcrawler.protocol.okhttp;

import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.apache.storm.Config;
import org.apache.stormcrawler.Metadata;
import org.apache.stormcrawler.protocol.ProtocolResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Checks the connection metrics {@link HttpProtocol} reports for each fetch: whether the connection
 * came from the pool and how long the TLS handshake took.
 */
class HttpProtocolConnectionMetricsTest {

    private static final String REUSED = "metrics.connection.reused";

    private static final String TLS_TIME = "metrics.tls.handshake.msec";

    private static final String KEYSTORE_PASSWORD = "changeit";

    private WireMockServer server;

    private HttpProtocol protocol;

    @BeforeEach
    void startServer() throws Exception {
        final Path keystoreFile = Files.createTempFile("wiremock-keystore", ".p12");
        keystoreFile.toFile().deleteOnExit();
        try (InputStream in = getClass().getResourceAsStream("/ssl/localhost.p12")) {
            Files.copy(in, keystoreFile, StandardCopyOption.REPLACE_EXISTING);
        }
        server =
                new WireMockServer(
                        WireMockConfiguration.options()
                                .dynamicPort()
                                .dynamicHttpsPort()
                                .keystorePath(keystoreFile.toAbsolutePath().toString())
                                .keystorePassword(KEYSTORE_PASSWORD)
                                .keyManagerPassword(KEYSTORE_PASSWORD)
                                .keystoreType("PKCS12")
                                .notifier(new ConsoleNotifier(false)));
        server.start();
        server.stubFor(any(anyUrl()).willReturn(ok("Success!")));

        final Config conf = new Config();
        conf.put("http.agent.name", "test");
        conf.put("http.trust.everything", true);
        protocol = new HttpProtocol();
        protocol.configure(conf);
    }

    @AfterEach
    void stopServer() {
        protocol.cleanup();
        server.stop();
    }

    @Test
    void secondHttpFetchReusesTheConnection() throws Exception {
        final String base = "http://localhost:" + server.port();

        final Metadata first = fetch(base + "/first");
        assertEquals("0", first.getFirstValue(REUSED), "the first fetch opens a connection");
        assertNull(first.getFirstValue(TLS_TIME), "there is no handshake over http://");

        final Metadata second = fetch(base + "/second");
        assertEquals("1", second.getFirstValue(REUSED), "the second fetch takes it from the pool");
    }

    @Test
    void handshakeIsTimedOnlyForANewTlsConnection() throws Exception {
        final String base = "https://localhost:" + server.httpsPort();

        final Metadata first = fetch(base + "/first");
        assertEquals("0", first.getFirstValue(REUSED));
        final String tlsTime = first.getFirstValue(TLS_TIME);
        assertNotNull(tlsTime, "a new TLS connection reports its handshake time");
        Long.parseLong(tlsTime);

        final Metadata second = fetch(base + "/second");
        assertEquals("1", second.getFirstValue(REUSED));
        assertNull(second.getFirstValue(TLS_TIME), "a pooled connection needs no handshake");
    }

    private Metadata fetch(String url) throws Exception {
        final ProtocolResponse response = protocol.getProtocolOutput(url, new Metadata());
        assertEquals(200, response.getStatusCode());
        return response.getMetadata();
    }
}
