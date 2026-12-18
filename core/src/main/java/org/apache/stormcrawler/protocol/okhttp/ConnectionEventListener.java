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

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import okhttp3.Call;
import okhttp3.Connection;
import okhttp3.EventListener;
import okhttp3.Handshake;
import org.slf4j.LoggerFactory;

/**
 * Records what it cost a call to get a connection: the time spent resolving the host name, whether
 * the connection came from the pool and the time spent in the TLS handshake. OkHttp creates one
 * listener per call. The results go into a map shared with {@link HttpProtocol}, keyed by the call,
 * which copies them into the response metadata.
 *
 * <p>OkHttp calls {@link #connectionAcquired} for every call, while {@link #connectStart} only
 * fires when it opens a new socket. A call which acquires a connection without connecting first
 * reuses one from the pool, or shares an HTTP/2 connection with other calls.
 */
class ConnectionEventListener extends EventListener {

    private static final org.slf4j.Logger LOG =
            LoggerFactory.getLogger(ConnectionEventListener.class);

    /** What one call reported. A field stays null when its event did not happen. */
    static final class ConnectionStats {
        volatile Long dnsMillis;
        volatile Boolean reused;
        volatile Long tlsMillis;
    }

    private final Map<String, ConnectionStats> statsByCall;

    // OkHttp 5 can race connection attempts on its own threads, hence volatile
    private volatile long dnsStartNanos;
    private volatile long tlsStartNanos;

    /** Whether a socket was opened since the last connection was acquired. */
    private volatile boolean connected;

    ConnectionEventListener(final Map<String, ConnectionStats> statsByCall) {
        this.statsByCall = statsByCall;
    }

    private ConnectionStats stats(Call call) {
        return statsByCall.computeIfAbsent(call.toString(), k -> new ConnectionStats());
    }

    private static long millisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    @Override
    public void dnsStart(Call call, String domainName) {
        dnsStartNanos = System.nanoTime();
    }

    @Override
    public void dnsEnd(Call call, String domainName, List<InetAddress> inetAddressList) {
        final long timeSpent = millisSince(dnsStartNanos);
        LOG.debug("DNS resolution for {} took {} millisecs", domainName, timeSpent);
        stats(call).dnsMillis = timeSpent;
    }

    @Override
    public void connectStart(Call call, InetSocketAddress inetSocketAddress, Proxy proxy) {
        connected = true;
    }

    @Override
    public void secureConnectStart(Call call) {
        tlsStartNanos = System.nanoTime();
    }

    @Override
    public void secureConnectEnd(Call call, Handshake handshake) {
        final long timeSpent = millisSince(tlsStartNanos);
        LOG.debug("TLS handshake for {} took {} millisecs", call.request().url(), timeSpent);
        stats(call).tlsMillis = timeSpent;
    }

    /**
     * A call can acquire more than one connection, for instance when a pooled connection turns out
     * to be stale and the call retries on a new one. The last acquisition is the one which served
     * the response, so it overwrites the earlier ones.
     */
    @Override
    public void connectionAcquired(Call call, Connection connection) {
        stats(call).reused = !connected;
        connected = false;
    }
}
