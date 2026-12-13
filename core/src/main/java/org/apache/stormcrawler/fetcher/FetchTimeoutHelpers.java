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

package org.apache.stormcrawler.fetcher;

import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.storm.task.TopologyContext;
import org.apache.stormcrawler.Constants;
import org.apache.stormcrawler.Metadata;
import org.apache.stormcrawler.metrics.CrawlerMetrics;
import org.apache.stormcrawler.protocol.FetchTimeout;
import org.apache.stormcrawler.protocol.FetchTimeoutException;
import org.apache.stormcrawler.protocol.Protocol;
import org.apache.stormcrawler.util.ConfUtils;

/**
 * Enforces {@code fetcher.thread.timeout} on protocol calls (robots.txt lookup and fetch) for the
 * fetcher bolts.
 *
 * <p>When the timeout is off, or the protocol enforces it itself for the URL (see {@link
 * Protocol#supportsFetchTimeout(String, Metadata)}, true for the default okhttp protocol), the call
 * runs on the calling thread. Otherwise it runs on a helper thread and is abandoned there when the
 * deadline passes: the helper stays busy until the protocol gives up on its own, so the pool is
 * bounded ({@code fetcher.thread.timeout.helpers}) and a call that finds every helper busy fails at
 * once with {@link SaturatedException}. Helper threads are created on demand and released after a
 * minute of inactivity: with the default protocol none is ever created.
 *
 * <p>The bound is a {@link Semaphore} of in-flight calls in front of a queueing executor, not the
 * executor's own rejection: a worker hands its result back before it is back polling for work, so a
 * pool with a {@code SynchronousQueue} would reject the page fetch submitted right after the
 * robots.txt lookup whenever it is at its maximum. A permit is released exactly once, by whoever
 * wins the {@link Handoff}: the helper once the call has run, whether the caller is still waiting
 * for it or has given up, or the caller if it gave up before the helper took the call.
 *
 * <p>The deadline is the one of {@link FetchTimeout#secs(Map)}, clamped to the message timeout on
 * both paths.
 *
 * <p>For internal use only. Not part of StormCrawler's public API.
 */
public final class FetchTimeoutHelpers {

    /** Thrown when no helper thread is available to run a call with a timeout. */
    public static final class SaturatedException extends Exception {
        SaturatedException(String url) {
            super("No fetch helper available for " + url);
        }
    }

    /**
     * Decides who releases the permit of a call: the helper which runs it, or the caller which
     * abandons it before it ran. {@link Future#cancel} alone cannot tell: it succeeds until the
     * call returns, also once {@link java.util.concurrent.FutureTask#run} is past its own check and
     * about to invoke the call, so a flag set by the call would still be unset while the call is on
     * its way. A single state moved by a compare-and-set settles it: exactly one side wins.
     */
    static final class Handoff {
        private static final int PENDING = 0;
        private static final int RUNNING = 1;
        private static final int ABANDONED = 2;

        private final AtomicInteger state = new AtomicInteger(PENDING);

        /** Called by the helper before the call: false if the caller abandoned it, so don't run. */
        boolean startedByHelper() {
            return state.compareAndSet(PENDING, RUNNING);
        }

        /** Called by the caller at the deadline: true if the helper never took the call. */
        boolean abandonedByCaller() {
            return state.compareAndSet(PENDING, ABANDONED);
        }
    }

    private final long timeoutSecs;
    private final ExecutorService helpers;

    /** The pool bound: also the number of permits. */
    private final int bound;

    /**
     * The platform pool, null when the helpers are virtual threads ({@code
     * fetcher.virtual.threads}).
     */
    private final ThreadPoolExecutor platformPool;

    /** Calls currently running and the most there ever were: tracked for virtual helpers. */
    private final AtomicInteger running = new AtomicInteger();

    private final AtomicInteger peak = new AtomicInteger();

    /** One permit per helper: a call runs only if it gets one, and holds it until it completes. */
    private final Semaphore permits;

    /**
     * @param conf the bolt configuration
     * @param defaultMaxHelpers pool bound used unless {@code fetcher.thread.timeout.helpers} is set
     * @param threadNamePrefix prefix of the helper thread names
     */
    public FetchTimeoutHelpers(
            Map<String, Object> conf, int defaultMaxHelpers, String threadNamePrefix) {
        this.timeoutSecs = FetchTimeout.secs(conf);
        final int maxHelpers =
                ConfUtils.getInt(
                        conf, Constants.FETCH_TIMEOUT_HELPERS_PARAM_KEY, defaultMaxHelpers);
        final AtomicInteger helperNum = new AtomicInteger();
        this.bound = Math.max(1, maxHelpers);
        this.permits = new Semaphore(bound);
        if (ConfUtils.getBoolean(conf, "fetcher.virtual.threads", false)) {
            // a virtual thread per call: the permits alone bound the calls in flight
            this.platformPool = null;
            this.helpers =
                    Executors.newThreadPerTaskExecutor(
                            Thread.ofVirtual().name(threadNamePrefix, 1).factory());
            return;
        }
        // core == max so a thread is started for every call while fewer than the bound exist;
        // the queue only ever holds a call whose helper is between two tasks
        this.platformPool =
                new ThreadPoolExecutor(
                        bound,
                        bound,
                        60L,
                        TimeUnit.SECONDS,
                        new LinkedBlockingQueue<>(),
                        r -> {
                            Thread t =
                                    new Thread(r, threadNamePrefix + helperNum.incrementAndGet());
                            t.setDaemon(true);
                            return t;
                        });
        this.platformPool.allowCoreThreadTimeOut(true);
        this.helpers = this.platformPool;
    }

    /** Registers the {@code fetchhelpers} gauge: number of helpers busy with a call. */
    public void registerMetrics(TopologyContext context, Map<String, Object> conf, int bucketSecs) {
        CrawlerMetrics.registerGauge(context, conf, "fetchhelpers", this::busy, bucketSecs);
    }

    /** Number of calls in flight on the helpers, abandoned ones included. */
    int busy() {
        return bound - permits.availablePermits();
    }

    /** Whether a timeout is configured at all. */
    boolean enabled() {
        return timeoutSecs > 0;
    }

    /** Timeout in seconds, -1 when disabled. */
    long timeoutSecs() {
        return timeoutSecs;
    }

    /** Pool bound. */
    public int maxHelpers() {
        return bound;
    }

    /** Largest number of helper threads ever alive. */
    public int largestPoolSize() {
        return platformPool != null ? platformPool.getLargestPoolSize() : peak.get();
    }

    /**
     * Runs a protocol call under the timeout.
     *
     * @param call the robots.txt lookup or the fetch
     * @param protocol the protocol the call goes to
     * @param url the URL being fetched, or whose robots.txt is looked up
     * @param metadata the metadata of that URL, possibly null
     * @throws SaturatedException when every helper is busy
     * @throws FetchTimeoutException when the deadline passed
     * @throws Exception the protocol's own exception
     */
    public <T> T call(Callable<T> call, Protocol protocol, String url, Metadata metadata)
            throws Exception {
        if (timeoutSecs <= 0 || protocol.supportsFetchTimeout(url, metadata)) {
            return call.call();
        }
        if (!permits.tryAcquire()) {
            throw new SaturatedException(url);
        }
        final Handoff handoff = new Handoff();
        final Future<T> future;
        try {
            future =
                    helpers.submit(
                            () -> {
                                if (!handoff.startedByHelper()) {
                                    // abandoned at the deadline before it ran: the caller has
                                    // released the permit and is not waiting for a result
                                    return null;
                                }
                                final int now = running.incrementAndGet();
                                peak.accumulateAndGet(now, Math::max);
                                try {
                                    return call.call();
                                } finally {
                                    running.decrementAndGet();
                                    permits.release();
                                }
                            });
        } catch (RejectedExecutionException e) {
            // shut down
            permits.release();
            throw new SaturatedException(url);
        }
        try {
            return future.get(timeoutSecs, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            // a courtesy for protocols which do honour interruption
            future.cancel(true);
            if (handoff.abandonedByCaller()) {
                permits.release();
            }
            throw new FetchTimeoutException(url, timeoutSecs);
        } catch (CancellationException e) {
            throw new Exception("Fetch cancelled for " + url);
        } catch (ExecutionException e) {
            // unwrap the real cause so the bolts' classification sees it
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new Exception(cause);
        }
    }

    public void shutdown() {
        helpers.shutdownNow();
    }
}
