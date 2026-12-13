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

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.stormcrawler.Constants;
import org.apache.stormcrawler.Metadata;
import org.apache.stormcrawler.protocol.DummyProtocol;
import org.apache.stormcrawler.protocol.FetchTimeoutException;
import org.apache.stormcrawler.protocol.Protocol;
import org.apache.stormcrawler.protocol.StuckProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 20, unit = TimeUnit.SECONDS)
class FetchTimeoutHelpersTest {

    /** A protocol which claims to enforce the timeout itself. */
    private static final Protocol SELF_TIMING =
            new DummyProtocol() {
                @Override
                public boolean supportsFetchTimeout(String url, Metadata metadata) {
                    return true;
                }
            };

    private static final Protocol PLAIN = new DummyProtocol();

    private FetchTimeoutHelpers helpers;

    private static Map<String, Object> conf(long timeoutSecs, Integer maxHelpers) {
        Map<String, Object> conf = new HashMap<>();
        conf.put(Constants.FETCH_TIMEOUT_PARAM_KEY, timeoutSecs);
        if (maxHelpers != null) {
            conf.put(Constants.FETCH_TIMEOUT_HELPERS_PARAM_KEY, maxHelpers);
        }
        return conf;
    }

    private FetchTimeoutHelpers helpers(long timeoutSecs, Integer maxHelpers) {
        helpers = new FetchTimeoutHelpers(conf(timeoutSecs, maxHelpers), 4, "test-helper-");
        return helpers;
    }

    @AfterEach
    void shutdown() {
        if (helpers != null) {
            helpers.shutdown();
        }
    }

    @Test
    void disabledRunsOnTheCallingThread() throws Exception {
        FetchTimeoutHelpers h = helpers(-1, null);
        Assertions.assertFalse(h.enabled());
        Thread caller = Thread.currentThread();
        Thread ran = h.call(Thread::currentThread, PLAIN, "http://a.net/", null);
        Assertions.assertSame(caller, ran);
        Assertions.assertEquals(0, h.largestPoolSize());
    }

    @Test
    void protocolEnforcingTheTimeoutRunsOnTheCallingThread() throws Exception {
        FetchTimeoutHelpers h = helpers(1, null);
        Assertions.assertTrue(h.enabled());
        Assertions.assertEquals(1, h.timeoutSecs());
        Thread ran = h.call(Thread::currentThread, SELF_TIMING, "http://a.net/", null);
        Assertions.assertSame(Thread.currentThread(), ran);
        Assertions.assertEquals(0, h.largestPoolSize());
    }

    @Test
    void otherProtocolsRunOnAHelperAndReturnTheResult() throws Exception {
        FetchTimeoutHelpers h = helpers(5, null);
        Thread ran = h.call(Thread::currentThread, PLAIN, "http://a.net/", null);
        Assertions.assertNotSame(Thread.currentThread(), ran);
        Assertions.assertTrue(ran.getName().startsWith("test-helper-"), ran.getName());
        Assertions.assertTrue(ran.isDaemon());
        Assertions.assertEquals(1, h.largestPoolSize());
    }

    @Test
    void virtualHelpersRunCallsOnVirtualThreadsAndKeepTheBound() throws Exception {
        Map<String, Object> conf = conf(5, 2);
        conf.put("fetcher.virtual.threads", true);
        helpers = new FetchTimeoutHelpers(conf, 4, "test-helper-");
        Thread ran = helpers.call(Thread::currentThread, PLAIN, "http://a.net/", null);
        Assertions.assertTrue(ran.isVirtual());
        Assertions.assertTrue(ran.getName().startsWith("test-helper-"), ran.getName());
        Assertions.assertEquals(2, helpers.maxHelpers());
        Assertions.assertEquals(1, helpers.largestPoolSize());

        // both permits held by calls blocked until released: a third call is refused at once
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(2);
        java.util.concurrent.Callable<Object> blocker =
                () -> {
                    started.countDown();
                    release.await();
                    return null;
                };
        FetchTimeoutHelpers h = helpers;
        Thread t1 = new Thread(() -> callQuietly(h, blocker));
        Thread t2 = new Thread(() -> callQuietly(h, blocker));
        t1.start();
        t2.start();
        started.await();
        Assertions.assertThrows(
                FetchTimeoutHelpers.SaturatedException.class,
                () -> h.call(() -> null, PLAIN, "http://a.net/", null));
        release.countDown();
        t1.join();
        t2.join();
    }

    private static void callQuietly(
            FetchTimeoutHelpers h, java.util.concurrent.Callable<Object> c) {
        try {
            h.call(c, PLAIN, "http://a.net/", null);
        } catch (Exception e) {
            // not expected
        }
    }

    @Test
    void protocolExceptionsPropagateUnwrapped() {
        FetchTimeoutHelpers h = helpers(5, null);
        IOException thrown =
                Assertions.assertThrows(
                        IOException.class,
                        () ->
                                h.call(
                                        () -> {
                                            throw new IOException("boom");
                                        },
                                        PLAIN,
                                        "http://a.net/",
                                        null));
        Assertions.assertEquals("boom", thrown.getMessage());
    }

    @Test
    void errorsAreWrappedInAnException() {
        FetchTimeoutHelpers h = helpers(5, null);
        Exception thrown =
                Assertions.assertThrows(
                        Exception.class,
                        () ->
                                h.call(
                                        () -> {
                                            throw new AssertionError("not an exception");
                                        },
                                        PLAIN,
                                        "http://a.net/",
                                        null));
        Assertions.assertInstanceOf(AssertionError.class, thrown.getCause());
    }

    @Test
    void deadlineThrowsTypedTimeoutAndInterruptsTheHelper() throws Exception {
        FetchTimeoutHelpers h = helpers(1, null);
        AtomicBoolean interrupted = new AtomicBoolean();
        CountDownLatch done = new CountDownLatch(1);
        long start = System.currentTimeMillis();
        FetchTimeoutException thrown =
                Assertions.assertThrows(
                        FetchTimeoutException.class,
                        () ->
                                h.call(
                                        () -> {
                                            try {
                                                Thread.sleep(10_000);
                                            } catch (InterruptedException e) {
                                                interrupted.set(true);
                                            }
                                            done.countDown();
                                            return null;
                                        },
                                        PLAIN,
                                        "http://a.net/page",
                                        null));
        Assertions.assertTrue(System.currentTimeMillis() - start < 3_000);
        Assertions.assertTrue(thrown.getMessage().contains("http://a.net/page"));
        // the helper is asked to stop, even though not every protocol honours it
        Assertions.assertTrue(done.await(5, TimeUnit.SECONDS));
        Assertions.assertTrue(interrupted.get());
    }

    @Test
    void saturationFailsFastWithTypedException() throws Exception {
        FetchTimeoutHelpers h = helpers(1, 2);
        Assertions.assertEquals(2, h.maxHelpers());
        StuckProtocol stuck = new StuckProtocol();
        // fill the two helpers with fetches that never return
        for (int i = 0; i < 2; i++) {
            Assertions.assertThrows(
                    FetchTimeoutException.class,
                    () ->
                            h.call(
                                    () -> stuck.getProtocolOutput("http://a.net/", null),
                                    stuck,
                                    "u",
                                    null));
        }
        long start = System.currentTimeMillis();
        Assertions.assertThrows(
                FetchTimeoutHelpers.SaturatedException.class,
                () -> h.call(() -> "never", stuck, "http://a.net/3", null));
        Assertions.assertTrue(System.currentTimeMillis() - start < 500, "rejected immediately");
        Assertions.assertEquals(2, h.largestPoolSize());
    }

    /** The deadline is clamped to the message timeout on the helper path as well. */
    @Test
    void timeoutIsClampedToTheMessageTimeout() {
        Map<String, Object> conf = conf(60, null);
        conf.put("topology.message.timeout.secs", 5);
        helpers = new FetchTimeoutHelpers(conf, 4, "test-helper-");
        Assertions.assertEquals(5, helpers.timeoutSecs());
    }

    @Test
    void poolBoundComesFromConfigOrDefault() {
        Assertions.assertEquals(4, helpers(1, null).maxHelpers());
        helpers.shutdown();
        Assertions.assertEquals(7, helpers(1, 7).maxHelpers());
        helpers.shutdown();
        // never less than one helper
        Assertions.assertEquals(1, helpers(1, 0).maxHelpers());
    }

    /**
     * A helper hands its result back before it is back polling for work. A call submitted right
     * then, as the page fetch is after the robots.txt lookup, must still find the helper free when
     * the pool is at its bound: the bound counts calls in flight, not idle workers.
     */
    @Test
    void callSubmittedRightAfterAnotherCompletesIsNotRejected() throws Exception {
        FetchTimeoutHelpers h = helpers(1, 2);
        StuckProtocol stuck = new StuckProtocol();
        // one helper stuck for good: the pool is at its bound as soon as a second call runs
        Assertions.assertThrows(
                FetchTimeoutException.class,
                () ->
                        h.call(
                                () -> stuck.getProtocolOutput("http://a.net/", null),
                                stuck,
                                "u",
                                null));
        Assertions.assertEquals(1, h.busy());
        for (int i = 0; i < 500; i++) {
            // robots.txt lookup then, at once, the page fetch
            Assertions.assertEquals("robots", h.call(() -> "robots", stuck, "http://a.net/", null));
            Assertions.assertEquals("page", h.call(() -> "page", stuck, "http://a.net/", null));
        }
        Assertions.assertEquals(2, h.largestPoolSize());
        Assertions.assertEquals(1, h.busy(), "only the stuck call still holds a helper");
    }

    /** A call cancelled before its helper started it gives its permit back. */
    @Test
    void timedOutCallWhichNeverStartedReleasesItsPermit() throws Exception {
        FetchTimeoutHelpers h = helpers(1, 1);
        StuckProtocol stuck = new StuckProtocol();
        Assertions.assertThrows(
                FetchTimeoutException.class,
                () ->
                        h.call(
                                () -> stuck.getProtocolOutput("http://a.net/", null),
                                stuck,
                                "u",
                                null));
        Assertions.assertEquals(1, h.busy());
        Assertions.assertThrows(
                FetchTimeoutHelpers.SaturatedException.class,
                () -> h.call(() -> "never", stuck, "http://a.net/2", null));
    }

    /**
     * The permit of a call is released by exactly one side. Whatever the interleaving of the helper
     * taking the call and the caller giving up on it, only the first to move wins the handoff, so a
     * call abandoned while its task was already past the cancellation check cannot be released
     * twice.
     */
    @Test
    void permitHandoffHasExactlyOneWinner() {
        FetchTimeoutHelpers.Handoff helperFirst = new FetchTimeoutHelpers.Handoff();
        Assertions.assertTrue(helperFirst.startedByHelper(), "the helper took the call");
        Assertions.assertFalse(helperFirst.abandonedByCaller(), "the helper releases");
        Assertions.assertFalse(helperFirst.startedByHelper(), "moved once only");

        FetchTimeoutHelpers.Handoff callerFirst = new FetchTimeoutHelpers.Handoff();
        Assertions.assertTrue(callerFirst.abandonedByCaller(), "the caller gave up first");
        Assertions.assertFalse(callerFirst.startedByHelper(), "the call must not run");
        Assertions.assertFalse(callerFirst.abandonedByCaller(), "moved once only");
    }

    /**
     * Every call, timed out or not, leaves the pool as it found it: the number of busy helpers
     * never goes negative and returns to the calls still stuck once the rest have completed.
     */
    @Test
    void permitsAreNeverReleasedTwice() throws Exception {
        FetchTimeoutHelpers h = helpers(1, 2);
        StuckProtocol stuck = new StuckProtocol();
        for (int i = 0; i < 20; i++) {
            Assertions.assertEquals("x", h.call(() -> "x", PLAIN, "http://a.net/" + i, null));
            Assertions.assertTrue(h.busy() >= 0, "busy went negative");
        }
        Assertions.assertEquals(0, h.busy());
        Assertions.assertThrows(
                FetchTimeoutException.class,
                () ->
                        h.call(
                                () -> stuck.getProtocolOutput("http://a.net/", null),
                                stuck,
                                "u",
                                null));
        Assertions.assertEquals(1, h.busy(), "the abandoned call still holds its helper");
        Assertions.assertEquals("y", h.call(() -> "y", PLAIN, "http://a.net/y", null));
        Assertions.assertEquals(1, h.busy(), "a completed call gave its permit back once");
    }

    @Test
    void afterShutdownCallsAreRejected() {
        FetchTimeoutHelpers h = helpers(1, null);
        h.shutdown();
        Assertions.assertThrows(
                FetchTimeoutHelpers.SaturatedException.class,
                () -> h.call(() -> "x", PLAIN, "http://a.net/", null));
    }
}
