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

package org.apache.stormcrawler.bolt;

import java.util.HashMap;
import java.util.Map;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.junit.jupiter.api.BeforeEach;

/** Runs every {@link FetcherBoltTest} scenario with {@code fetcher.virtual.threads} on. */
public class FetcherBoltVirtualThreadsTest extends FetcherBoltTest {

    @BeforeEach
    void useVirtualThreads() {
        bolt =
                new FetcherBolt() {
                    @Override
                    public void prepare(
                            Map<String, Object> stormConf,
                            TopologyContext context,
                            OutputCollector collector) {
                        Map<String, Object> conf = new HashMap<>(stormConf);
                        conf.put("fetcher.virtual.threads", true);
                        super.prepare(conf, context, collector);
                    }
                };
    }
}
