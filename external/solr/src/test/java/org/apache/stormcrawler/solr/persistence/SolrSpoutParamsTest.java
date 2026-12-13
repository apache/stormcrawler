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

package org.apache.stormcrawler.solr.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SolrSpoutParamsTest {

    @Test
    void newKeysTakePrecedence() {
        Map<String, Object> conf = new HashMap<>();
        conf.put("solr.status.max.buckets", 50);
        conf.put("solr.status.bucket.maxsize", 51);
        conf.put("solr.status.max.urls.per.bucket", 2);
        conf.put("solr.status.max.results", 7);
        assertEquals(50, SolrSpout.resolveMaxBuckets(conf));
        assertEquals(2, SolrSpout.resolveMaxUrlsPerBucket(conf));
    }

    @Test
    void deprecatedKeysFallBack() {
        Map<String, Object> conf = new HashMap<>();
        conf.put("solr.status.bucket.maxsize", 51);
        conf.put("solr.status.max.results", 7);
        // old bucket.maxsize counted the first hit of each group separately
        assertEquals(50, SolrSpout.resolveMaxBuckets(conf));
        assertEquals(7, SolrSpout.resolveMaxUrlsPerBucket(conf));
    }

    @Test
    void defaultsPreservePreviousBehavior() {
        Map<String, Object> conf = new HashMap<>();
        assertEquals(4, SolrSpout.resolveMaxBuckets(conf));
        assertEquals(10, SolrSpout.resolveMaxUrlsPerBucket(conf));
    }
}
