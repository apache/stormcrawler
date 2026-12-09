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

package org.apache.stormcrawler.sql;

import static org.apache.stormcrawler.Constants.StatusStreamName;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;
import org.apache.stormcrawler.Metadata;
import org.apache.stormcrawler.indexing.AbstractIndexerBolt;
import org.apache.stormcrawler.metrics.CrawlerMetrics;
import org.apache.stormcrawler.metrics.ScopedCounter;
import org.apache.stormcrawler.persistence.Status;
import org.apache.stormcrawler.util.ConfUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Stores URL and selected metadata into a SQL table * */
public class IndexerBolt extends AbstractIndexerBolt {

    private static final Logger LOG = LoggerFactory.getLogger(IndexerBolt.class);

    public static final String SQL_INDEX_TABLE_PARAM_NAME = "sql.index.table";

    /**
     * Column names are interpolated into the statement, where a bound parameter cannot be used.
     * Those the operator configured are trusted like the table name, but with a glob mapping the
     * column name is the raw metadata key, which crawled content mints: the Tika ParserBolt copies
     * every page's &lt;meta name="..."&gt; to parse.&lt;name&gt;, and response header names are
     * stored likewise. Such labels must be plain identifiers.
     */
    private static final Pattern VALID_COLUMN_NAME = Pattern.compile("^[A-Za-z0-9_]+$");

    /** The value index of a mapping such as title[0], parsed as AbstractIndexerBolt does. */
    private static final Pattern MAPPING_INDEX = Pattern.compile("\\[(\\d+)\\]");

    /** Crawled content can mint unbounded distinct keys, so {@link #reportedLabels} is capped. */
    private static final int MAX_REPORTED_LABELS = 1_000;

    /** Replaced before a label is logged. ASCII-only, unlike \p{Cntrl}, which leaves U+2028. */
    private static final Pattern NON_PRINTABLE = Pattern.compile("[^\\x20-\\x7E]");

    static boolean isValidColumnName(String label) {
        return label != null && VALID_COLUMN_NAME.matcher(label).matches();
    }

    /** Renders a rejected label, which is crawled content, so that it cannot forge a log line. */
    static String forLogging(String label) {
        return NON_PRINTABLE.matcher(label).replaceAll("?");
    }

    /**
     * Returns the column names the operator wrote in the metadata mapping: the alias of a mapping,
     * or its key when there is none. Glob mappings are left out, since their labels are metadata
     * keys.
     */
    static Set<String> configuredLabels(Map<String, Object> conf) {
        Set<String> labels = new HashSet<>();
        for (String mapping : ConfUtils.loadListFromConf(metadata2fieldParamName, conf)) {
            int equals = mapping.indexOf('=');
            if (equals != -1) {
                labels.add(mapping.substring(equals + 1).trim());
                continue;
            }
            String key = mapping.trim();
            Matcher match = MAPPING_INDEX.matcher(key);
            if (match.find()) {
                key = key.substring(0, match.start());
            }
            if (!key.endsWith("*")) {
                labels.add(key);
            }
        }
        return labels;
    }

    /** Labels already logged, so that the same key on every page does not fill the logs. */
    private final Set<String> reportedLabels = ConcurrentHashMap.newKeySet();

    /** Column names from the configuration, which are used as they are. */
    private Set<String> configuredLabels = Set.of();

    private OutputCollector collector;

    private ScopedCounter eventCounter;

    private Connection connection;

    private PreparedStatement preparedStmt;

    private String tableName;

    private Map<String, Object> conf;

    @Override
    public void prepare(
            Map<String, Object> conf, TopologyContext context, OutputCollector collector) {
        super.prepare(conf, context, collector);
        this.collector = collector;

        this.eventCounter = CrawlerMetrics.registerCounter(context, conf, "SQLIndexer", 10);

        this.tableName = ConfUtils.getString(conf, SQL_INDEX_TABLE_PARAM_NAME);

        this.configuredLabels = configuredLabels(conf);

        this.conf = conf;
    }

    @Override
    public void execute(Tuple tuple) {
        String url = tuple.getStringByField("url");

        // Distinguish the value used for indexing
        // from the one used for the status
        String normalisedurl = valueForURL(tuple);

        Metadata metadata = (Metadata) tuple.getValueByField("metadata");

        boolean keep = filterDocument(metadata);
        if (!keep) {
            eventCounter.scope("Filtered").incrBy(1);
            // treat it as successfully processed even if
            // we do not index it
            collector.emit(StatusStreamName, tuple, new Values(url, metadata, Status.FETCHED));
            collector.ack(tuple);
            return;
        }

        try {

            // which metadata to display?
            Map<String, String[]> keyVals = filterMetadata(metadata);
            List<String> keys = new ArrayList<>(keyVals.keySet());

            // a label from a glob mapping is a metadata key, so drop it before it reaches the
            // statement unless it is a plain identifier
            keys.removeIf(k -> {
                if (configuredLabels.contains(k) || isValidColumnName(k)) {
                    return false;
                }
                reportUnusableLabel(k);
                return true;
            });

            String query = buildQuery(keys);

            if (connection == null) {
                try {
                    connection = SQLUtil.getConnection(conf);
                } catch (SQLException ex) {
                    LOG.error(ex.getMessage(), ex);
                    throw new RuntimeException(ex);
                }
            }

            LOG.debug("PreparedStatement => {}", query);

            // create the mysql insert PreparedStatement
            preparedStmt = connection.prepareStatement(query);
            // TODO store the text of the document?
            if (StringUtils.isNotBlank(fieldNameForText())) {
                // builder.field(fieldNameForText(), trimText(text));
            }

            // send URL as field?
            if (fieldNameForURL() != null) {
                preparedStmt.setString(1, normalisedurl);
            }

            // Set all metadata parameters
            for (int i = 0; i < keys.size(); i++) {
                insert(preparedStmt, i + 2, keys.get(i), keyVals);
            }
            // Execute the statement (single row insert)
            preparedStmt.executeUpdate();

            eventCounter.scope("Indexed").incrBy(1);

            collector.emit(StatusStreamName, tuple, new Values(url, metadata, Status.FETCHED));
            collector.ack(tuple);
        } catch (Exception e) {
            // do not send to status stream so that it gets replayed
            LOG.error("Error inserting into SQL", e);
            collector.fail(tuple);
            if (connection != null) {
                // reset the connection
                try {
                    connection.close();
                } catch (SQLException e1) {
                }
                connection = null;
            }
        }
    }

    /** Counts a label that cannot be used as a column name, and logs it once. */
    private void reportUnusableLabel(String label) {
        eventCounter.scope("unusable_column_name").incrBy(1);
        if (reportedLabels.size() < MAX_REPORTED_LABELS && reportedLabels.add(label)) {
            LOG.warn(
                    "Metadata key [{}] cannot be used as a column name and is not indexed",
                    forLogging(label));
        }
    }

    private void insert(
            PreparedStatement preparedStmt,
            int position,
            String label,
            Map<String, String[]> keyVals)
            throws SQLException {
        String[] values = keyVals.get(label);
        String value = "";
        if (values == null || values.length == 0) {
            LOG.info("No values found for label {}", label);
        } else if (values.length > 1) {
            LOG.info("More than one value found for label {}", label);
            value = values[0];
        } else {
            value = values[0];
        }
        preparedStmt.setString(position, value);
    }

    private String buildQuery(final List<String> keys) {
        final String columns = String.join(", ", keys);
        final String placeholders = keys.stream().map(k -> "?").collect(Collectors.joining(", "));

        final String updates =
                keys.stream()
                        .map(k -> String.format(Locale.ROOT, "%s=VALUES(%s)", k, k))
                        .collect(Collectors.joining(", "));

        // Build the ON DUPLICATE KEY UPDATE clause
        // If there are metadata keys, update them; otherwise, update the URL field to itself
        final String updateClause =
                updates.isEmpty()
                        ? String.format(
                                Locale.ROOT, "%s=VALUES(%s)", fieldNameForURL(), fieldNameForURL())
                        : updates;

        return String.format(
                Locale.ROOT,
                """
                INSERT INTO %s (%s%s)
                VALUES (?%s)
                ON DUPLICATE KEY UPDATE %s
                """,
                tableName,
                fieldNameForURL(),
                columns.isEmpty() ? "" : ", " + columns,
                placeholders.isEmpty() ? "" : ", " + placeholders,
                updateClause);
    }

    @Override
    public void cleanup() {
        SQLUtil.closeResource(preparedStmt, "prepared statement");
        SQLUtil.closeResource(connection, "connection");
    }
}
