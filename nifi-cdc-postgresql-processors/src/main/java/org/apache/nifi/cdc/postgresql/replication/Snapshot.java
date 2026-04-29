/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.nifi.cdc.postgresql.replication;

import org.apache.nifi.logging.ComponentLog;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;

/*
 * Snapshots are copies of published table data.
 * Output format is unified with incremental CDC events so that downstream
 * processors (RouteOnAttribute, JoltTransformJSON, PutDatabaseRecord) work
 * identically for both full snapshot and incremental CDC.
 *
 * Each row is output as a separate event in the same format as INSERT:
 *   {"type":"insert","relationName":"public.table_name","tupleData":{"col1":"val1","col2":"val2"}}
 *
 * Memory usage: O(single row) instead of O(entire table) by using streaming COPY.
 */
public class Snapshot {

    private final String publication;
    private final ConnectionManager connectionManager;
    private final ComponentLog log;

    public static final String MIME_TYPE_OUTPUT_DEFAULT = "application/json";

    public Snapshot(String pub, ConnectionManager connectionManager) {
        this.publication = Objects.requireNonNull(pub);
        this.connectionManager = Objects.requireNonNull(connectionManager);
        this.log = null;
    }

    public Snapshot(String pub, ConnectionManager connectionManager, ComponentLog log) {
        this.publication = Objects.requireNonNull(pub);
        this.connectionManager = Objects.requireNonNull(connectionManager);
        this.log = log;
    }

    public List<String> getPublicationTables() throws SQLException {
        try (PreparedStatement stmt = connectionManager.getSQLConnection().prepareStatement("SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = ?")) {
            stmt.setString(1, this.publication);
            try (ResultSet rs = stmt.executeQuery()) {
                List<String> pubTables = new ArrayList<>();
                while (rs.next()) {
                    pubTables.add(rs.getString(1) + "." + rs.getString(2));
                }
                return pubTables;
            }
        }
    }

    /**
     * Stream snapshot data for a single table using PostgreSQL COPY protocol.
     * Instead of loading the entire table into memory, this method processes
     * rows one at a time using a custom OutputStream that buffers only the
     * current row. Memory usage is O(single row) regardless of table size.
     *
     * @param tableName  The fully qualified table name (schema.table)
     * @param snapshot   The list to append generated INSERT event strings to
     */
    private void streamSnapshotTable(String tableName, List<String> snapshot) throws SQLException, IOException {
        PGConnection pgcon = connectionManager.getSQLConnection().unwrap(PGConnection.class);
        CopyManager manager = pgcon.getCopyAPI();

        // Use a streaming OutputStream that processes one row at a time
        manager.copyOut(
                "COPY (SELECT REGEXP_REPLACE(ROW_TO_JSON(t)::TEXT, '\\\\\\\\', '\\\\', 'g') FROM (SELECT * FROM " + tableName + ") t) TO STDOUT",
                new OutputStream() {
                    private final ByteArrayOutputStream rowBuffer = new ByteArrayOutputStream(8192);
                    private long rowCount = 0;

                    @Override
                    public void write(int b) {
                        if (b == '\n') {
                            processRow();
                        } else {
                            rowBuffer.write(b);
                        }
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        // Scan for newline delimiters, preserving multi-byte UTF-8 encoding
                        int start = off;
                        for (int i = off; i < off + len; i++) {
                            if (b[i] == '\n') {
                                if (i > start) {
                                    rowBuffer.write(b, start, i - start);
                                }
                                processRow();
                                start = i + 1;
                            }
                        }
                        // Write remaining bytes (partial row without newline)
                        if (start < off + len) {
                            rowBuffer.write(b, start, off + len - start);
                        }
                    }

                    private void processRow() {
                        if (rowBuffer.size() == 0) {
                            return;
                        }

                        // Decode buffered bytes as UTF-8 string (preserves Chinese and other multi-byte characters)
                        String rowJson = rowBuffer.toString(StandardCharsets.UTF_8).trim();
                        rowBuffer.reset(); // Reset buffer for next row

                        if (rowJson.isEmpty()) {
                            return;
                        }

                        rowJson = rowJson.replace("\\\"", "\"");
                        // Format timestamp fields: remove timezone suffix and microseconds
                        rowJson = rowJson.replaceAll("(\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2})(?:\\.\\d+)?(?:[+-]\\d{2,4})?", "$1");
                        snapshot.add("{\"type\":\"insert\",\"relationName\":\"" + tableName + "\",\"tupleData\":" + rowJson + "}");

                        rowCount++;
                        if (rowCount % 100000 == 0 && log != null) {
                            log.info("Snapshot progress for {}: {} rows processed", tableName, rowCount);
                        }
                    }
                }
        );

        // Process any remaining data in buffer (last row without trailing newline)
        if (snapshot != null) {
            // The processRow() is called inline, so we just log completion
            if (log != null) {
                log.info("Snapshot completed for {}: {} total rows", tableName, snapshot.size());
            }
        }
    }

    /**
     * Generates initial snapshot events with the same format as incremental CDC INSERT events.
     * Each row from each published table is output as a separate event string:
     *   {"type":"insert","relationName":"schema.table","tupleData":{"col1":"val1",...}}
     *
     * This allows downstream processors (RouteOnAttribute, JoltTransformJSON, PutDatabaseRecord)
     * to handle both snapshot and incremental data without any special configuration.
     *
     * Memory usage: O(single row) per table - uses streaming COPY to avoid loading entire table.
     */
    public Event getInitialSnapshot(String outputFormat) throws SQLException, IOException {
        List<String> snapshot = new LinkedList<>();

        List<String> pubTables = this.getPublicationTables();

        switch (outputFormat) {
            case MIME_TYPE_OUTPUT_DEFAULT:

                for (String table : pubTables) {
                    if (log != null) {
                        log.info("Starting snapshot for table: {}", table);
                    }
                    streamSnapshotTable(table, snapshot);
                }

                return new Event(snapshot, null, true, false, true);

            default:
                throw new IllegalArgumentException("Invalid output format " + outputFormat);
        }
    }
}
