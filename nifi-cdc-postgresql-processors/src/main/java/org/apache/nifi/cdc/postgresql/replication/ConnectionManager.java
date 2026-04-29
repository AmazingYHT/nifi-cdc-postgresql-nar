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

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Properties;

public class ConnectionManager {

    private String server;
    private String database;
    private String user;
    private String password;
    private String sslMode;
    private String connectTimeout;
    private String tcpKeepAlive;
    private Connection sqlConnection;
    private Connection repConnection;
    private ComponentLog log;

    public void setProperties(String server, String database, String user, String password,
                             String sslMode, String connectTimeout, String tcpKeepAlive, ComponentLog log) {
        this.server = server;
        this.database = database;
        this.user = user;
        this.sslMode = sslMode;
        this.connectTimeout = connectTimeout;
        this.tcpKeepAlive = tcpKeepAlive;

        if (password == null) {
            password = "";
        }

        this.password = password;
        this.log = Objects.requireNonNull(log);
    }

    private String buildJdbcUrl(boolean replication) {
        String baseUrl;
        if (this.server.startsWith("jdbc:postgresql://")) {
            // User provided a full JDBC URL, use it directly
            baseUrl = this.server;
            // Remove trailing slash if present to avoid double slash
            if (baseUrl.endsWith("/")) {
                baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
            }
        } else {
            // Build JDBC URL from host:port
            baseUrl = "jdbc:postgresql://" + this.server + "/" + this.database;
        }

        StringBuilder url = new StringBuilder(baseUrl);
        boolean hasQuery = baseUrl.contains("?");

        // Append replication-specific parameters only for replication connections
        // These are required to avoid "oid type M not known" error
        if (replication) {
            url.append(hasQuery ? "&" : "?").append("preferQueryMode=simple");
            url.append("&assumeMinServerVersion=10");
            url.append("&replication=database");
            hasQuery = true;
        }

        // Append user-configured connection parameters
        if (sslMode != null && !sslMode.isEmpty()) {
            url.append(hasQuery ? "&" : "?").append("sslmode=").append(sslMode);
            hasQuery = true;
        }
        if (connectTimeout != null && !connectTimeout.isEmpty()) {
            url.append(hasQuery ? "&" : "?").append("connectTimeout=").append(connectTimeout);
            hasQuery = true;
        }
        if (tcpKeepAlive != null && !tcpKeepAlive.isEmpty()) {
            url.append(hasQuery ? "&" : "?").append("tcpKeepAlive=").append(tcpKeepAlive);
            hasQuery = true;
        }

        return url.toString();
    }

    public void createReplicationConnection() throws SQLException {

        String url = buildJdbcUrl(true);
        log.debug("Creating SQL replication connection for {}", url);

        Properties props = new Properties();
        props.put("user", this.user);
        props.put("password", this.password);

        this.repConnection = DriverManager.getConnection(url, props);
    }

    public Connection getReplicationConnection() {
        return this.repConnection;
    }

    /**
     * Close replication connection. Safe to call multiple times.
     * Sets repConnection to null after closing to prevent double-close.
     */
    public void closeReplicationConnection() throws SQLException {
        if (repConnection != null) {
            log.debug("Closing SQL replication connection");
            try {
                repConnection.close();
            } finally {
                repConnection = null;
            }
        }
    }

    public void createSQLConnection() throws SQLException {
        String url = buildJdbcUrl(false);
        log.debug("Creating SQL connection for {}", url);

        Properties props = new Properties();
        props.put("user", this.user);
        props.put("password", this.password);

        Connection conn = DriverManager.getConnection(url, props);
        conn.setAutoCommit(true);
        this.sqlConnection = conn;
    }

    public Connection getSQLConnection() {
        return this.sqlConnection;
    }

    /**
     * Close SQL connection. Safe to call multiple times.
     * Sets sqlConnection to null after closing to prevent double-close.
     */
    public void closeSQLConnection() throws SQLException {
        if (sqlConnection != null) {
            log.debug("Closing SQL connection");
            try {
                sqlConnection.close();
            } finally {
                sqlConnection = null;
            }
        }
    }

    /**
     * Close all connections (both replication and SQL).
     * Never throws - all exceptions are logged and suppressed.
     * This is the safest method to call during shutdown/reset.
     */
    public void closeAll() {
        closeQuietly("replication", this::closeReplicationConnection);
        closeQuietly("SQL", this::closeSQLConnection);
    }

    private void closeQuietly(String name, ThrowingRunnable closeAction) {
        try {
            closeAction.run();
        } catch (SQLException e) {
            log.warn("Error while closing {} connection: {}", name, e.getMessage());
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws SQLException;
    }

}
