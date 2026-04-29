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

package org.apache.nifi.cdc.postgresql.processors;

import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.PrimaryNodeOnly;
import org.apache.nifi.annotation.behavior.Stateful;
import org.apache.nifi.annotation.behavior.TriggerSerially;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnShutdown;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.cdc.postgresql.replication.CDCException;
import org.apache.nifi.cdc.postgresql.replication.ConnectionManager;
import org.apache.nifi.cdc.postgresql.replication.Event;
import org.apache.nifi.cdc.postgresql.replication.PGEasyReplication;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.ProcessorInitializationContext;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.file.classloader.ClassLoaderUtils;

import java.io.IOException;
import java.net.MalformedURLException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * A processor to Capture Data Change (CDC) events from Postgres and return them as flow files.
 */
@TriggerSerially
@InputRequirement(InputRequirement.Requirement.INPUT_FORBIDDEN)
@PrimaryNodeOnly
@Tags({"sql", "jdbc", "cdc", "postgresql"})
@CapabilityDescription("Retrieves Change Data Capture (CDC) events from a PostgreSQL database. Works for PostgreSQL version 10+. CDC Events include INSERT, UPDATE, DELETE operations. Events "
        + "are output as individual flow files ordered by the time at which the operation occurred. This processor use a replication connection to stream data and sql connection to snapshot.")
@Stateful(scopes = Scope.CLUSTER,
        description = "Information such as a 'pointer' to the current CDC event in the database is stored by this processor, such that it can continue from the same location if restarted.")
@WritesAttributes({
        @WritesAttribute(
                attribute = "last.lsn.received",
                description = "A Log Sequence Number  (i.e. strictly increasing integer value) specifying the order of the CDC event flow file relative to the other event flow file(s)."),
        @WritesAttribute(
                attribute = "mime.type",
                description = "The processor outputs flow file content in JSON format, and sets the mime.type attribute to application/json")
})
public class CaptureChangePostgreSQL extends AbstractProcessor {
    // Relationships
    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("Successfully created FlowFile from CDC event.")
            .build();

    // Properties
    public static final PropertyDescriptor HOST = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-host")
            .displayName("PostgreSQL Nodes")
            .description("A list of hostname/port entries corresponding to nodes in a PostgreSQL cluster. "
                    + "For example postgresql.myhost.com:5432 or host1:5432,host2:5432 for HA. The default port is 5432.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor DRIVER_NAME = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-driver-class")
            .displayName("PostgreSQL Driver Class Name")
            .description("The class name of the PostgreSQL JDBC driver.")
            .defaultValue("org.postgresql.Driver")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor DRIVER_LOCATION = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-driver-locations")
            .displayName("PostgreSQL Driver Location(s)")
            .description("Comma-separated list of files/folders and/or URLs containing the PostgreSQL JDBC driver JAR. "
                    + "If not specified, the driver will be loaded from the NiFi lib directory. "
                    + "For example '/opt/nifi/drivers/postgresql-42.7.10.jar'")
            .required(false)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor DATABASE_NAME = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-database")
            .displayName("Database")
            .description("The name of the PostgreSQL database to connect to.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor USERNAME = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-user")
            .displayName("Username")
            .description("Username to access PostgreSQL. The user must have REPLICATION privilege or be a superuser.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor PASSWORD = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-password")
            .displayName("Password")
            .description("Password to access PostgreSQL.")
            .required(false)
            .sensitive(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor PUBLICATION = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-publication")
            .displayName("Publication")
            .description("PostgreSQL logical replication publication name. A publication defines a set of tables whose data changes are replicated. "
                    + "Must be created in PostgreSQL via CREATE PUBLICATION before starting this processor.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor SLOT_NAME = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-slot-name")
            .displayName("Slot Name")
            .description("A unique, cluster-wide identifier for the logical replication slot. "
                    + "The name can contain lower-case letters, numbers, and underscores. "
                    + "If the slot does not exist, it will be created automatically. "
                    + "Existing slots can be viewed in the pg_replication_slots system view.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor SNAPSHOT = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-snapshot")
            .displayName("Snapshot on Start")
            .description("Specifies whether to perform an initial full data snapshot of all published tables on first start. "
                    + "When enabled, all existing table data is exported first, then streaming CDC begins. "
                    + "Recommended to set to true for first-time CDC setup.")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .build();

    public static final PropertyDescriptor INCLUDE_BEGIN_COMMIT = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-include-begin-commit")
            .displayName("Include Begin/Commit Events")
            .description("Specifies whether to emit BEGIN and COMMIT transaction boundary events. "
                    + "When enabled, each transaction produces additional FlowFiles. "
                    + "When disabled, only DML events (INSERT/UPDATE/DELETE) are emitted, which improves performance.")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .build();

    public static final PropertyDescriptor SIMPLE_EVENTS = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-simple-events")
            .displayName("Simple Events")
            .description("When enabled, output events contain only the table name and changed data, "
                    + "omitting internal fields such as xid, LSN, numColumns, and TupleType. "
                    + "When disabled, output includes full replication protocol details. Recommended to set to true for most use cases.")
            .required(false)
            .allowableValues("true", "false")
            .defaultValue("true")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .build();

    public static final PropertyDescriptor INIT_LSN = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-init-lsn")
            .displayName("Initial LSN")
            .description("An initial Log Sequence Number (LSN) to start consuming from. "
                    + "Only used on first run when no LSN is stored in processor state. "
                    + "LSN is a monotonically increasing integer that marks the CDC event consumption position. "
                    + "Normally this does not need to be set manually.")
            .required(false)
            .addValidator(StandardValidators.POSITIVE_LONG_VALIDATOR)
            .build();

    public static final PropertyDescriptor DROP_SLOT_IF_EXISTS = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-drop-slot-if-exists")
            .displayName("Drop Slot If Exists")
            .description("When enabled, drops and recreates the replication slot on processor start. "
                    + "WARNING: dropping a replication slot causes any unconsumed WAL data to be lost. "
                    + "Normally this should remain disabled.")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .build();

    public static final PropertyDescriptor SSL_MODE = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-ssl-mode")
            .displayName("SSL Mode")
            .description("PostgreSQL SSL connection mode. "
                    + "Use 'disable' for non-SSL connections, 'prefer' to try SSL first and fallback to non-SSL, "
                    + "'require' to enforce SSL. Leave empty to use PostgreSQL default.")
            .required(false)
            .allowableValues("disable", "allow", "prefer", "require", "verify-ca", "verify-full")
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor CONNECT_TIMEOUT = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-connect-timeout")
            .displayName("Connect Timeout (seconds)")
            .description("The timeout value used for socket connect operations. "
                    + "Value is in seconds. 0 means no timeout. Leave empty to use PostgreSQL default.")
            .required(false)
            .addValidator(StandardValidators.INTEGER_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor TCP_KEEP_ALIVE = new PropertyDescriptor.Builder()
            .name("cdc-postgresql-tcp-keep-alive")
            .displayName("TCP Keep Alive")
            .description("Enable or disable TCP keepalive. "
                    + "When enabled, TCP keepalive probes are sent to prevent connection drops by firewalls or NAT gateways. "
                    + "Recommended to set to 'true' for long-running replication connections.")
            .required(false)
            .allowableValues("true", "false")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    private List<PropertyDescriptor> descriptors;
    private Set<Relationship> relationships;

    // Attribute keys
    public static final String MIME_TYPE_VALUE = "application/json";
    public static final String LAST_LSN_RECEIVED = "last.lsn.received";

    // Attributes of Processor
    private final AtomicBoolean hasRun = new AtomicBoolean(false);
    private final AtomicBoolean driverRegistered = new AtomicBoolean(false);
    private volatile Long lastLSNReceived = null;
    private volatile boolean includeBeginCommit = false;
    private volatile boolean simpleEvents = false;
    private Long initialLSN = 0L;
    private PGEasyReplication pgEasyReplication = null;
    boolean hasSnapshot = false;
    private ConnectionManager connectionManager;

    // Update lastLSNReceived on processor state
    private void updateState(StateManager stateManager) throws IOException {
        // Update state with latest values
        if (stateManager != null) {
            Map<String, String> newStateMap = new HashMap<>(stateManager.getState(Scope.CLUSTER).toMap());

            newStateMap.put(LAST_LSN_RECEIVED, String.valueOf(lastLSNReceived));
            stateManager.setState(newStateMap, Scope.CLUSTER);
        }
    }

    /**
     * Using Thread.currentThread().getContextClassLoader(); Will ensure that you are using the ClassLoader for you NAR.
     *
     * @throws InitializationException if there is a problem obtaining the ClassLoader
     **/
    protected void registerDriver(String locationString, String drvName) throws InitializationException {
        if (locationString != null && locationString.length() > 0) {
            try {
                // Split and trim the entries
                final ClassLoader classLoader = ClassLoaderUtils.getCustomClassLoader(locationString, getClass().getClassLoader(), (dir, name) -> name != null && name.endsWith(".jar"));

                // Workaround which allows to use URLClassLoader for JDBC driver loading.
                // Because the DriverManager will refuse to use a driver not loaded by the
                // system ClassLoader.
                final Class<?> clazz = Class.forName(drvName, true, classLoader);
                getLogger().info("Successfully loaded class {} using classLoader {}", clazz, classLoader);
                final Driver driver = (Driver) clazz.getDeclaredConstructor().newInstance();
                DriverManager.registerDriver(new DriverShim(driver));
            } catch (final MalformedURLException e) {
                throw new InitializationException("Invalid Database Driver Jar Url", e);
            } catch (final Exception e) {
                throw new InitializationException("Can't load Database Driver", e);
            }
        }
    }

    private static class DriverShim implements Driver {
        private final Driver driver;

        DriverShim(Driver d) {
            driver = d;
        }

        @Override
        public boolean acceptsURL(String u) throws SQLException {
            return driver.acceptsURL(u);
        }

        @Override
        public Connection connect(String u, Properties p) throws SQLException {
            return driver.connect(u, p);
        }

        @Override
        public int getMajorVersion() {
            return driver.getMajorVersion();
        }

        @Override
        public int getMinorVersion() {
            return driver.getMinorVersion();
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String u, Properties p) throws SQLException {
            return driver.getPropertyInfo(u, p);
        }

        @Override
        public boolean jdbcCompliant() {
            return driver.jdbcCompliant();
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            return driver.getParentLogger();
        }

    }

    protected void stop(StateManager stateManager) throws CDCException {
        try {
            if (connectionManager != null) {
                connectionManager.closeAll();
            }
            pgEasyReplication = null;
            connectionManager = null;

            if (lastLSNReceived != null) {
                updateState(stateManager);
            }
        } catch (Exception ex) {
            throw new CDCException("Error closing CDC connection", ex);
        }
    }

    @OnStopped
    public void onStopped(ProcessContext context) {
        try {
            stop(context.getStateManager());
        } catch (CDCException cdcEx) {
            getLogger().error("Error during stop: {}", cdcEx.getMessage());
        }
    }

    @OnShutdown
    public void onShutdown(ProcessContext context) {
        try {
            stop(context.getStateManager());
        } catch (CDCException cdcEx) {
            getLogger().error("Error during shutdown: {}", cdcEx.getMessage());
        }
    }

    @Override
    protected void init(final ProcessorInitializationContext context) {
        final List<PropertyDescriptor> descriptors = Arrays.asList(
                HOST,
                DRIVER_NAME,
                DRIVER_LOCATION,
                DATABASE_NAME,
                USERNAME,
                PASSWORD,
                PUBLICATION,
                SLOT_NAME,
                SNAPSHOT,
                INCLUDE_BEGIN_COMMIT,
                SIMPLE_EVENTS,
                INIT_LSN,
                DROP_SLOT_IF_EXISTS,
                SSL_MODE,
                CONNECT_TIMEOUT,
                TCP_KEEP_ALIVE);
        this.descriptors = Collections.unmodifiableList(descriptors);

        relationships = Collections.singleton(REL_SUCCESS);
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }

    @Override
    public final List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) {

    }

    // Runs the initial configuration of processor
    public void setup(ProcessContext context) {

        final ComponentLog logger = getLogger();
        final StateManager stateManager = context.getStateManager();
        final StateMap stateMap;

        final String host = context.getProperty(HOST).evaluateAttributeExpressions().getValue();
        final String database = context.getProperty(DATABASE_NAME).evaluateAttributeExpressions().getValue();
        final String username = context.getProperty(USERNAME).evaluateAttributeExpressions().getValue();
        final boolean dropSlotIfExists = context.getProperty(DROP_SLOT_IF_EXISTS).asBoolean();
        final String publicationName = context.getProperty(PUBLICATION).evaluateAttributeExpressions().getValue();
        final String replicationSlotName = context.getProperty(SLOT_NAME).evaluateAttributeExpressions().getValue();

        // Save off PostgreSQL cluster and JDBC driver information, will be used to
        // connect for event
        final String driverName = context.getProperty(DRIVER_NAME).evaluateAttributeExpressions().getValue();
        final String driverLocation = context.getProperty(DRIVER_LOCATION).evaluateAttributeExpressions().getValue();

        String password = context.getProperty(PASSWORD).evaluateAttributeExpressions().getValue();

        // Connection expects a non-null password, so set it to the empty string if it
        // is not provided
        if (password == null) {
            password = "";
        }

        hasSnapshot = context.getProperty(SNAPSHOT).asBoolean();
        includeBeginCommit = context.getProperty(INCLUDE_BEGIN_COMMIT).asBoolean();
        simpleEvents = context.getProperty(SIMPLE_EVENTS).asBoolean();
        initialLSN = context.getProperty(INIT_LSN).asLong() == null ? null : context.getProperty(INIT_LSN).asLong();

        try {

            // Ensure driverLocation and driverName are correct before establishing
            // PostgreSQL connection to avoid failing after PostgreSQL messages are received.
            // Actual JDBC connection is created after PostgreSQL client gets started,
            // because we need the connect-able host same as the PostgreSQL client.
            // Only register driver once to avoid memory leak from repeated DriverShim registration
            if (!driverRegistered.get()) {
                registerDriver(driverLocation, driverName);
                driverRegistered.set(true);
            }
            connectionManager = new ConnectionManager();

            // Read connection parameters
            String sslMode = context.getProperty(SSL_MODE).evaluateAttributeExpressions().getValue();
            String connectTimeout = context.getProperty(CONNECT_TIMEOUT).evaluateAttributeExpressions().getValue();
            String tcpKeepAlive = context.getProperty(TCP_KEEP_ALIVE).evaluateAttributeExpressions().getValue();

            connectionManager.setProperties(host, database, username, password, sslMode, connectTimeout, tcpKeepAlive, getLogger());
            try {
                connectionManager.createSQLConnection();
                connectionManager.createReplicationConnection();
            } catch (SQLException sqlEx) {
                // If replication connection fails, clean up SQL connection to prevent leak
                connectionManager.closeAll();
                throw sqlEx;
            }

            stateMap = stateManager.getState(Scope.CLUSTER);

            pgEasyReplication = new PGEasyReplication(publicationName, replicationSlotName, connectionManager, getLogger());
            pgEasyReplication.initializeLogicalReplication(dropSlotIfExists);

            if (stateMap.get(LAST_LSN_RECEIVED) != null) {
                lastLSNReceived = Long.valueOf(stateMap.get(LAST_LSN_RECEIVED));
                hasRun.set(true);
            } else {
                hasRun.set(false);
            }

        } catch (final Exception ex) {
            // Log at WARN level (not ERROR) to avoid flooding logs during PostgreSQL outages.
            // The caller (onTrigger) will handle retry logic.
            logger.warn("Failed to setup processor: {}", ex.getMessage());
            // Clean up connection manager to prevent leak on retry
            if (connectionManager != null) {
                connectionManager.closeAll();
                connectionManager = null;
            }
            pgEasyReplication = null;
            context.yield();
            throw new ProcessException(ex.getMessage(), ex);
        }
    }

    private List<Event> getEvents() throws CDCException {

        if (hasRun.get()) {
            return Collections.singletonList(pgEasyReplication.readEvent(simpleEvents, includeBeginCommit, MIME_TYPE_VALUE));
        }

        getLogger().info("First run...");

        List<Event> events = new ArrayList<>();

        if (hasSnapshot) {
            getLogger().info("Retrieving snapshot event");
            events.add(pgEasyReplication.getSnapshot(MIME_TYPE_VALUE));
        }

        if (initialLSN == null) {
            getLogger().info("Retrieving first events from beginning");
            events.add(pgEasyReplication.readEvent(simpleEvents, includeBeginCommit, MIME_TYPE_VALUE));
        } else {
            getLogger().info("Retrieving first events from initial LSN {}", initialLSN);
            events.add(pgEasyReplication.readEvent(simpleEvents, includeBeginCommit, MIME_TYPE_VALUE, initialLSN));
        }

        return events;
    }

    /**
     * Extract the source table name from CDC JSON data.
     * Input: "relationName" : "public.application_1"
     * Output: public.application_1
     */
    private String extractTableName(String jsonData) {
        if (jsonData == null || jsonData.isEmpty()) {
            return null;
        }
        // Match "relationName" : "schema.table_name"
        int idx = jsonData.indexOf("\"relationName\"");
        if (idx < 0) {
            return null;
        }
        int colonIdx = jsonData.indexOf(":", idx);
        int startQuote = jsonData.indexOf("\"", colonIdx);
        int endQuote = jsonData.indexOf("\"", startQuote + 1);
        if (startQuote >= 0 && endQuote > startQuote) {
            return jsonData.substring(startQuote + 1, endQuote);
        }
        return null;
    }

    /**
     * Extract the CDC operation type (insert/update/delete) from JSON data.
     * Uses simple string matching to avoid full JSON parsing overhead.
     */
    private String extractCdcType(String jsonData) {
        if (jsonData == null || jsonData.isEmpty()) {
            return null;
        }
        // Match "type" : "insert/update/delete" in JSON
        if (jsonData.contains("\"type\" : \"insert\"") || jsonData.contains("\"type\":\"insert\"")) {
            return "INSERT";
        } else if (jsonData.contains("\"type\" : \"update\"") || jsonData.contains("\"type\":\"update\"")) {
            return "UPDATE";
        } else if (jsonData.contains("\"type\" : \"delete\"") || jsonData.contains("\"type\":\"delete\"")) {
            return "DELETE";
        } else if (jsonData.contains("\"type\" : \"begin\"") || jsonData.contains("\"type\":\"begin\"")) {
            return "BEGIN";
        } else if (jsonData.contains("\"type\" : \"commit\"") || jsonData.contains("\"type\":\"commit\"")) {
            return "COMMIT";
        }
        return null;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        // Indicate that this processor has executed at least once, so we know whether
        // or not the state values are valid and should be updated
        if (pgEasyReplication == null) {
            try {
                setup(context);
            } catch (ProcessException pe) {
                // Setup failed (e.g., PostgreSQL is down). Yield and retry on next schedule.
                // Do not re-throw to avoid flooding logs with stack traces during outage.
                getLogger().warn("Setup failed, will retry on next run: {}", pe.getMessage());
                context.yield();
                return;
            }
        }

        try {
            List<FlowFile> listFlowFiles = new ArrayList<>();
            for (Event event : getEvents()) {
                List<String> listData = event.getData();

                for (String data : listData) {
                    FlowFile flowFile = session.create();

                    flowFile = session.write(flowFile, out -> out.write(data.getBytes(StandardCharsets.UTF_8)));

                    flowFile = session.putAttribute(flowFile, CoreAttributes.MIME_TYPE.key(), MIME_TYPE_VALUE);

                    // Extract CDC operation type from JSON and set as FlowFile attribute
                    // for PutDatabaseRecord to determine INSERT/UPDATE/DELETE operation
                    String cdcType = extractCdcType(data);
                    if (cdcType == null) {
                        // Skip unsupported events (TRUNCATE, BEGIN, COMMIT, etc.)
                        session.remove(flowFile);
                        continue;
                    }
                    // Only set statement.type for DML events (INSERT/UPDATE/DELETE)
                    // BEGIN/COMMIT should not have statement.type as PutDatabaseRecord cannot handle them
                    if ("INSERT".equals(cdcType) || "UPDATE".equals(cdcType) || "DELETE".equals(cdcType)) {
                        flowFile = session.putAttribute(flowFile, "statement.type", cdcType);
                    }
                    flowFile = session.putAttribute(flowFile, "cdc.type", cdcType);

                    // Extract source table name for multi-table routing
                    String cdcTable = extractTableName(data);
                    if (cdcTable != null) {
                        flowFile = session.putAttribute(flowFile, "cdc.table", cdcTable);
                    }

                    listFlowFiles.add(flowFile);
                }

                lastLSNReceived = event.getLastLSN();
                // If event has no LSN (e.g., snapshot), save a sentinel value to prevent re-snapshot on restart
                if (lastLSNReceived == null && event.isSnapshot()) {
                    lastLSNReceived = 0L;
                }
            }
            session.transfer(listFlowFiles, REL_SUCCESS);

            hasRun.set(true);
        } catch (CDCException cdcException) {
            // Log at WARN level to avoid flooding logs during connection issues.
            // The processor will automatically reconnect on next run.
            String causeMsg = cdcException.getCause() != null ? cdcException.getCause().getMessage() : cdcException.getMessage();
            getLogger().warn("Failed to retrieve events, will attempt reconnection on next run: {}", causeMsg);
            // Reset replication state to trigger reconnection on next onTrigger
            resetConnection();
            context.yield();
        } finally {
            // Always save state and mark as run after onTrigger completes.
            // This prevents re-running snapshot on restart when snapshot was the only output.
            if (hasRun.get() && lastLSNReceived != null) {
                try {
                    updateState(context.getStateManager());
                } catch (IOException e) {
                    getLogger().warn("Failed to save state: {}", e.getMessage());
                }
            }
        }
    }

    /**
     * Reset all connection and replication state so that the next onTrigger
     * call will re-initialize from scratch (reconnect, recreate slot stream, etc.).
     * This is called when a connection error is detected to enable automatic recovery.
     */
    private void resetConnection() {
        if (connectionManager != null) {
            connectionManager.closeAll();
        }
        pgEasyReplication = null;
        connectionManager = null;
    }
}
