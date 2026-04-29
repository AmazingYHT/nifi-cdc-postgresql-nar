# CaptureChangePostgreSQL - NiFi 2.9.0 CDC Processor

A custom NiFi processor that captures Change Data Capture (CDC) events from PostgreSQL via Logical Replication. Supports INSERT, UPDATE, DELETE operations and outputs events as JSON FlowFiles.

**Compatible with NiFi 2.9.0 | Java 21 | PostgreSQL 10+**

[中文文档](README_CN.md) | English

---

## Table of Contents

- [Project Structure](#project-structure)
- [Module Description](#module-description)
- [Processor Configuration](#processor-configuration)
- [Build & Compile](#build--compile)
  - [Prerequisites](#prerequisites)
  - [Dependency Management](#dependency-management)
  - [Maven Settings](#maven-settings)
  - [Build Steps](#build-steps)
  - [Build Performance Tips](#build-performance-tips)
  - [Build Troubleshooting](#build-troubleshooting)
- [Deployment](#deployment)
- [PostgreSQL Setup](#postgresql-setup)
- [NiFi Data Flow Example](#nifi-data-flow-example)
- [Multi-Table CDC](#multi-table-cdc)
- [FlowFile Attributes](#flowfile-attributes)
- [CDC Event Format](#cdc-event-format)
- [Known Limitations](#known-limitations)
- [Changelog](#changelog)

---

## Project Structure

```
nifi-cdc-postgresql-bundle/
├── pom.xml                                          # Bundle aggregator POM
├── nifi-cdc-postgresql-processors/
│   ├── pom.xml                                      # Processors module POM
│   └── src/
│       ├── main/
│       │   ├── java/org/apache/nifi/cdc/postgresql/
│       │   │   ├── processors/
│       │   │   │   └── CaptureChangePostgreSQL.java # Main processor
│       │   │   └── replication/
│       │   │       ├── CDCException.java            # Custom exception
│       │   │       ├── Column.java                  # Column metadata
│       │   │       ├── ConnectionManager.java       # DB connection management
│       │   │       ├── Decode.java                  # WAL message decoder
│       │   │       ├── Event.java                   # CDC event model
│       │   │       ├── PGEasyReplication.java       # Replication stream handler
│       │   │       ├── Relation.java                # Table relation metadata
│       │   │       ├── Snapshot.java                # Initial snapshot logic
│       │   │       ├── Stream.java                  # Binary stream utilities
│       │   │       └── TupleData.java               # Row data container
│       │   └── resources/
│       │       └── META-INF/
│       │           └── services/
│       │               └── org.apache.nifi.processor.Processor  # SPI registration
│       └── test/
│           └── java/org/apache/nifi/cdc/postgresql/
│               └── processors/
│                   └── CaptureChangePostgreSQLTest.java
└── nifi-cdc-postgresql-nar/
    ├── pom.xml                                      # NAR packaging POM
    └── src/main/resources/META-INF/
        ├── LICENSE
        └── NOTICE
```

---

## Module Description

### CaptureChangePostgreSQL (Processor)

The main processor that connects to PostgreSQL via logical replication protocol and streams CDC events as JSON FlowFiles.

**Key features:**
- Connects to PostgreSQL using replication protocol (`pgoutput` plugin)
- Supports INSERT, UPDATE, DELETE operations
- Optional initial full snapshot on first start (output format unified with incremental CDC, no downstream changes needed)
- Streaming snapshot: O(single row) memory usage regardless of table size
- Cluster-wide state management via NiFi State Manager
- Automatic replication slot creation and LSN tracking
- Timestamp formatting for MySQL compatibility (removes timezone suffix and microseconds; supports both `timestamptz` and `timestamp without time zone`)
- Sets `statement.type` FlowFile attribute for PutDatabaseRecord compatibility (only for DML events, not BEGIN/COMMIT)
- Sets `cdc.table` FlowFile attribute for multi-table routing
- Automatic reconnection on connection failure (firewall/NAT disconnect, PostgreSQL restart)
- Configurable connection parameters (SSL Mode, Connect Timeout, TCP Keep Alive) as UI dropdown/text fields
- Safe connection lifecycle: `ConnectionManager.closeAll()` prevents connection leaks on any failure path
- Driver registration deduplication: prevents memory leak from repeated DriverShim registration on reconnection

### replication package

Internal classes that handle the PostgreSQL logical replication wire protocol:

| Class | Description |
|-------|-------------|
| `PGEasyReplication` | Main replication loop, manages connection lifecycle |
| `ConnectionManager` | Creates and manages SQL and replication connections; supports full JDBC URL or host:port shorthand; configurable SSL mode, connect timeout, and TCP keep-alive; replication-specific parameters only added to replication connections |
| `Decode` | Decodes WAL binary messages into structured events; formats timestamps |
| `Stream` | Low-level binary stream reading utilities |
| `Snapshot` | Performs initial table snapshot using streaming COPY protocol; O(single row) memory usage; output format unified with incremental CDC (each row as INSERT event) |
| `Event` | Represents a single CDC event with type, LSN, and data |
| `Relation` | Table metadata (column names, types, OID) |
| `Column` | Individual column metadata |
| `TupleData` | Row data as key-value map |
| `CDCException` | Custom exception for CDC-specific errors |

---

## Processor Configuration

### Required Properties

| Property | Default | Description |
|----------|---------|-------------|
| **PostgreSQL Nodes** | - | A list of hostname/port entries corresponding to nodes in a PostgreSQL cluster. For example `postgresql.myhost.com:5432` or `host1:5432,host2:5432` for HA. Also supports full JDBC URL: `jdbc:postgresql://host:5432/db?params`. |
| **PostgreSQL Driver Class Name** | `org.postgresql.Driver` | The class name of the PostgreSQL JDBC driver. |
| **Database** | - | The name of the PostgreSQL database to connect to. |
| **Username** | - | Username to access PostgreSQL. The user must have REPLICATION privilege or be a superuser. |
| **Publication** | - | PostgreSQL logical replication publication name. A publication defines a set of tables whose data changes are replicated. Must be created in PostgreSQL via `CREATE PUBLICATION` before starting this processor. |
| **Slot Name** | - | A unique, cluster-wide identifier for the logical replication slot. The name can contain lower-case letters, numbers, and underscores. If the slot does not exist, it will be created automatically. Existing slots can be viewed in the `pg_replication_slots` system view. |
| **Snapshot on Start** | `false` | Specifies whether to perform an initial full data snapshot of all published tables on first start. When enabled, all existing table data is exported first, then streaming CDC begins. Recommended to set to `true` for first-time CDC setup. |
| **Include Begin/Commit Events** | `false` | Specifies whether to emit BEGIN and COMMIT transaction boundary events. When enabled, each transaction produces additional FlowFiles. When disabled, only DML events (INSERT/UPDATE/DELETE) are emitted, which improves performance. |
| **Drop Slot If Exists** | `false` | When enabled, drops and recreates the replication slot on processor start. WARNING: dropping a replication slot causes any unconsumed WAL data to be lost. Normally this should remain disabled. |

### Optional Properties

| Property | Default | Description | Recommendation |
|----------|---------|-------------|----------------|
| **Password** | - | Password to access PostgreSQL. | Recommended to fill in. Leave empty for empty password. |
| **PostgreSQL Driver Location(s)** | - | Comma-separated list of files/folders and/or URLs containing the PostgreSQL JDBC driver JAR. If not specified, the driver will be loaded from the NiFi lib directory. | Not required if driver is in NiFi lib. Specify custom path if using a separate driver location. |
| **Simple Events** | `true` | When enabled, output events contain only the table name and changed data, omitting internal fields such as xid, LSN, numColumns, and TupleType. | Default `true` is optimal. Set to `false` for debugging to see full protocol details. |
| **Initial LSN** | - | An initial Log Sequence Number (LSN) to start consuming from. Only used on first run when no LSN is stored in processor state. Normally this does not need to be set manually. | Usually leave empty. Only set when re-consuming from a specific LSN position. |
| **SSL Mode** | - | PostgreSQL SSL connection mode. Dropdown: `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`. Leave empty to use PostgreSQL default. See [SSL Mode Options](#ssl-mode-options) below for details. | Set to `disable` for non-SSL, `require` for SSL enforced, or `prefer` to try SSL first. |
| **Connect Timeout (seconds)** | - | Socket connect timeout in seconds. `0` means no timeout. Leave empty to use PostgreSQL default. | Recommended: `30`. |
| **TCP Keep Alive** | - | Enable TCP keepalive probes to prevent connection drops by firewalls or NAT gateways. Dropdown: `true`, `false`. | **Recommended: `true`** for long-running replication connections. |

#### SSL Mode Options

| Value | Behavior | When to Use |
|-------|----------|-------------|
| `disable` | No SSL encryption. Connection is plaintext. | Local development, trusted internal network, or when SSL is not configured on PostgreSQL. |
| `allow` | Prefer non-SSL first. If the server supports SSL and requires it, SSL will be used as a fallback. | Rarely used. Only when you want to try non-SSL but accept SSL if the server insists. |
| `prefer` | Try SSL first, fallback to non-SSL if SSL fails. This is the PostgreSQL JDBC driver's default behavior when no sslmode is specified. | Most common choice for mixed environments where some servers use SSL and some don't. |
| `require` | SSL encryption is required. The connection will fail if the server does not support SSL. Data is encrypted but the server certificate is **not** verified (vulnerable to man-in-the-middle attacks). | When data must be encrypted in transit but you don't have CA certificates configured. |
| `verify-ca` | SSL encryption is required **and** the server certificate is verified against the configured CA (Certificate Authority) certificates. The server hostname is **not** checked against the certificate. | When you have CA certificates and want to verify the server's identity but don't need hostname validation. |
| `verify-full` | SSL encryption is required, server certificate is verified against CA certificates, **and** the server hostname must match the certificate's CN (Common Name) or SAN (Subject Alternative Name). | Highest security level. Recommended for production environments with properly configured SSL certificates. |

> **How to choose:**
> - Internal network without SSL → `disable`
> - Internal network, PostgreSQL has SSL configured → `prefer`
> - Cross-network, need encryption → `require`
> - Production with CA certificates → `verify-ca` or `verify-full`
> - Leave empty → uses PostgreSQL JDBC driver default (equivalent to `prefer`)

---

## Build & Compile

### Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| **JDK** | 21+ | Required by NiFi 2.9.0. OpenJDK 21 recommended. |
| **Maven** | 3.9.14+ | NiFi root POM has enforcer check. Use `-Denforcer.skip=true` to bypass. |
| **NiFi Source** | 2.9.0 | Clone `rel/nifi-2.9.0` branch from GitHub. |

### Dependency Management

All external dependencies use `provided` scope. The NAR only contains `nifi-cdc-postgresql-processors-2.9.0.jar` (~40 KB). Everything else is provided by the NiFi framework at runtime:

| Dependency | Scope | Provided By |
|-----------|-------|-------------|
| `nifi-api` | compile | Bundled in NAR |
| `nifi-utils` | provided | NiFi framework |
| `postgresql` | provided | NiFi `lib/` directory |
| `jackson-databind` | provided | NiFi framework |
| `nifi-mock` | test | Test only |
| `junit-jupiter` | test | Test only |

### Maven Settings

Create or update `~/.m2/settings.xml`. The **Shibboleth repository** is mandatory because NiFi depends on `opensaml` which is only available from Shibboleth.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<settings xmlns="http://maven.apache.org/SETTINGS/1.2.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.2.0 https://maven.apache.org/xsd/settings-1.2.0.xsd">

  <localRepository>${user.home}/.m2/repository</localRepository>

  <mirrors>
    <!-- Aliyun mirror for faster downloads, EXCLUDE shibboleth -->
    <mirror>
      <id>aliyun</id>
      <mirrorOf>*,!shibboleth</mirrorOf>
      <name>Aliyun Maven Mirror</name>
      <url>https://maven.aliyun.com/repository/public</url>
    </mirror>
  </mirrors>

  <profiles>
    <profile>
      <id>nifi</id>
      <repositories>
        <!-- Shibboleth repository: required for opensaml dependencies -->
        <repository>
          <id>shibboleth</id>
          <url>https://build.shibboleth.net/nexus/content/repositories/releases/</url>
          <releases><enabled>true</enabled></releases>
          <snapshots><enabled>false</enabled></snapshots>
        </repository>
        <!-- Apache snapshots -->
        <repository>
          <id>apache.snapshots</id>
          <url>https://repository.apache.org/snapshots</url>
          <releases><enabled>false</enabled></releases>
          <snapshots><enabled>true</enabled></snapshots>
        </repository>
      </repositories>
      <pluginRepositories>
        <pluginRepository>
          <id>shibboleth</id>
          <url>https://build.shibboleth.net/nexus/content/repositories/releases/</url>
          <releases><enabled>true</enabled></releases>
          <snapshots><enabled>false</enabled></snapshots>
        </pluginRepository>
      </pluginRepositories>
    </profile>
  </profiles>

  <activeProfiles>
    <activeProfile>nifi</activeProfile>
  </activeProfiles>

</settings>
```

**Key points:**
- `mirrorOf=*,!shibboleth` ensures Shibboleth repository requests go directly to the source, not through the mirror.
- If you use other mirrors (e.g., Huawei Cloud), make sure to add `!shibboleth` to their `mirrorOf` as well.

### Build Steps

#### Step 1: Clone NiFi Source

```bash
git clone --depth 1 --branch rel/nifi-2.9.0 https://github.com/apache/nifi.git
cd nifi
```

#### Step 2: Copy This Bundle into NiFi Source Tree

```bash
# Copy the entire bundle directory
cp -r /path/to/nifi-cdc-postgresql-bundle nifi-extension-bundles/

# Register the module in the parent POM
# Add <module>nifi-cdc-bundle</module> to nifi-extension-bundles/pom.xml <modules> section
```

#### Step 3: Build

```bash
# Option A: Build only the CDC bundle (faster, recommended)
mvn clean install -DskipTests -Denforcer.skip=true -U \
    -pl :nifi-cdc-postgresql-nar -am

# Option B: Build entire NiFi (slower, ~10-20 minutes)
mvn clean install -DskipTests -Denforcer.skip=true -U
```

#### Step 4: Locate NAR File

```
nifi-extension-bundles/nifi-cdc-bundle/nifi-cdc-postgresql-nar/target/nifi-cdc-postgresql-nar-2.9.0.nar
```

### Build Performance Analysis

The first build takes ~8-10 minutes because Maven must compile upstream NiFi modules. Here is a breakdown from a real build:

| Module | Time | Notes |
|--------|------|-------|
| `nifi-standard-services-api-nar` | ~3 min | Largest upstream dependency |
| `nifi-extension-bom` | ~1 min | Resolves all extension dependency versions |
| `nifi-standard-shared-nar` | ~1 min | Shared NAR packaging |
| `nifi-expression-language` | ~55s | Expression language engine |
| `nifi` (root POM) | ~47s | Root POM resolution |
| `nifi-parameter` | ~39s | Parameter system |
| `nifi-standard-shared-bom` | ~35s | Shared BOM resolution |
| **`nifi-cdc-postgresql-bundle`** | **~7s** | **Our CDC bundle (processors + NAR)** |
| **Total** | **~8:51 min** | |

> **Key insight:** The CDC bundle itself compiles in ~7 seconds. The remaining ~8 minutes is spent compiling upstream NiFi modules (`-am` flag). This is a one-time cost.

### Build Performance Tips

After the first successful build, subsequent builds are much faster because dependencies are cached in `~/.m2/repository`. To speed up builds:

1. **Build only the CDC bundle** (not the entire NiFi):
   ```bash
   mvn clean install -DskipTests -Denforcer.skip=true \
       -pl :nifi-cdc-postgresql-nar -am
   ```

2. **Reuse cached dependencies**: Do NOT delete `~/.m2/repository` between builds. Only clear specific artifacts when encountering cached failures (e.g., `rm -rf ~/.m2/repository/org/opensaml`).

3. **Incremental build**: If you only changed Java source code (not POM), omit `clean`:
   ```bash
   mvn install -DskipTests -Denforcer.skip=true \
       -pl :nifi-cdc-postgresql-nar -am
   ```

4. **Offline build** (after first successful build with all dependencies cached):
   ```bash
   mvn clean install -DskipTests -Denforcer.skip=true -o \
       -pl :nifi-cdc-postgresql-nar -am
   ```

5. **Network proxy**: If building behind a firewall, configure Maven proxy in `settings.xml`:
   ```xml
   <proxies>
     <proxy>
       <id>http-proxy</id>
       <active>true</active>
       <protocol>https</protocol>
       <host>127.0.0.1</host>
       <port>18080</port>
     </proxy>
   </proxies>
   ```

### Build Troubleshooting

#### Problem 1: `opensaml-saml-api:pom:5.1.6 was not found`

**Cause:** The `opensaml` dependency is hosted on Shibboleth repository, not Maven Central. If your Maven mirror intercepts all requests, it will fail.

**Solution:**
1. Add `!shibboleth` to your mirror's `mirrorOf` attribute.
2. Add Shibboleth repository to your settings.xml profile (see Maven Settings above).
3. Clear cached failure:
   ```bash
   # Linux/Mac
   rm -rf ~/.m2/repository/org/opensaml
   # Windows
   rd /s /q "%USERPROFILE%\.m2\repository\org\opensaml"
   ```
4. Rebuild with `-U` flag to force update.

#### Problem 2: `ExpressionLanguageScope.VARIABLE_REGISTRY` compilation error

**Cause:** `VARIABLE_REGISTRY` was removed in NiFi 2.8.0+.

**Solution:** All occurrences in the source code have been replaced with `ExpressionLanguageScope.ENVIRONMENT`.

#### Problem 3: Maven version too old

**Cause:** NiFi 2.9.0 root POM requires Maven 3.9.14+.

**Solution:** Upgrade Maven:
```bash
curl -fsSL https://dlcdn.apache.org/maven/maven-3/3.9.15/binaries/apache-maven-3.9.15-bin.tar.gz -o maven.tar.gz
tar xzf maven.tar.gz
export PATH=/path/to/apache-maven-3.9.15/bin:$PATH
```

#### Problem 4: `oid type M not known and not a number` at runtime

**Cause:** PostgreSQL JDBC driver 42.7.x uses extended query protocol for replication connections.

**Solution:** Fixed in source code by passing `preferQueryMode=simple` in the JDBC URL directly.

#### Problem 5: MySQL `Data truncation: #22007` datetime error

**Cause:** PostgreSQL `timestamptz` outputs timestamps with timezone suffix (`+08`) and microseconds, which MySQL `datetime` cannot parse.

**Solution:** Fixed in `Decode.java` via `formatTimestamp()`. Output: `YYYY-MM-DD HH:MM:SS`. No `ReplaceText` processor needed.

#### Problem 6: `transfer relationship not specified` runtime error

**Cause:** Unsupported CDC events (TRUNCATE, BEGIN, COMMIT) were skipped without removing the created FlowFile.

**Solution:** Fixed by calling `session.remove(flowFile)` before `continue`.

#### Problem 7: DELETE not working with PutDatabaseRecord

**Cause:**
1. `statement.type` must be **uppercase** (`DELETE` not `delete`). PutDatabaseRecord uses case-sensitive `valueOf()`.
2. Statement Type must be `Use statement.type Attribute` (not `UPSERT`).
3. **Update Keys** and **Delete Keys** must be configured.

**Solution:** Source code sets uppercase values. PutDatabaseRecord config: Statement Type = `Use statement.type Attribute`, Update Keys = `id`, Delete Keys = `id`.

#### Problem 8: NiFi develocity extension download failure

**Cause:** NiFi root POM includes `.mvn/extensions.xml` that references a develocity plugin.

**Solution:** Delete the extensions file before building:
```bash
rm -f nifi/.mvn/extensions.xml
```

#### Problem 9: `Connection reset` / `你的主机中的软件中止了一个已建立的连接`

**Cause:** The replication connection is a long-lived TCP connection. Firewalls, NAT gateways, or load balancers may terminate idle connections after a timeout (typically 5-15 minutes). This causes `java.net.SocketException: Connection reset` when the processor tries to read the next CDC event.

**Solution:**
1. Set **TCP Keep Alive** to `true` in processor properties to send periodic keepalive probes.
2. The processor also has automatic reconnection logic — when a connection reset is detected, it will close stale connections and reconnect automatically on the next scheduling cycle.
3. If the issue persists, reduce the idle timeout on your network device, or set **Connect Timeout** to a reasonable value (e.g., `30` seconds).

#### Problem 10: `Database connection failed when writing to copy`

**Cause:** Same root cause as Problem 9 — the replication connection was terminated by a network device while the processor was waiting for CDC events.

**Solution:** Same as Problem 9 — enable TCP Keep Alive and ensure automatic reconnection is available (included in the processor).

---

## Deployment

```bash
# Copy NAR to NiFi lib directory
cp nifi-cdc-postgresql-nar-2.9.0.nar /opt/nifi/nifi-current/lib/

# Restart NiFi
/opt/nifi/nifi-current/bin/nifi.sh restart

# Verify processor is loaded
# Check NiFi UI: drag processor to canvas and search for "CaptureChangePostgreSQL"
```

**Prerequisites in NiFi `lib/` directory:**

The NAR only contains `nifi-cdc-postgresql-processors-2.9.0.jar` (~40 KB). All external dependencies are provided by the NiFi framework at runtime. You must ensure:

1. **PostgreSQL JDBC driver** (`postgresql-42.7.10.jar` or compatible) exists in NiFi's `lib/` directory. If missing, the processor will fail with `ClassNotFoundException: org.postgresql.Driver` at startup.

---

## PostgreSQL Setup

```sql
-- 1. Ensure wal_level is logical
SHOW wal_level;
-- If not logical:
-- ALTER SYSTEM SET wal_level = logical;
-- SELECT pg_reload_conf();

-- 2. Create publication (add tables as needed)
CREATE PUBLICATION cdc_application_pub FOR TABLE public.application_1;
ALTER PUBLICATION cdc_application_pub ADD TABLE public.other_table;

-- 3. Verify publication
SELECT * FROM pg_publication_tables;

-- 4. (Optional) Create replication slot manually
SELECT pg_create_logical_replication_slot('nifi_cdc_slot', 'pgoutput');

-- 5. Verify replication slot
SELECT slot_name, slot_type, plugin, active FROM pg_replication_slots;
```

**Requirements:**
- PostgreSQL 10+ (for logical replication support)
- User must have REPLICATION privilege or be a superuser
- `wal_level` must be set to `logical`

---

## NiFi Data Flow Example

### Single Table CDC (PostgreSQL to MySQL)

```
CaptureChangePostgreSQL --> JoltTransformJSON --> PutDatabaseRecord
```

#### CaptureChangePostgreSQL Configuration

| Property | Value |
|----------|-------|
| PostgreSQL Nodes | `localhost:5432` |
| Database | `data_insight_dev` |
| Username | `postgres` |
| Password | `your_password` |
| Publication | `cdc_application_pub` |
| Slot Name | `nifi_cdc_slot` |
| Snapshot on Start | `true` |

#### JoltTransformJSON Specification

```json
[
  {
    "operation": "shift",
    "spec": {
      "tupleData": {
        "id": "id",
        "app_name": "app_name",
        "access_key_id": "access_key",
        "secret_access_key": "secret_access_key",
        "status": "status",
        "create_time": "create_time",
        "create_by": "create_by",
        "update_time": "update_time",
        "update_by": "update_by",
        "remark": "remark",
        "tenant_id": "tenant_id",
        "dept_id": "dept_id",
        "path": "path",
        "auth_type": "auth_type",
        "scope": "scope",
        "owner_type": "owner_type",
        "owner": "owner",
        "third_id": "third_id",
        "sub_permission": "sub_permission"
      }
    }
  },
  {
    "operation": "modify-overwrite-beta",
    "spec": {
      "id": "=toInt",
      "status": "=toInt",
      "tenant_id": "=toLong",
      "dept_id": "=toLong",
      "auth_type": "=toInt",
      "scope": "=toInt",
      "owner_type": "=toInt",
      "owner": "=toLong",
      "third_id": "=toLong"
    }
  }
]
```

> **Note:** Timestamp fields (`create_time`, `update_time`) are already formatted by the processor. No additional time processing needed in Jolt.

#### PutDatabaseRecord Configuration

| Property | Value |
|----------|-------|
| Record Reader | `JsonTreeReader` |
| Database Type | `MySQL` |
| Statement Type | `Use statement.type Attribute` |
| Database Connection Pooling Service | Your MySQL DBCP service |
| Table Name | `application_sync` |
| Update Keys | `id` |
| Delete Keys | `id` |

---

## Multi-Table CDC

For synchronizing multiple tables, use `RouteOnAttribute` to route events by source table name.

### Data Flow

```
                                    +-> RouteOnAttribute -+
                                    |   public.app_1    --> JoltTransform_1 --> PutDBRecord_1
CaptureChangePostgreSQL ------------+   public.user_info --> JoltTransform_2 --> PutDBRecord_2
                                    |   unmatched       --> Log or discard
                                    +-------------------+
```

### RouteOnAttribute Configuration

| Property Name | Value |
|---|---|
| `public.application_1` | `${cdc.table:equals('public.application_1')}` |
| `public.user_info` | `${cdc.table:equals('public.user_info')}` |

Each branch gets its own JoltTransformJSON (for field mapping) and PutDatabaseRecord (for target table).

---

## FlowFile Attributes

Each FlowFile produced by CaptureChangePostgreSQL has the following attributes:

| Attribute | Example Value | Description |
|-----------|--------------|-------------|
| `statement.type` | `INSERT` / `UPDATE` / `DELETE` | Operation type. Used by PutDatabaseRecord with "Use statement.type Attribute" mode. **Must be uppercase.** |
| `cdc.type` | `INSERT` / `UPDATE` / `DELETE` | Same as statement.type. Useful for logging and monitoring. |
| `cdc.table` | `public.application_1` | Source table name (schema.table). Used for multi-table routing with RouteOnAttribute. |
| `mime.type` | `application/json` | Content type of the FlowFile. |

---

## CDC Event Format

### Simple Events Mode (default, `Simple Events = true`)

```json
{
  "type": "insert",
  "relationName": "public.application_1",
  "tupleData": {
    "id": "1",
    "app_name": "test_app",
    "status": "1",
    "create_time": "2024-08-02 08:54:32",
    "update_time": "2026-04-16 17:54:19"
  }
}
```

### Full Events Mode (`Simple Events = false`)

```json
{
  "type": "update",
  "xid": "12345",
  "lsn": "0/1A2B3C4",
  "relationId": 12345,
  "relationName": "public.application_1",
  "tupleType": "O",
  "numColumns": 19,
  "TupleType": "[...]",
  "tupleData": { ... },
  "tupleType2": "N",
  "tupleData2": { ... }
}
```

### Delete Event

```json
{
  "type": "delete",
  "relationName": "public.application_1",
  "tupleData": {
    "id": "99",
    "app_name": null,
    "status": null
  }
}
```

> **Note:** In delete events, only the key columns and old tuple values are populated. Non-key fields may be null depending on the `tupleType` ('K' for key only, 'O' for old tuple).

---

## Known Limitations

| Limitation | Description |
|-----------|-------------|
| **No TRUNCATE support** | PostgreSQL logical replication TRUNCATE events are silently skipped. |
| **No DDL support** | DDL operations (ALTER TABLE, CREATE INDEX, etc.) are not captured by CDC. |
| **REPLICATION privilege required** | The PostgreSQL user must have REPLICATION privilege or be a superuser. |
| **Single database per processor** | Each processor instance connects to one database. For multiple databases, use multiple processor instances. |
| **Timestamp precision** | Microseconds and timezone are stripped for MySQL compatibility. For sub-second precision, use `datetime(6)` in MySQL and modify `formatTimestamp()` in `Decode.java`. |
| **No schema change propagation** | If the source table schema changes, the processor may need to be restarted. |
| **One replication slot per processor** | PostgreSQL replication slots are exclusive — one slot can only be used by one processor at a time. For parallel CDC, use separate slots and optionally separate publications. |

---

## Changelog

### v2.9.0

- Adapted for NiFi 2.9.0 API compatibility
- Replaced `ExpressionLanguageScope.VARIABLE_REGISTRY` with `ENVIRONMENT`
- Fixed `oid type M not known` error by passing `preferQueryMode=simple` in JDBC URL
- Added automatic timestamp formatting for MySQL compatibility (`Decode.formatTimestamp()`)
- Added `statement.type` FlowFile attribute (uppercase: INSERT/UPDATE/DELETE) for PutDatabaseRecord compatibility
- Added `cdc.table` FlowFile attribute for multi-table routing
- Added `cdc.type` FlowFile attribute for monitoring
- Skip unsupported events (TRUNCATE, BEGIN, COMMIT) with proper FlowFile cleanup
- Added PostgreSQL Driver Class Name property with default `org.postgresql.Driver`
- Added PostgreSQL Driver Location(s) property (optional, defaults to NiFi lib)
- All external dependencies (postgresql, nifi-utils, jackson) set to `provided` scope
- NAR size reduced to ~50 KB (processor only, no bundled dependencies)
- **ConnectionManager JDBC URL optimization:**
  - Smart JDBC URL detection: supports both full URL (`jdbc:postgresql://host:5432/db`) and host:port shorthand (`host:5432`)
  - Replication-specific parameters (`preferQueryMode=simple`, `assumeMinServerVersion=10`, `replication=database`) only added to replication connections
  - SQL connection (short-lived, used for slot creation and metadata queries) does not include replication parameters
- **Connection parameters as configurable properties (no longer hardcoded):**
  - SSL Mode: dropdown selection (`disable`/`allow`/`prefer`/`require`/`verify-ca`/`verify-full`)
  - Connect Timeout (seconds): configurable socket connect timeout
  - TCP Keep Alive: dropdown selection (`true`/`false`), recommended `true` for long-running connections
- **Automatic reconnection on connection failure:**
  - When replication connection is reset by firewall/NAT gateway, processor no longer throws unrecoverable ProcessException
  - Automatically closes stale connections, resets state, and reconnects on next scheduling cycle
  - Resumes from last saved LSN position after reconnection
  - Setup failure during reconnection logs at WARN level (no stack trace flooding)
- **Connection leak prevention:**
  - `ConnectionManager.closeAll()` safely closes both SQL and replication connections, never throws
  - All failure paths (stop, reset, setup failure) use `closeAll()` to guarantee no leaked connections
  - Connection fields set to `null` after close to prevent double-close
- **Snapshot improvements:**
  - Output format unified with incremental CDC: each row is a separate `{"type":"insert",...}` event
  - Downstream processors (RouteOnAttribute, JoltTransformJSON, PutDatabaseRecord) require zero changes
  - Streaming COPY protocol: O(single row) memory usage instead of O(entire table), prevents OOM on large tables
  - UTF-8 safe: uses `ByteArrayOutputStream` with proper UTF-8 decoding, supports Chinese and other multi-byte characters
  - Timestamp formatting applied to snapshot data (same as incremental CDC)
  - Progress logging every 100,000 rows during snapshot
  - Snapshot completion saves state to prevent re-snapshot on restart
- **Timestamp formatting improvements:**
  - Supports `timestamp without time zone` (no timezone suffix, e.g., `2024-08-02 08:54:32.148`)
  - Supports 4-digit timezone offsets (e.g., `+0800` in addition to `+08`)
  - `formatTimestamp()` made public static for reuse in Snapshot
- **Bug fixes:**
  - Fixed NPE in `stop()` when `connectionManager` is null (after `resetConnection()`)
  - Fixed `@OnStopped` and `@OnShutdown` throwing ProcessException (changed to `getLogger().error()`)
  - Fixed DriverShim registered multiple times on reconnection (memory leak)
  - Fixed `setup()` failure leaving SQL connection open (connection leak)
  - Fixed snapshot not saving state when no CDC events follow (caused re-snapshot on restart)
  - Fixed `statement.type` set to BEGIN/COMMIT for transaction boundary events (downstream PutDatabaseRecord error)
  - Fixed `Stream.readStream()` not sending replication feedback before break
  - Fixed snapshot UTF-8 encoding corruption (Chinese characters garbled) caused by byte-to-char casting in streaming OutputStream; replaced with `ByteArrayOutputStream` + proper UTF-8 decoding
