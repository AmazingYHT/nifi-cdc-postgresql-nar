# CaptureChangePostgreSQL - NiFi 2.9.0 CDC 处理器

一个自定义的 NiFi 处理器，通过逻辑复制从 PostgreSQL 捕获变更数据捕获（CDC）事件。支持 INSERT、UPDATE、DELETE 操作，并以 JSON FlowFile 格式输出事件。

**兼容 NiFi 2.9.0 | Java 21 | PostgreSQL 10+**

English | [中文文档](README_CN.md)

---

## 目录

- [1. 项目结构](#1-项目结构)
- [2. 模块说明](#2-模块说明)
- [3. 处理器配置](#3-处理器配置)
  - [3.1 必填属性](#31-必填属性)
  - [3.2 可选属性](#32-可选属性)
  - [3.3 SSL 模式选项](#33-ssl-模式选项)
- [4. 构建与编译](#4-构建与编译)
  - [4.1 前置条件](#41-前置条件)
  - [4.2 依赖管理](#42-依赖管理)
  - [4.3 Maven 设置](#43-maven-设置)
  - [4.4 构建步骤](#44-构建步骤)
  - [4.5 构建性能分析](#45-构建性能分析)
  - [4.6 构建性能优化建议](#46-构建性能优化建议)
  - [4.7 构建问题排查](#47-构建问题排查)
- [5. 部署](#5-部署)
- [6. PostgreSQL 配置](#6-postgresql-配置)
- [7. 完整数据流架构](#7-完整数据流架构)
  - [7.1 单表数据流](#71-单表数据流)
  - [7.2 多表数据流](#72-多表数据流)
  - [7.3 连接关系](#73-连接关系)
- [8. NiFi 数据流示例](#8-nifi-数据流示例)
  - [8.1 单表 CDC（PostgreSQL 到 MySQL）](#81-单表-cdcpostgresql-到-mysql)
  - [8.2 CaptureChangePostgreSQL 配置](#82-capturechangepostgresql-配置)
  - [8.3 JoltTransformJSON 规范](#83-jolttransformjson-规范)
  - [8.4 PutDatabaseRecord 配置](#84-putdatabaserecord-配置)
- [9. 多表 CDC](#9-多表-cdc)
  - [9.1 RouteOnAttribute 配置](#91-routeonattribute-配置)
  - [9.2 路由优先级](#92-路由优先级)
- [10. JoltTransformJSON 详细说明](#10-jolttransformjson-详细说明)
  - [10.1 用途](#101-用途)
  - [10.2 Jolt 规范模板](#102-jolt-规范模板)
  - [10.3 Jolt 函数参考](#103-jolt-函数参考)
  - [10.4 现有 Jolt 规范](#104-现有-jolt-规范)
- [11. PutDatabaseRecord 详细说明](#11-putdatabaserecord-详细说明)
  - [11.1 必填配置](#111-必填配置)
  - [11.2 Statement Type 行为](#112-statement-type-行为)
  - [11.3 关键配置注意事项](#113-关键配置注意事项)
- [12. FlowFile 属性](#12-flowfile-属性)
- [13. CDC 事件格式](#13-cdc-事件格式)
  - [13.1 简单事件模式（默认）](#131-简单事件模式默认)
  - [13.2 完整事件模式](#132-完整事件模式)
  - [13.3 删除事件](#133-删除事件)
- [14. 添加新表到 CDC](#14-添加新表到-cdc)
- [15. 快照（全量初始加载）](#15-快照全量初始加载)
  - [15.1 工作原理](#151-工作原理)
  - [15.2 快照与增量输出格式对比](#152-快照与增量输出格式对比)
  - [15.3 快照行为](#153-快照行为)
  - [15.4 内存安全性](#154-内存安全性)
- [16. 自动重连](#16-自动重连)
  - [16.1 支持的场景](#161-支持的场景)
  - [16.2 重连流程](#162-重连流程)
  - [16.3 重连期间的日志输出](#163-重连期间的日志输出)
  - [16.4 推荐配置](#164-推荐配置)
- [17. 复制槽管理](#17-复制槽管理)
  - [17.1 复制槽排他性](#171-复制槽排他性)
  - [17.2 多处理器配置](#172-多处理器配置)
  - [17.3 发布隔离](#173-发布隔离)
  - [17.4 复制槽冲突排查](#174-复制槽冲突排查)
- [18. NiFi REST API - 创建处理器](#18-nifi-rest-api---创建处理器)
  - [18.1 API 基础 URL](#181-api-基础-url)
  - [18.2 创建 CaptureChangePostgreSQL](#182-创建-capturechangepostgresql)
  - [18.3 创建 JoltTransformJSON](#183-创建-jolttransformjson)
  - [18.4 创建 PutDatabaseRecord](#184-创建-putdatabaserecord)
  - [18.5 创建 RouteOnAttribute](#185-创建-routeonattribute)
  - [18.6 API 属性键参考](#186-api-属性键参考)
  - [18.7 API 通用说明](#187-api-通用说明)
- [19. 已知限制](#19-已知限制)
- [20. 更新日志](#20-更新日志)

---

## 1. 项目结构

```
nifi-cdc-postgresql-bundle/
├── pom.xml                                          # Bundle 聚合 POM
├── nifi-cdc-postgresql-processors/
│   ├── pom.xml                                      # 处理器模块 POM
│   └── src/
│       ├── main/
│       │   ├── java/org/apache/nifi/cdc/postgresql/
│       │   │   ├── processors/
│       │   │   │   └── CaptureChangePostgreSQL.java # 主处理器
│       │   │   └── replication/
│       │   │       ├── CDCException.java            # 自定义异常
│       │   │       ├── Column.java                  # 列元数据
│       │   │       ├── ConnectionManager.java       # 数据库连接管理
│       │   │       ├── Decode.java                  # WAL 消息解码器
│       │   │       ├── Event.java                   # CDC 事件模型
│       │   │       ├── PGEasyReplication.java       # 复制流处理器
│       │   │       ├── Relation.java                # 表关系元数据
│       │   │       ├── Snapshot.java                # 初始快照逻辑
│       │   │       ├── Stream.java                  # 二进制流工具
│       │   │       └── TupleData.java               # 行数据容器
│       │   └── resources/
│       │       └── META-INF/
│       │           └── services/
│       │               └── org.apache.nifi.processor.Processor  # SPI 注册
│       └── test/
│           └── java/org/apache/nifi/cdc/postgresql/
│               └── processors/
│                   └── CaptureChangePostgreSQLTest.java
└── nifi-cdc-postgresql-nar/
    ├── pom.xml                                      # NAR 打包 POM
    └── src/main/resources/META-INF/
        ├── LICENSE
        └── NOTICE
```

---

## 2. 模块说明

### CaptureChangePostgreSQL（处理器）

主处理器，通过逻辑复制协议连接 PostgreSQL，将 CDC 事件以 JSON FlowFile 形式流式输出。

**核心功能：**
- 使用复制协议（`pgoutput` 插件）连接 PostgreSQL
- 支持 INSERT、UPDATE、DELETE 操作
- 可选的首次启动全量快照（输出格式与增量 CDC 统一，下游无需任何修改）
- 流式快照：无论表大小，内存使用量为 O(单行)
- 通过 NiFi 状态管理器进行集群范围的状态管理
- 自动创建复制槽并跟踪 LSN
- 时间戳格式化以兼容 MySQL（移除时区后缀和微秒；支持 `timestamptz` 和 `timestamp without time zone`）
- 设置 `statement.type` FlowFile 属性以兼容 PutDatabaseRecord（仅对 DML 事件生效，不包括 BEGIN/COMMIT）
- 设置 `cdc.table` FlowFile 属性用于多表路由
- 连接失败时自动重连（防火墙/NAT 断连、PostgreSQL 重启）
- 可配置的连接参数（SSL 模式、连接超时、TCP Keep Alive），以 UI 下拉框/文本框形式提供
- 安全的连接生命周期：`ConnectionManager.closeAll()` 在任何失败路径上防止连接泄漏
- 驱动注册去重：防止重连时重复注册 DriverShim 导致的内存泄漏

### replication 包

处理 PostgreSQL 逻辑复制线路协议的内部类：

| 类 | 描述 |
|-------|-------------|
| `PGEasyReplication` | 主复制循环，管理连接生命周期 |
| `ConnectionManager` | 创建和管理 SQL 及复制连接；支持完整 JDBC URL 或 host:port 简写；可配置 SSL 模式、连接超时和 TCP Keep Alive；复制专用参数仅添加到复制连接 |
| `Decode` | 将 WAL 二进制消息解码为结构化事件；格式化时间戳 |
| `Stream` | 底层二进制流读取工具 |
| `Snapshot` | 使用流式 COPY 协议执行初始表快照；O(单行) 内存使用；输出格式与增量 CDC 统一（每行作为 INSERT 事件） |
| `Event` | 表示单个 CDC 事件，包含类型、LSN 和数据 |
| `Relation` | 表元数据（列名、类型、OID） |
| `Column` | 单个列元数据 |
| `TupleData` | 以键值对形式存储的行数据 |
| `CDCException` | CDC 专用自定义异常 |

---

## 3. 处理器配置

### 3.1 必填属性

| 属性 | 默认值 | 描述 |
|----------|---------|-------------|
| **PostgreSQL Nodes** | - | 对应 PostgreSQL 集群中节点的 hostname/port 列表。例如 `postgresql.myhost.com:5432` 或用于高可用的 `host1:5432,host2:5432`。也支持完整 JDBC URL：`jdbc:postgresql://host:5432/db?params`。 |
| **PostgreSQL Driver Class Name** | `org.postgresql.Driver` | PostgreSQL JDBC 驱动的类名。 |
| **Database** | - | 要连接的 PostgreSQL 数据库名称。 |
| **Username** | - | 访问 PostgreSQL 的用户名。该用户必须具有 REPLICATION 权限或是超级用户。 |
| **Publication** | - | PostgreSQL 逻辑复制发布名称。发布定义了一组要复制数据变更的表。必须在启动此处理器之前通过 `CREATE PUBLICATION` 在 PostgreSQL 中创建。 |
| **Slot Name** | - | 逻辑复制槽的唯一集群范围标识符。名称只能包含小写字母、数字和下划线。如果复制槽不存在，将自动创建。现有复制槽可在 `pg_replication_slots` 系统视图中查看。 |
| **Snapshot on Start** | `false` | 指定是否在首次启动时对所有已发布表执行初始全量数据快照。启用时，先导出所有现有表数据，然后开始流式 CDC。建议首次 CDC 设置时设为 `true`。 |
| **Include Begin/Commit Events** | `false` | 指定是否输出 BEGIN 和 COMMIT 事务边界事件。启用时，每个事务会产生额外的 FlowFile。禁用时，仅输出 DML 事件（INSERT/UPDATE/DELETE），可提高性能。 |
| **Drop Slot If Exists** | `false` | 启用时，在处理器启动时删除并重新创建复制槽。警告：删除复制槽会导致所有未消费的 WAL 数据丢失。通常应保持禁用。 |

### 3.2 可选属性

| 属性 | 默认值 | 描述 | 建议 |
|----------|---------|-------------|----------------|
| **Password** | - | 访问 PostgreSQL 的密码。 | 建议填写。留空表示空密码。 |
| **PostgreSQL Driver Location(s)** | - | 包含 PostgreSQL JDBC 驱动 JAR 的文件/文件夹和/或 URL 的逗号分隔列表。如果未指定，将从 NiFi lib 目录加载驱动。 | 如果驱动在 NiFi lib 中则无需填写。使用独立驱动位置时指定自定义路径。 |
| **Simple Events** | `true` | 启用时，输出事件仅包含表名和变更数据，省略 xid、LSN、numColumns 和 TupleType 等内部字段。 | 默认 `true` 为最优选择。设为 `false` 可用于调试以查看完整协议详情。 |
| **Initial LSN** | - | 开始消费的初始日志序列号（LSN）。仅在首次运行且处理器状态中没有存储 LSN 时使用。通常无需手动设置。 | 通常留空。仅在需要从特定 LSN 位置重新消费时设置。 |
| **SSL Mode** | - | PostgreSQL SSL 连接模式。下拉框：`disable`、`allow`、`prefer`、`require`、`verify-ca`、`verify-full`。留空使用 PostgreSQL 默认值。详见 [SSL 模式选项](#33-ssl-模式选项)。 | 非 SSL 设置为 `disable`，SSL 强制设置为 `require`，或 `prefer` 优先尝试 SSL。 |
| **Connect Timeout (seconds)** | - | 套接字连接超时时间（秒）。`0` 表示无超时。留空使用 PostgreSQL 默认值。 | 建议：`30`。 |
| **TCP Keep Alive** | - | 启用 TCP keepalive 探测以防止防火墙或 NAT 网关断开连接。下拉框：`true`、`false`。 | **建议：`true`**，适用于长时间运行的复制连接。 |

### 3.3 SSL 模式选项

| 值 | 行为 | 使用场景 |
|-------|----------|-------------|
| `disable` | 无 SSL 加密。连接为明文。 | 本地开发、可信内部网络，或 PostgreSQL 未配置 SSL 时。 |
| `allow` | 优先尝试非 SSL。如果服务器支持并要求 SSL，则回退到 SSL。 | 很少使用。仅在希望尝试非 SSL 但接受服务器强制 SSL 时。 |
| `prefer` | 优先尝试 SSL，SSL 失败时回退到非 SSL。这是未指定 sslmode 时 PostgreSQL JDBC 驱动的默认行为。 | 部分服务器使用 SSL、部分不使用的混合环境中最常用。 |
| `require` | 要求 SSL 加密。如果服务器不支持 SSL，连接将失败。数据已加密但**不**验证服务器证书（容易受到中间人攻击）。 | 数据传输必须加密但没有配置 CA 证书时。 |
| `verify-ca` | 要求 SSL 加密**并**根据配置的 CA（证书颁发机构）证书验证服务器证书。**不**检查服务器主机名是否与证书匹配。 | 拥有 CA 证书并希望验证服务器身份但不需要主机名验证时。 |
| `verify-full` | 要求 SSL 加密，验证服务器证书与 CA 证书匹配，**且**服务器主机名必须与证书的 CN（通用名称）或 SAN（主题备用名称）匹配。 | 最高安全级别。建议在已正确配置 SSL 证书的生产环境中使用。 |

> **如何选择：**
> - 内部网络无 SSL → `disable`
> - 内部网络，PostgreSQL 已配置 SSL → `prefer`
> - 跨网络，需要加密 → `require`
> - 生产环境有 CA 证书 → `verify-ca` 或 `verify-full`
> - 留空 → 使用 PostgreSQL JDBC 驱动默认值（等同于 `prefer`）

---

## 4. 构建与编译

### 4.1 前置条件

| 工具 | 版本 | 说明 |
|------|---------|-------|
| **JDK** | 21+ | NiFi 2.9.0 要求。推荐 OpenJDK 21。 |
| **Maven** | 3.9.14+ | NiFi 根 POM 有 enforcer 检查。使用 `-Denforcer.skip=true` 绕过。 |
| **NiFi 源码** | 2.9.0 | 从 GitHub 克隆 `rel/nifi-2.9.0` 分支。 |

### 4.2 依赖管理

所有外部依赖使用 `provided` 作用域。NAR 仅包含 `nifi-cdc-postgresql-processors-2.9.0.jar`（约 40 KB）。其他所有依赖由 NiFi 框架在运行时提供：

| 依赖 | 作用域 | 提供方 |
|-----------|-------|-------------|
| `nifi-api` | compile | 打包在 NAR 中 |
| `nifi-utils` | provided | NiFi 框架 |
| `postgresql` | provided | NiFi `lib/` 目录 |
| `jackson-databind` | provided | NiFi 框架 |
| `nifi-mock` | test | 仅测试 |
| `junit-jupiter` | test | 仅测试 |

### 4.3 Maven 设置

创建或更新 `~/.m2/settings.xml`。**Shibboleth 仓库**是必需的，因为 NiFi 依赖 `opensaml`，该依赖仅可从 Shibboleth 获取。

```xml
<?xml version="1.0" encoding="UTF-8"?>
<settings xmlns="http://maven.apache.org/SETTINGS/1.2.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.2.0 https://maven.apache.org/xsd/settings-1.2.0.xsd">

  <localRepository>${user.home}/.m2/repository</localRepository>

  <mirrors>
    <!-- 阿里云镜像加速下载，排除 shibboleth -->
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
        <!-- Shibboleth 仓库：opensaml 依赖所需 -->
        <repository>
          <id>shibboleth</id>
          <url>https://build.shibboleth.net/nexus/content/repositories/releases/</url>
          <releases><enabled>true</enabled></releases>
          <snapshots><enabled>false</enabled></snapshots>
        </repository>
        <!-- Apache 快照仓库 -->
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

**关键要点：**
- `mirrorOf=*,!shibboleth` 确保 Shibboleth 仓库请求直接访问源站，不经过镜像。
- 如果使用其他镜像（如华为云），请确保在其 `mirrorOf` 中也添加 `!shibboleth`。

### 4.4 构建步骤

#### 步骤 1：克隆 NiFi 源码

```bash
git clone --depth 1 --branch rel/nifi-2.9.0 https://github.com/apache/nifi.git
cd nifi
```

#### 步骤 2：将此 Bundle 复制到 NiFi 源码树中

```bash
# 复制整个 bundle 目录
cp -r /path/to/nifi-cdc-postgresql-bundle nifi-extension-bundles/

# 在父 POM 中注册模块
# 在 nifi-extension-bundles/pom.xml 的 <modules> 部分添加 <module>nifi-cdc-bundle</module>
```

#### 步骤 3：构建

```bash
# 选项 A：仅构建 CDC bundle（更快，推荐）
mvn clean install -DskipTests -Denforcer.skip=true -U \
    -pl :nifi-cdc-postgresql-nar -am

# 选项 B：构建整个 NiFi（较慢，约 10-20 分钟）
mvn clean install -DskipTests -Denforcer.skip=true -U
```

#### 步骤 4：定位 NAR 文件

```
nifi-extension-bundles/nifi-cdc-bundle/nifi-cdc-postgresql-nar/target/nifi-cdc-postgresql-nar-2.9.0.nar
```

### 4.5 构建性能分析

首次构建大约需要 8-10 分钟，因为 Maven 必须编译上游 NiFi 模块。以下是实际构建的时间分解：

| 模块 | 时间 | 说明 |
|--------|------|-------|
| `nifi-standard-services-api-nar` | ~3 分钟 | 最大的上游依赖 |
| `nifi-extension-bom` | ~1 分钟 | 解析所有扩展依赖版本 |
| `nifi-standard-shared-nar` | ~1 分钟 | 共享 NAR 打包 |
| `nifi-expression-language` | ~55 秒 | 表达式语言引擎 |
| `nifi`（根 POM） | ~47 秒 | 根 POM 解析 |
| `nifi-parameter` | ~39 秒 | 参数系统 |
| `nifi-standard-shared-bom` | ~35 秒 | 共享 BOM 解析 |
| **`nifi-cdc-postgresql-bundle`** | **~7 秒** | **我们的 CDC bundle（处理器 + NAR）** |
| **总计** | **~8:51 分钟** | |

> **关键洞察：** CDC bundle 本身编译仅需约 7 秒。剩余的约 8 分钟用于编译上游 NiFi 模块（`-am` 参数）。这是一次性开销。

### 4.6 构建性能优化建议

首次成功构建后，后续构建会快得多，因为依赖已缓存在 `~/.m2/repository` 中。加速构建的方法：

1. **仅构建 CDC bundle**（不构建整个 NiFi）：
   ```bash
   mvn clean install -DskipTests -Denforcer.skip=true \
       -pl :nifi-cdc-postgresql-nar -am
   ```

2. **复用缓存依赖**：不要在构建之间删除 `~/.m2/repository`。仅在遇到缓存失败时清除特定构件（例如 `rm -rf ~/.m2/repository/org/opensaml`）。

3. **增量构建**：如果仅修改了 Java 源代码（未修改 POM），省略 `clean`：
   ```bash
   mvn install -DskipTests -Denforcer.skip=true \
       -pl :nifi-cdc-postgresql-nar -am
   ```

4. **离线构建**（首次成功构建且所有依赖已缓存后）：
   ```bash
   mvn clean install -DskipTests -Denforcer.skip=true -o \
       -pl :nifi-cdc-postgresql-nar -am
   ```

5. **网络代理**：如果在防火墙后构建，在 `settings.xml` 中配置 Maven 代理：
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

### 4.7 构建问题排查

#### 问题 1：`opensaml-saml-api:pom:5.1.6 was not found`

**原因：** `opensaml` 依赖托管在 Shibboleth 仓库，而非 Maven Central。如果 Maven 镜像拦截了所有请求，则会失败。

**解决方案：**
1. 在镜像的 `mirrorOf` 属性中添加 `!shibboleth`。
2. 在 settings.xml profile 中添加 Shibboleth 仓库（见上方 Maven 设置）。
3. 清除缓存失败记录：
   ```bash
   # Linux/Mac
   rm -rf ~/.m2/repository/org/opensaml
   # Windows
   rd /s /q "%USERPROFILE%\.m2\repository\org\opensaml"
   ```
4. 使用 `-U` 参数重新构建以强制更新。

#### 问题 2：`ExpressionLanguageScope.VARIABLE_REGISTRY` 编译错误

**原因：** `VARIABLE_REGISTRY` 在 NiFi 2.8.0+ 中已被移除。

**解决方案：** 源代码中所有出现处已替换为 `ExpressionLanguageScope.ENVIRONMENT`。

#### 问题 3：Maven 版本过低

**原因：** NiFi 2.9.0 根 POM 要求 Maven 3.9.14+。

**解决方案：** 升级 Maven：
```bash
curl -fsSL https://dlcdn.apache.org/maven/maven-3/3.9.15/binaries/apache-maven-3.9.15-bin.tar.gz -o maven.tar.gz
tar xzf maven.tar.gz
export PATH=/path/to/apache-maven-3.9.15/bin:$PATH
```

#### 问题 4：运行时 `oid type M not known and not a number`

**原因：** PostgreSQL JDBC 驱动 42.7.x 对复制连接使用扩展查询协议。

**解决方案：** 已在源代码中修复，通过在 JDBC URL 中直接传递 `preferQueryMode=simple`。

#### 问题 5：MySQL `Data truncation: #22007` 日期时间错误

**原因：** PostgreSQL `timestamptz` 输出的时间戳带有时区后缀（`+08`）和微秒，MySQL `datetime` 无法解析。

**解决方案：** 已在 `Decode.java` 中通过 `formatTimestamp()` 修复。输出格式：`YYYY-MM-DD HH:MM:SS`。无需 `ReplaceText` 处理器。

#### 问题 6：运行时 `transfer relationship not specified` 错误

**原因：** 不支持的 CDC 事件（TRUNCATE、BEGIN、COMMIT）被跳过但未移除已创建的 FlowFile。

**解决方案：** 已修复，在 `continue` 之前调用 `session.remove(flowFile)`。

#### 问题 7：DELETE 操作与 PutDatabaseRecord 不兼容

**原因：**
1. `statement.type` 必须**大写**（`DELETE` 而非 `delete`）。PutDatabaseRecord 使用区分大小写的 `valueOf()`。
2. Statement Type 必须设为 `Use statement.type Attribute`（而非 `UPSERT`）。
3. **Update Keys** 和 **Delete Keys** 必须配置。

**解决方案：** 源代码已设置大写值。PutDatabaseRecord 配置：Statement Type = `Use statement.type Attribute`，Update Keys = `id`，Delete Keys = `id`。

#### 问题 8：NiFi develocity 扩展下载失败

**原因：** NiFi 根 POM 包含引用 develocity 插件的 `.mvn/extensions.xml`。

**解决方案：** 构建前删除扩展文件：
```bash
rm -f nifi/.mvn/extensions.xml
```

#### 问题 9：`Connection reset` / `你的主机中的软件中止了一个已建立的连接`

**原因：** 复制连接是长生命周期的 TCP 连接。防火墙、NAT 网关或负载均衡器可能在超时后（通常 5-15 分钟）终止空闲连接。当处理器尝试读取下一个 CDC 事件时，会导致 `java.net.SocketException: Connection reset`。

**解决方案：**
1. 在处理器属性中将 **TCP Keep Alive** 设为 `true` 以发送定期 keepalive 探测。
2. 处理器还具有自动重连逻辑 -- 当检测到连接重置时，会关闭陈旧连接并在下一个调度周期自动重连。
3. 如果问题持续，请减少网络设备的空闲超时，或将 **Connect Timeout** 设置为合理值（例如 `30` 秒）。

#### 问题 10：`Database connection failed when writing to copy`

**原因：** 与问题 9 相同的根本原因 -- 复制连接在处理器等待 CDC 事件时被网络设备终止。

**解决方案：** 与问题 9 相同 -- 启用 TCP Keep Alive 并确保自动重连可用（已包含在处理器中）。

---

## 5. 部署

```bash
# 将 NAR 复制到 NiFi lib 目录
cp nifi-cdc-postgresql-nar-2.9.0.nar /opt/nifi/nifi-current/lib/

# 重启 NiFi
/opt/nifi/nifi-current/bin/nifi.sh restart

# 验证处理器已加载
# 在 NiFi UI 中检查：将处理器拖到画布上并搜索 "CaptureChangePostgreSQL"
```

**NiFi `lib/` 目录中的前置条件：**

NAR 仅包含 `nifi-cdc-postgresql-processors-2.9.0.jar`（约 40 KB）。所有外部依赖由 NiFi 框架在运行时提供。你必须确保：

1. **PostgreSQL JDBC 驱动**（`postgresql-42.7.10.jar` 或兼容版本）存在于 NiFi 的 `lib/` 目录中。如果缺失，处理器启动时会报 `ClassNotFoundException: org.postgresql.Driver` 错误。

---

## 6. PostgreSQL 配置

```sql
-- 1. 确保 wal_level 为 logical
SHOW wal_level;
-- 如果不是 logical：
-- ALTER SYSTEM SET wal_level = logical;
-- SELECT pg_reload_conf();

-- 2. 创建发布（按需添加表）
CREATE PUBLICATION cdc_application_pub FOR TABLE public.application_1;
ALTER PUBLICATION cdc_application_pub ADD TABLE public.other_table;

-- 3. 验证发布
SELECT * FROM pg_publication_tables;

-- 4.（可选）手动创建复制槽
SELECT pg_create_logical_replication_slot('nifi_cdc_slot', 'pgoutput');

-- 5. 验证复制槽
SELECT slot_name, slot_type, plugin, active FROM pg_replication_slots;
```

**要求：**
- PostgreSQL 10+（支持逻辑复制）
- 用户必须具有 REPLICATION 权限或是超级用户
- `wal_level` 必须设置为 `logical`

---

## 7. 完整数据流架构

### 7.1 单表数据流

```
CaptureChangePostgreSQL → JoltTransformJSON → PutDatabaseRecord
```

### 7.2 多表数据流

```
                                    ┌─ public.application_1 ──→ JoltTransform_1 ──→ PutDatabaseRecord_1
CaptureChangePostgreSQL ──→ RouteOnAttribute ─┤
                                    ├─ public.api_collection_1 ─→ JoltTransform_2 ──→ PutDatabaseRecord_2
                                    └─ unmatched ──→ LogAttribute (可选)
```

### 7.3 连接关系

| 从 | 到 | 关系 |
|------|-----|-------------|
| CaptureChangePostgreSQL | RouteOnAttribute | success |
| RouteOnAttribute | JoltTransform_1 | public.application_1 |
| RouteOnAttribute | JoltTransform_2 | public.api_collection_1 |
| RouteOnAttribute | LogAttribute | unmatched |
| JoltTransform_1 | PutDatabaseRecord_1 | success |
| JoltTransform_2 | PutDatabaseRecord_2 | success |

---

## 8. NiFi 数据流示例

### 8.1 单表 CDC（PostgreSQL 到 MySQL）

```
CaptureChangePostgreSQL --> JoltTransformJSON --> PutDatabaseRecord
```

### 8.2 CaptureChangePostgreSQL 配置

| 属性 | 值 |
|----------|-------|
| PostgreSQL Nodes | `localhost:5432` |
| Database | `data_insight_dev` |
| Username | `postgres` |
| Password | `your_password` |
| Publication | `cdc_application_pub` |
| Slot Name | `nifi_cdc_slot` |
| Snapshot on Start | `true` |

### 8.3 JoltTransformJSON 规范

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

> **注意：** 时间戳字段（`create_time`、`update_time`）已由处理器格式化。Jolt 中无需额外的时间处理。

### 8.4 PutDatabaseRecord 配置

| 属性 | 值 |
|----------|-------|
| Record Reader | `JsonTreeReader` |
| Database Type | `MySQL` |
| Statement Type | `Use statement.type Attribute` |
| Database Connection Pooling Service | 你的 MySQL DBCP 服务 |
| Table Name | `application_sync` |
| Update Keys | `id` |
| Delete Keys | `id` |

---

## 9. 多表 CDC

对于同步多张表，使用 `RouteOnAttribute` 按源表名路由事件。

### 9.1 RouteOnAttribute 配置

#### 精确匹配（单表）

| 属性名 | 值 |
|---|---|
| `public.application_1` | `${cdc.table:equals('public.application_1')}` |
| `public.api_collection_1` | `${cdc.table:equals('public.api_collection_1')}` |

#### 正则匹配（基于模式）

| 属性名 | 值 |
|---|---|
| `application_tables` | `${cdc.table:matches('^public\.application_.*')}` |
| `api_tables` | `${cdc.table:matches('^public\.api_collection_.*')}` |

每个分支都有自己的 JoltTransformJSON（用于字段映射）和 PutDatabaseRecord（用于目标表）。

### 9.2 路由优先级

RouteOnAttribute 按属性名的字母顺序进行评估。使用数字前缀来明确优先级：`1_app_tables`、`2_api_tables`。

---

## 10. JoltTransformJSON 详细说明

### 10.1 用途

- 将 CDC JSON 格式转换为目标表结构。
- 将源列名映射到目标列名。
- 转换数据类型（字符串转 int/long）。

### 10.2 Jolt 规范模板

```json
[
  {
    "operation": "shift",
    "spec": {
      "tupleData": {
        "{{source_column_1}}": "{{target_column_1}}",
        "{{source_column_2}}": "{{target_column_2}}",
        "{{source_column_3}}": "{{target_column_3}}"
      }
    }
  },
  {
    "operation": "modify-overwrite-beta",
    "spec": {
      "{{numeric_column}}": "=toInt",
      "{{bigint_column}}": "=toLong"
    }
  }
]
```

### 10.3 Jolt 函数参考

| 函数 | 描述 | 示例 |
|----------|-------------|---------|
| =toInt | 将字符串转换为整数 | `"status": "=toInt"` |
| =toLong | 将字符串转换为长整数 | `"tenant_id": "=toLong"` |
| =toDouble | 将字符串转换为双精度浮点数 | `"price": "=toDouble"` |
| =toString | 转换为字符串 | `"id": "=toString"` |

### 10.4 现有 Jolt 规范

#### application_1 → application_sync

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

#### api_collection_1 → api_collection_sync

```json
[
  {
    "operation": "shift",
    "spec": {
      "tupleData": {
        "id": "id",
        "api_name": "api_name",
        "api_path": "api_path",
        "api_method": "api_method",
        "status": "status",
        "create_time": "create_time",
        "create_by": "create_by",
        "update_time": "update_time",
        "update_by": "update_by",
        "remark": "remark",
        "tenant_id": "tenant_id",
        "dept_id": "dept_id"
      }
    }
  },
  {
    "operation": "modify-overwrite-beta",
    "spec": {
      "id": "=toInt",
      "status": "=toInt",
      "tenant_id": "=toLong",
      "dept_id": "=toLong"
    }
  }
]
```

> **注意：** 上面的 api_collection_1 Jolt 规范是模板。请将列名替换为实际的源表列名。

---

## 11. PutDatabaseRecord 详细说明

### 11.1 必填配置

| 属性 | 值 | 描述 |
|----------|-------|-------------|
| Record Reader | JsonTreeReader | 读取 JSON 内容 |
| Record Writer | （默认） | 使用默认值 |
| Database Connection Pooling Service | DBCPConnectionPool | MySQL 连接池 |
| Statement Type | Use statement.type Attribute | 从 FlowFile 读取 statement.type |
| Table Name | target_table_name | 目标 MySQL 表 |
| Update Keys | id | UPDATE 的 WHERE 子句 |
| Delete Keys | id | DELETE 的 WHERE 子句 |
| Database Type | MySQL | 目标数据库方言 |

### 11.2 Statement Type 行为

| statement.type | 生成的 SQL |
|---|---|
| INSERT | `INSERT INTO table (...) VALUES (...)` |
| UPDATE | `UPDATE table SET ... WHERE id = ?` |
| DELETE | `DELETE FROM table WHERE id = ?` |

### 11.3 关键配置注意事项

- **Statement Type 必须设为 `Use statement.type Attribute`** 才能使 CDC 正常工作。
- **UPSERT 模式不支持 DELETE**。
- **Update Keys 和 Delete Keys 必须配置**（通常为 `id`）。
- **statement.type 值为大写**（INSERT/UPDATE/DELETE）。

---

## 12. FlowFile 属性

CaptureChangePostgreSQL 产生的每个 FlowFile 都具有以下属性：

| 属性 | 示例值 | 描述 |
|-----------|--------------|-------------|
| `statement.type` | `INSERT` / `UPDATE` / `DELETE` | 操作类型。用于 PutDatabaseRecord 的 "Use statement.type Attribute" 模式。**必须大写。** |
| `cdc.type` | `INSERT` / `UPDATE` / `DELETE` | 与 statement.type 相同。用于日志记录和监控。 |
| `cdc.table` | `public.application_1` | 源表名（schema.table）。用于通过 RouteOnAttribute 进行多表路由。 |
| `mime.type` | `application/json` | FlowFile 的内容类型。 |

---

## 13. CDC 事件格式

### 13.1 简单事件模式（默认，`Simple Events = true`）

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

### 13.2 完整事件模式（`Simple Events = false`）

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

### 13.3 删除事件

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

> **注意：** 在删除事件中，仅填充键列和旧元组值。非键字段可能为 null，具体取决于 `tupleType`（`K` 表示仅键，`O` 表示旧元组）。

---

## 14. 添加新表到 CDC

### 添加新源表的分步指南：

1. **将表添加到 PostgreSQL 发布：**

   ```sql
   ALTER PUBLICATION cdc_application_pub ADD TABLE public.new_table;
   ```

2. **在 RouteOnAttribute 中添加路由规则：**
   - 属性名：`public.new_table`
   - 值：`${cdc.table:equals('public.new_table')}`
   - 或正则：`${cdc.table:matches('^public\.new_.*')}`

3. **为新表创建 JoltTransformJSON：**
   - 使用 shift 操作将源列映射到目标列。
   - 使用 modify-overwrite-beta 添加类型转换。

4. **创建 PutDatabaseRecord：**
   - Table Name：`new_table_sync`
   - Statement Type：`Use statement.type Attribute`
   - Update Keys：`id`
   - Delete Keys：`id`

5. **连接数据流：**
   - RouteOnAttribute `public.new_table` → JoltTransform → PutDatabaseRecord

---

## 15. 快照（全量初始加载）

### 15.1 工作原理

当 `Snapshot on Start = true` 且处理器没有已保存的 LSN 状态（首次运行）时，它会在开始增量 CDC 之前对所有发布中的表执行全量快照。

**关键特性：**
- 每行作为单独的 `{"type":"insert",...}` 事件输出 -- **与增量 CDC 格式相同**
- 下游处理器（RouteOnAttribute、JoltTransformJSON、PutDatabaseRecord）**无需任何修改**
- 使用流式 COPY 协议：**O(单行) 内存使用**，对大表（数百万行）安全
- UTF-8 安全：正确处理中文和其他多字节字符
- 时间戳格式与增量 CDC 完全一致
- 每处理 100,000 行记录一次进度日志

### 15.2 快照与增量输出格式对比

两者产生相同的 JSON：

```json
{"type":"insert","relationName":"public.application_1","tupleData":{"id":"1","app_name":"test_app"}}
```

下游处理器无需特殊处理。

### 15.3 快照行为

| 场景 | 行为 |
|----------|----------|
| 首次运行 + `Snapshot on Start = true` | 全量快照，然后增量 CDC |
| 首次运行 + `Snapshot on Start = false` | 仅增量 CDC（无历史数据） |
| 后续运行（LSN 状态已存在） | 始终从保存的 LSN 开始增量，无论 Snapshot 设置如何 |

### 15.4 内存安全性

| 表大小 | 内存使用 |
|-----------|-------------|
| 10,000 行 | ~几 MB |
| 1,000,000 行 | ~几 MB |
| 100,000,000 行 | ~几 MB |

流式 COPY 协议一次处理一行。内存中仅保留当前行。

---

## 16. 自动重连

### 16.1 支持的场景

| 场景 | 行为 |
|----------|----------|
| 防火墙/NAT 断开空闲连接 | 从保存的 LSN 自动重连 |
| PostgreSQL 重启 | PostgreSQL 恢复后自动重连 |
| 网络临时不可用 | 约每 1 秒重试并输出 WARN 日志 |
| 读取 CDC 事件期间连接重置 | 关闭陈旧连接，重新连接 |

### 16.2 重连流程

```
连接丢失 → 捕获 CDCException → resetConnection() → yield（暂停 1 秒）
→ 下一次 onTrigger → setup() → 重新连接 → 从保存的 LSN 恢复
```

### 16.3 重连期间的日志输出

```
WARN  Failed to retrieve events, will attempt reconnection on next run: Connection reset
WARN  Setup failed, will retry on next run: 尝试连线已失败。
INFO  Logical replication slot nifi_cdc_slot found    ← 重连成功
```

### 16.4 推荐配置

| 属性 | 值 | 用途 |
|----------|-------|---------|
| TCP Keep Alive | `true` | 防止防火墙终止空闲连接 |
| Connect Timeout | `30` | 防止连接尝试永远挂起 |
| SSL Mode | 根据环境 | 必须与 PostgreSQL pg_hba.conf 配置匹配 |

---

## 17. 复制槽管理

### 17.1 复制槽排他性

PostgreSQL 复制槽是**排他资源** -- 一个复制槽一次只能被一个处理器使用。

```
处理器 A → slot_1 → 正常
处理器 B → slot_1 → 错误：replication slot "slot_1" is active for PID xxx
```

### 17.2 多处理器配置

对于并行 CDC（例如不同的目标数据库），使用不同的复制槽：

| 处理器 | 复制槽名 | 发布 |
|-----------|-----------|-------------|
| CDC_App | `nifi_app_slot` | `cdc_app_pub` |
| CDC_Order | `nifi_order_slot` | `cdc_order_pub` |

### 17.3 发布隔离

发布之间完全隔离。每个发布定义自己的表集合。

```sql
CREATE PUBLICATION cdc_app_pub FOR TABLE public.application_1, public.application_2;
CREATE PUBLICATION cdc_order_pub FOR TABLE public.order_1;
```

### 17.4 复制槽冲突排查

```sql
-- 检查谁在使用该复制槽
SELECT slot_name, active, pid FROM pg_replication_slots WHERE slot_name = 'nifi_cdc_slot';

-- 终止占用进程
SELECT pg_terminate_backend(48491);

-- 删除并重新创建
SELECT pg_drop_replication_slot('nifi_cdc_slot');
-- 然后使用 Drop Slot If Exists = true 重启 NiFi 处理器
```

---

## 18. NiFi REST API - 创建处理器

所有 NiFi API 调用使用 `POST /nifi-api/process-groups/{pg-id}/processors` 并附带 JSON 请求体。`{pg-id}` 是目标进程组 ID。

### 18.1 API 基础 URL

```
http://localhost:8443/nifi-api
```

### 18.2 创建 CaptureChangePostgreSQL

```bash
curl -X POST http://localhost:8443/nifi-api/process-groups/{pg-id}/processors \
  -H "Content-Type: application/json" \
  -d '{
    "revision": { "version": 0 },
    "component": {
      "type": "org.apache.nifi.cdc.postgresql.processors.CaptureChangePostgreSQL",
      "name": "CaptureChangePostgreSQL",
      "config": {
        "properties": {
          "cdc-postgresql-host": "localhost:5432",
          "cdc-postgresql-driver-class": "org.postgresql.Driver",
          "cdc-postgresql-database": "data_insight_dev",
          "cdc-postgresql-user": "postgres",
          "cdc-postgresql-password": "your_password",
          "cdc-postgresql-publication": "cdc_application_pub",
          "cdc-postgresql-slot-name": "nifi_cdc_slot",
          "cdc-postgresql-snapshot": "true",
          "cdc-postgresql-include-begin-commit": "false",
          "cdc-postgresql-simple-events": "true",
          "cdc-postgresql-drop-slot-if-exists": "false",
          "cdc-postgresql-ssl-mode": "disable",
          "cdc-postgresql-connect-timeout": "30",
          "cdc-postgresql-tcp-keep-alive": "true"
        },
        "schedulingPeriod": "0 sec",
        "schedulingStrategy": "TIMER_DRIVEN",
        "executionNode": "PRIMARY",
        "concurrentlySchedulableTaskCount": 1
      }
    }
  }'
```

### 18.3 创建 JoltTransformJSON

```bash
curl -X POST http://localhost:8443/nifi-api/process-groups/{pg-id}/processors \
  -H "Content-Type: application/json" \
  -d '{
    "revision": { "version": 0 },
    "component": {
      "type": "org.apache.nifi.processors.jolt.JoltTransformJSON",
      "name": "JoltTransformJSON",
      "config": {
        "properties": {
          "jolt-transform": "[{\"operation\":\"shift\",\"spec\":{\"tupleData\":{\"id\":\"id\",\"app_name\":\"app_name\",\"access_key_id\":\"access_key\",\"secret_access_key\":\"secret_access_key\",\"status\":\"status\",\"create_time\":\"create_time\",\"create_by\":\"create_by\",\"update_time\":\"update_time\",\"update_by\":\"update_by\",\"remark\":\"remark\",\"tenant_id\":\"tenant_id\",\"dept_id\":\"dept_id\",\"path\":\"path\",\"auth_type\":\"auth_type\",\"scope\":\"scope\",\"owner_type\":\"owner_type\",\"owner\":\"owner\",\"third_id\":\"third_id\",\"sub_permission\":\"sub_permission\"}}},{\"operation\":\"modify-overwrite-beta\",\"spec\":{\"id\":\"=toInt\",\"status\":\"=toInt\",\"tenant_id\":\"=toLong\",\"dept_id\":\"=toLong\",\"auth_type\":\"=toInt\",\"scope\":\"=toInt\",\"owner_type\":\"=toInt\",\"owner\":\"=toLong\",\"third_id\":\"=toLong\"}}]"
        }
      }
    }
  }'
```

### 18.4 创建 PutDatabaseRecord

```bash
curl -X POST http://localhost:8443/nifi-api/process-groups/{pg-id}/processors \
  -H "Content-Type: application/json" \
  -d '{
    "revision": { "version": 0 },
    "component": {
      "type": "org.apache.nifi.processors.standard.PutDatabaseRecord",
      "name": "PutDatabaseRecord",
      "config": {
        "properties": {
          "record-reader": "JsonTreeReader",
          "statement-type": "Use statement.type Attribute",
          "database-table-name": "application_sync",
          "update-keys": "id",
          "delete-keys": "id",
          "dbcp-service": "your_dbcp_service_id"
        }
      }
    }
  }'
```

### 18.5 创建 RouteOnAttribute

```bash
curl -X POST http://localhost:8443/nifi-api/process-groups/{pg-id}/processors \
  -H "Content-Type: application/json" \
  -d '{
    "revision": { "version": 0 },
    "component": {
      "type": "org.apache.nifi.processors.standard.RouteOnAttribute",
      "name": "RouteOnAttribute",
      "config": {
        "properties": {
          "Routing Strategy": "Route to Property name",
          "public.application_1": "${cdc.table:equals('"'"'public.application_1'"'"')}"
        }
      }
    }
  }'
```

### 18.6 API 属性键参考

#### CaptureChangePostgreSQL 属性键

| UI 显示名称 | API 属性键 | 示例值 |
|-----------------|-----------------|---------------|
| PostgreSQL Nodes | `cdc-postgresql-host` | `localhost:5432` |
| PostgreSQL Driver Class Name | `cdc-postgresql-driver-class` | `org.postgresql.Driver` |
| PostgreSQL Driver Location(s) | `cdc-postgresql-driver-locations` | `/opt/nifi/drivers/postgresql-42.7.10.jar` |
| Database | `cdc-postgresql-database` | `data_insight_dev` |
| Username | `cdc-postgresql-user` | `postgres` |
| Password | `cdc-postgresql-password` | `your_password` |
| Publication | `cdc-postgresql-publication` | `cdc_application_pub` |
| Slot Name | `cdc-postgresql-slot-name` | `nifi_cdc_slot` |
| Snapshot on Start | `cdc-postgresql-snapshot` | `true` |
| Include Begin/Commit Events | `cdc-postgresql-include-begin-commit` | `false` |
| Simple Events | `cdc-postgresql-simple-events` | `true` |
| Initial LSN | `cdc-postgresql-init-lsn` | `0` |
| Drop Slot If Exists | `cdc-postgresql-drop-slot-if-exists` | `false` |
| SSL Mode | `cdc-postgresql-ssl-mode` | `disable` / `require` / `prefer` |
| Connect Timeout (seconds) | `cdc-postgresql-connect-timeout` | `30` |
| TCP Keep Alive | `cdc-postgresql-tcp-keep-alive` | `true` |

#### JoltTransformJSON 属性键

| UI 显示名称 | API 属性键 | 示例值 |
|-----------------|-----------------|---------------|
| Jolt Specification | `jolt-transform` | JSON 数组字符串（见第 10 节） |
| Jolt Transformation | `jolt-transform` | 同上（别名） |

#### PutDatabaseRecord 属性键

| UI 显示名称 | API 属性键 | 示例值 |
|-----------------|-----------------|---------------|
| Record Reader | `record-reader` | 控制器服务 ID |
| Statement Type | `statement-type` | `Use statement.type Attribute` |
| Database Table Name | `database-table-name` | `application_sync` |
| Update Keys | `update-keys` | `id` |
| Delete Keys | `delete-keys` | `id` |
| Database Connection Pooling Service | `dbcp-service` | 控制器服务 ID |
| Database Type | `database-type` | `MySQL` |

### 18.7 API 通用说明

- **处理器类型必须使用完整包名**：`org.apache.nifi.cdc.postgresql.processors.CaptureChangePostgreSQL`
- **NiFi 2.9.0 中 JoltTransformJSON 的包名**：`org.apache.nifi.processors.jolt.JoltTransformJSON`（不是 `processors.standard`）
- **PutDatabaseRecord 的包名**：`org.apache.nifi.processors.standard.PutDatabaseRecord`
- **控制器服务**（DBCP、Record Reader）通过服务 ID 引用，而非名称
- **敏感属性**（如密码）也可以通过 API 设置，但建议使用 NiFi 的敏感值加密
- **进程组 ID**（`{pg-id}`）可通过以下方式获取：`GET http://localhost:8443/nifi-api/process-groups/root`

---

## 19. 已知限制

| 限制 | 描述 | 解决方案 |
|-----------|-------------|-----------|
| **不支持 TRUNCATE** | PostgreSQL 逻辑复制的 TRUNCATE 事件被静默跳过。 | 事件被静默跳过 |
| **不支持 DDL** | DDL 操作（ALTER TABLE、CREATE INDEX 等）不会被 CDC 捕获。 | 在 schema 变更后重启处理器 |
| **需要 REPLICATION 权限** | PostgreSQL 用户必须具有 REPLICATION 权限或是超级用户。 | - |
| **每个处理器仅支持单个数据库** | 每个处理器实例连接一个数据库。如需连接多个数据库，请使用多个处理器实例。 | 使用多个处理器实例 |
| **时间戳精度** | 微秒和时区被去除以兼容 MySQL。如需亚秒精度，在 MySQL 中使用 `datetime(6)` 并修改 `Decode.java` 中的 `formatTimestamp()`。 | 在 MySQL 中使用 datetime(6) 并修改 formatTimestamp() |
| **不支持 schema 变更传播** | 如果源表 schema 发生变更，可能需要重启处理器。 | 在 schema 变更后重启处理器 |
| **每个处理器一个复制槽** | PostgreSQL 复制槽是排他的 -- 一个复制槽一次只能被一个处理器使用。如需并行 CDC，请使用不同的复制槽，并可选择不同的发布。 | 使用不同的复制槽进行并行 CDC |

---

## 20. 更新日志

### v2.9.0

- 适配 NiFi 2.9.0 API 兼容性
- 将 `ExpressionLanguageScope.VARIABLE_REGISTRY` 替换为 `ENVIRONMENT`
- 通过在 JDBC URL 中传递 `preferQueryMode=simple` 修复 `oid type M not known` 错误
- 添加自动时间戳格式化以兼容 MySQL（`Decode.formatTimestamp()`）
- 添加 `statement.type` FlowFile 属性（大写：INSERT/UPDATE/DELETE）以兼容 PutDatabaseRecord
- 添加 `cdc.table` FlowFile 属性用于多表路由
- 添加 `cdc.type` FlowFile 属性用于监控
- 跳过不支持的事件（TRUNCATE、BEGIN、COMMIT）并正确清理 FlowFile
- 添加 PostgreSQL Driver Class Name 属性，默认值为 `org.postgresql.Driver`
- 添加 PostgreSQL Driver Location(s) 属性（可选，默认为 NiFi lib）
- 所有外部依赖（postgresql、nifi-utils、jackson）设置为 `provided` 作用域
- NAR 大小减少至约 50 KB（仅处理器，无捆绑依赖）
- **ConnectionManager JDBC URL 优化：**
  - 智能 JDBC URL 检测：支持完整 URL（`jdbc:postgresql://host:5432/db`）和 host:port 简写（`host:5432`）
  - 复制专用参数（`preferQueryMode=simple`、`assumeMinServerVersion=10`、`replication=database`）仅添加到复制连接
  - SQL 连接（短生命周期，用于复制槽创建和元数据查询）不包含复制参数
- **连接参数作为可配置属性（不再硬编码）：**
  - SSL Mode：下拉选择（`disable`/`allow`/`prefer`/`require`/`verify-ca`/`verify-full`）
  - Connect Timeout (seconds)：可配置的套接字连接超时
  - TCP Keep Alive：下拉选择（`true`/`false`），长时间运行连接建议 `true`
- **连接失败时自动重连：**
  - 当复制连接被防火墙/NAT 网关重置时，处理器不再抛出不可恢复的 ProcessException
  - 自动关闭陈旧连接、重置状态，并在下一个调度周期重连
  - 重连后从最后保存的 LSN 位置恢复
  - 重连期间的设置失败以 WARN 级别记录日志（不堆栈跟踪刷屏）
- **连接泄漏防护：**
  - `ConnectionManager.closeAll()` 安全关闭 SQL 和复制连接，永不抛出异常
  - 所有失败路径（stop、reset、设置失败）使用 `closeAll()` 确保无泄漏连接
  - 连接字段在关闭后设为 `null` 以防止重复关闭
- **快照改进：**
  - 输出格式与增量 CDC 统一：每行作为单独的 `{"type":"insert",...}` 事件
  - 下游处理器（RouteOnAttribute、JoltTransformJSON、PutDatabaseRecord）无需任何修改
  - 流式 COPY 协议：O(单行) 内存使用，替代 O(整表)，防止大表 OOM
  - UTF-8 安全：使用 `ByteArrayOutputStream` 配合正确的 UTF-8 解码，支持中文和其他多字节字符
  - 快照数据应用时间戳格式化（与增量 CDC 相同）
  - 快照期间每 100,000 行记录一次进度日志
  - 快照完成后保存状态，防止重启时重新快照
- **时间戳格式化改进：**
  - 支持 `timestamp without time zone`（无时区后缀，例如 `2024-08-02 08:54:32.148`）
  - 支持 4 位时区偏移（例如 `+0800` 以及 `+08`）
  - `formatTimestamp()` 改为 public static 以便在 Snapshot 中复用
- **缺陷修复：**
  - 修复 `stop()` 中 `connectionManager` 为 null 时的 NPE（在 `resetConnection()` 之后）
  - 修复 `@OnStopped` 和 `@OnShutdown` 抛出 ProcessException（改为 `getLogger().error()`）
  - 修复重连时 DriverShim 多次注册（内存泄漏）
  - 修复 `setup()` 失败导致 SQL 连接未关闭（连接泄漏）
  - 修复快照在无后续 CDC 事件时不保存状态（导致重启时重新快照）
  - 修复事务边界事件的 `statement.type` 被设为 BEGIN/COMMIT（下游 PutDatabaseRecord 错误）
  - 修复 `Stream.readStream()` 在 break 前未发送复制反馈
  - 修复快照 UTF-8 编码损坏（中文字符乱码），原因是流式 OutputStream 中的字节到字符强制转换；替换为 `ByteArrayOutputStream` + 正确的 UTF-8 解码
