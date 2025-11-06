# Debezium MongoDB CDC Implementation Guide

## Table of Contents
1. [Overview](#overview)
2. [What We Built](#what-we-built)
3. [Step-by-Step Implementation](#step-by-step-implementation)
4. [Architecture & Components](#architecture--components)
5. [How Debezium Works](#how-debezium-works)
6. [MongoDB Replica Sets Explained](#mongodb-replica-sets-explained)
7. [Dependencies Explained](#dependencies-explained)
8. [Configuration Guide](#configuration-guide)
9. [Usage Examples](#usage-examples)
10. [Troubleshooting](#troubleshooting)

---

## Overview

This project implements **Change Data Capture (CDC)** for MongoDB using **Debezium Embedded** (non-Kafka version). It monitors changes in a source MongoDB database and replicates them to a destination database in real-time.

### What is CDC?
Change Data Capture (CDC) is a technique to identify and capture changes made to data in a database, then deliver those changes in real-time to downstream processes or systems.

### Why Debezium?
- **Real-time Change Detection**: Captures changes as they happen
- **No Code Changes**: Works at the database level, no application modifications needed
- **Reliable**: Tracks offsets to ensure no data loss
- **Embedded**: Can run without Kafka infrastructure

---

## What We Built

### System Overview
```
┌─────────────────────────┐
│  Source MongoDB         │
│  pnt_sync_central_db    │
│  └─ ChangeEvent         │
└───────────┬─────────────┘
            │
            │ Changes Detected
            ▼
┌─────────────────────────┐
│  Debezium Connector     │
│  (Embedded Engine)      │
└───────────┬─────────────┘
            │
            │ Change Events
            ▼
┌─────────────────────────┐
│  ChangeEventProcessor   │
│  (Business Logic)        │
└───────────┬─────────────┘
            │
            │ Processed Events
            ▼
┌─────────────────────────┐
│  DestinationWriter      │
│  Service                │
└───────────┬─────────────┘
            │
            │ Write Changes
            ▼
┌─────────────────────────┐
│  Destination MongoDB    │
│  test                   │
│  └─ ChangeEvent         │
└─────────────────────────┘
```

### Key Features
- ✅ Real-time change detection and replication
- ✅ Handles CREATE, UPDATE, DELETE operations
- ✅ Automatic document ID extraction from multiple sources
- ✅ Fetches full documents when needed
- ✅ Proper date handling (MongoDB `$date` format)
- ✅ REST API for monitoring
- ✅ Configurable via properties file

---

## Step-by-Step Implementation

### Step 1: Project Setup
1. **Created Spring Boot Project**
   - Spring Boot 3.5.7
   - Java 17
   - Maven build system

2. **Added Dependencies** (`pom.xml`)
   - Debezium Embedded API
   - Debezium MongoDB Connector
   - MongoDB Driver
   - Kafka Connect API (required by Debezium)

### Step 2: Configuration Layer
1. **Created `DebeziumProperties.java`**
   - Maps `application.properties` to Java objects
   - Source and destination database configuration
   - Connector settings

2. **Created `JacksonConfig.java`**
   - Configures JSON processing
   - Handles date/time serialization

### Step 3: Data Models
1. **Created `ChangeEvent.java`**
   - Represents Debezium change event structure
   - Contains source info, operation type, before/after documents

2. **Created `ChangeEventDocument.java`**
   - Represents actual MongoDB document structure
   - Matches your document schema

### Step 4: Core Services
1. **Created `DebeziumService.java`**
   - Manages Debezium engine lifecycle
   - Handles change events from Debezium
   - Extracts document IDs from multiple sources

2. **Created `ChangeEventProcessor.java`**
   - Processes change events
   - Routes to appropriate handlers

3. **Created `DestinationWriterService.java`**
   - Writes changes to destination MongoDB
   - Handles CREATE, UPDATE, DELETE operations
   - Fetches full documents when needed

### Step 5: REST API
1. **Created `DebeziumController.java`**
   - Status endpoint
   - Health check endpoint

### Step 6: MongoDB Setup
1. **Configured Replica Set**
   - Required for Change Streams
   - Single-node replica set for development

### Step 7: Testing & Debugging
1. **Fixed ID Extraction**
   - Extract from source record key
   - Fallback to after/before documents

2. **Fixed Update Handling**
   - Fetch full document when `after` is null
   - Apply update descriptions

---

## Architecture & Components

### Class Structure

```
com.debezium.debezium_demo
├── DebeziumDemoApplication.java      # Main Spring Boot application
├── config/
│   ├── DebeziumProperties.java       # Configuration properties
│   └── JacksonConfig.java            # JSON configuration
├── controller/
│   └── DebeziumController.java       # REST API endpoints
├── model/
│   ├── ChangeEvent.java              # Debezium change event model
│   └── ChangeEventDocument.java      # MongoDB document model
└── service/
    ├── DebeziumService.java          # Debezium engine management
    ├── ChangeEventProcessor.java     # Event processing logic
    └── DestinationWriterService.java # Destination database writer
```

### Detailed Class Descriptions

#### 1. `DebeziumDemoApplication.java`
**Purpose**: Main Spring Boot application entry point

**What it does**:
- Initializes Spring Boot application context
- Loads all beans and configurations
- Starts the embedded Tomcat server

**Key Annotations**:
- `@SpringBootApplication`: Marks as Spring Boot application

---

#### 2. `DebeziumProperties.java`
**Purpose**: Configuration properties binding

**What it does**:
- Maps `application.properties` to Java objects
- Provides type-safe access to configuration
- Supports nested configuration (destination settings)

**Key Features**:
- `@ConfigurationProperties(prefix = "debezium.mongodb")`: Binds properties
- Source database configuration
- Destination database configuration
- Connector settings (batch size, queue size, etc.)

**Properties Mapped**:
```java
debezium.mongodb.connection-string → connectionString
debezium.mongodb.database → database
debezium.mongodb.collections → collections
debezium.mongodb.destination.database → destination.database
// ... and more
```

---

#### 3. `JacksonConfig.java`
**Purpose**: JSON processing configuration

**What it does**:
- Configures ObjectMapper for JSON serialization/deserialization
- Registers JavaTimeModule for date/time handling
- Ensures proper date format conversion

**Why needed**:
- Debezium events contain dates/timestamps
- MongoDB documents use `$date` format
- Ensures consistent date handling

---

#### 4. `ChangeEvent.java`
**Purpose**: Represents Debezium change event structure

**What it contains**:
- **id**: Document ID
- **source**: Source information (database, collection, connector name)
- **op**: Operation type (c=create, u=update, d=delete, r=read)
- **tsMs**: Timestamp when change occurred
- **before**: Document state before change
- **after**: Document state after change
- **updateDescription**: Details about what changed (for updates)

**Nested Classes**:
- `SourceInfo`: Database, collection, connector metadata
- `TransactionInfo`: Transaction details (if available)
- `UpdateDescription`: Updated fields, removed fields, truncated arrays

**Example**:
```java
ChangeEvent {
  id: "changeEventId_001",
  op: "u",
  source: {
    db: "pnt_sync_central_db",
    collection: "ChangeEvent"
  },
  after: { /* full document */ }
}
```

---

#### 5. `ChangeEventDocument.java`
**Purpose**: Represents actual MongoDB document structure

**What it contains**:
- **id**: Document `_id`
- **modificationDate**: When document was modified
- **oneSendingKo**: Boolean flag
- **subscriptionSendingStatuses**: Array of statuses
- **crudOperation**: CREATE, UPDATE, or DELETE
- **content**: Content identifier
- **topic**: Event topic
- **communicationPath**: Nested structure with source/destination nodes
- **_class**: Java class name for deserialization

**Why separate from ChangeEvent?**
- `ChangeEvent`: Debezium metadata structure
- `ChangeEventDocument`: Your actual business document structure
- Allows type-safe access to document fields

---

#### 6. `DebeziumService.java`
**Purpose**: Manages Debezium engine lifecycle and processes change events

**What it does**:

1. **Engine Lifecycle Management**:
   - `@PostConstruct start()`: Creates and starts Debezium engine
   - `@PreDestroy stop()`: Gracefully stops the engine
   - Creates data directory for offset storage

2. **Engine Configuration**:
   - Configures MongoDB connector
   - Sets up offset storage (file-based)
   - Configures change stream capture mode
   - Sets collection filters

3. **Change Event Handling**:
   - Receives change events from Debezium
   - Extracts document ID from multiple sources:
     - Source record key (most reliable)
     - After document
     - Before document
   - Converts Debezium Struct to ChangeEvent model
   - Passes to ChangeEventProcessor

4. **Key Methods**:
   - `createEngine()`: Builds Debezium engine configuration
   - `handleChangeEvent()`: Processes incoming change events
   - `buildChangeEvent()`: Converts Debezium records to ChangeEvent
   - `extractDocumentIdFromKey()`: Extracts ID from source record key
   - `convertStructToMap()`: Converts Kafka Connect Struct to Map

**How it works**:
```
Debezium Engine → Change Events → handleChangeEvent() 
  → buildChangeEvent() → ChangeEventProcessor.process()
```

---

#### 7. `ChangeEventProcessor.java`
**Purpose**: Processes change events and routes to destination writer

**What it does**:
- Receives ChangeEvent from DebeziumService
- Logs operation details
- Delegates to DestinationWriterService
- Handles errors and logging

**Operation Flow**:
```
ChangeEvent → process() → destinationWriter.writeChangeEvent()
  → handleCreate() / handleUpdate() / handleDelete()
```

**Why separate from DestinationWriter?**
- Separation of concerns
- Allows additional business logic
- Easy to extend with custom processing

---

#### 8. `DestinationWriterService.java`
**Purpose**: Writes change events to destination MongoDB database

**What it does**:

1. **Connection Management**:
   - Connects to destination MongoDB
   - Also connects to source MongoDB (for fetching full documents)
   - Manages connection lifecycle

2. **Write Operations**:
   - **CREATE**: Inserts document into destination
   - **UPDATE**: Replaces document in destination
     - If `after` document available → use it
     - If `after` is null → fetch full document from source
     - Apply update description if available
   - **DELETE**: Removes document from destination
   - **READ (Snapshot)**: Syncs existing documents

3. **Document Conversion**:
   - Converts Map to MongoDB Document
   - Handles `$date` format conversion
   - Preserves nested structures
   - Converts ObjectId strings

4. **Key Methods**:
   - `writeChangeEvent()`: Routes to appropriate handler
   - `handleCreate()`: Inserts new document
   - `handleUpdate()`: Updates existing document
   - `handleDelete()`: Deletes document
   - `fetchFullDocumentFromSource()`: Fetches document when needed
   - `applyUpdateDescription()`: Applies partial updates
   - `convertMapToDocument()`: Converts Map to MongoDB Document

**Update Flow (when after is null)**:
```
Update Event → Extract ID → Fetch Full Document from Source 
  → Apply Update Description → Write to Destination
```

---

#### 9. `DebeziumController.java`
**Purpose**: REST API for monitoring and control

**Endpoints**:
- `GET /api/debezium/status`: Get connector status
- `GET /api/debezium/health`: Health check

**Response Examples**:
```json
// /api/debezium/status
{
  "running": true,
  "timestamp": 1234567890
}

// /api/debezium/health
{
  "status": "UP",
  "message": "Debezium connector is running"
}
```

---

## How Debezium Works

### Overview
Debezium is a platform for Change Data Capture (CDC). It captures row-level changes in databases and streams them as events.

### Architecture

```
┌──────────────┐
│   MongoDB    │
│   Database   │
└──────┬───────┘
       │
       │ Change Streams
       ▼
┌──────────────────┐
│ Debezium         │
│ MongoDB Connector│
└──────┬───────────┘
       │
       │ Change Events
       ▼
┌──────────────────┐
│ Debezium Engine   │
│ (Embedded)        │
└──────┬───────────┘
       │
       │ SourceRecord
       ▼
┌──────────────────┐
│ Your Application │
│ (Event Handler)  │
└──────────────────┘
```

### How It Captures Changes

1. **MongoDB Change Streams**:
   - MongoDB provides Change Streams API
   - Requires replica set (even single-node)
   - Captures all changes in real-time

2. **Debezium Connector**:
   - Connects to MongoDB
   - Opens Change Stream
   - Receives change events
   - Converts to Debezium format

3. **Change Event Format**:
   ```json
   {
     "op": "u",
     "source": {
       "db": "pnt_sync_central_db",
       "collection": "ChangeEvent"
     },
     "after": { /* full document */ },
     "updateDescription": { /* what changed */ }
   }
   ```

4. **Offset Tracking**:
   - Stores last processed position
   - File: `./data/offsets.dat`
   - Allows resume after restart
   - No data loss

### Change Event Structure

**Operation Types**:
- `c` = **Create**: New document inserted
- `u` = **Update**: Existing document modified
- `d` = **Delete**: Document removed
- `r` = **Read**: Snapshot read (initial sync)

**Event Components**:
- **Key**: Document ID (from `documentKey`)
- **Value**: Change event data
  - `op`: Operation code
  - `source`: Source metadata
  - `before`: Document before change
  - `after`: Document after change
  - `updateDescription`: What changed (updates only)

### Processing Flow

1. **Document Changed in MongoDB**
   ```
   User updates document in pnt_sync_central_db.ChangeEvent
   ```

2. **MongoDB Change Stream Detects Change**
   ```
   MongoDB Change Stream → Change Event
   ```

3. **Debezium Connector Receives Event**
   ```
   Change Stream → Debezium MongoDB Connector
   ```

4. **Debezium Engine Processes Event**
   ```
   Connector → Debezium Engine → SourceRecord
   ```

5. **Application Receives Event**
   ```
   SourceRecord → DebeziumService.handleChangeEvent()
   ```

6. **Event Converted to Model**
   ```
   SourceRecord → buildChangeEvent() → ChangeEvent
   ```

7. **Event Processed**
   ```
   ChangeEvent → ChangeEventProcessor.process()
   ```

8. **Written to Destination**
   ```
   ChangeEvent → DestinationWriterService.writeChangeEvent()
   → MongoDB test.ChangeEvent
   ```

### Why Embedded (Non-Kafka)?

**Traditional Debezium**:
```
MongoDB → Debezium Connector → Kafka → Your Application
```

**Embedded Debezium**:
```
MongoDB → Debezium Connector → Your Application (direct)
```

**Benefits**:
- ✅ No Kafka infrastructure needed
- ✅ Simpler setup
- ✅ Direct integration
- ✅ Lower latency
- ✅ Easier to deploy

**Trade-offs**:
- ❌ No message queuing
- ❌ No multiple consumers
- ❌ Less scalable (single application instance)

---

## MongoDB Replica Sets Explained

### What is a Replica Set?

A **replica set** is a group of MongoDB servers that maintain the same data set. It provides:
- **High Availability**: If one server fails, others continue
- **Data Redundancy**: Multiple copies of data
- **Read Scaling**: Distribute reads across servers

### Why Debezium Requires Replica Set?

**MongoDB Change Streams** require a replica set because:
1. Change Streams use the **oplog** (operations log)
2. Oplog is only available in replica sets
3. Change Streams need to track changes across nodes

### Single-Node Replica Set (Development)

For development, you can create a **single-node replica set**:

```javascript
// In MongoDB shell
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "localhost:27017" }
  ]
})
```

**What happens**:
- MongoDB runs as a replica set
- Only one node (no actual replication)
- Enables Change Streams
- Perfect for development

### Multi-Node Replica Set (Production)

For production, use multiple nodes:

```javascript
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "mongodb1:27017" },
    { _id: 1, host: "mongodb2:27017" },
    { _id: 2, host: "mongodb3:27017" }
  ]
})
```

**Benefits**:
- High availability
- Automatic failover
- Data redundancy

### Replica Set States

- **PRIMARY**: Accepts writes, serves reads
- **SECONDARY**: Replicates from PRIMARY, serves reads
- **ARBITER**: Votes in elections, no data

### Connection String with Replica Set

```properties
# Without replica set (won't work with Change Streams)
mongodb://localhost:27017

# With replica set (required for Debezium)
mongodb://localhost:27017/?replicaSet=rs0&directConnection=true
```

**Parameters**:
- `replicaSet=rs0`: Specifies replica set name
- `directConnection=true`: For single-node, connects directly

---

## Dependencies Explained

### Maven Dependencies (`pom.xml`)

#### 1. Spring Boot Dependencies

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
```
**Purpose**: Spring Boot web framework
**What it provides**:
- Embedded Tomcat server
- REST API support
- Spring MVC
- Auto-configuration

---

#### 2. Debezium Dependencies

##### `debezium-api`
```xml
<dependency>
    <groupId>io.debezium</groupId>
    <artifactId>debezium-api</artifactId>
    <version>2.6.1.Final</version>
</dependency>
```
**Purpose**: Core Debezium API
**What it provides**:
- Change event interfaces
- Connector interfaces
- Common utilities

##### `debezium-embedded`
```xml
<dependency>
    <groupId>io.debezium</groupId>
    <artifactId>debezium-embedded</artifactId>
    <version>2.6.1.Final</version>
</dependency>
```
**Purpose**: Embedded Debezium engine
**What it provides**:
- `DebeziumEngine` class
- Embedded engine implementation
- Direct event processing (no Kafka)

**Key Classes**:
- `DebeziumEngine`: Main engine class
- `EmbeddedEngine`: Embedded implementation

##### `debezium-connector-mongodb`
```xml
<dependency>
    <groupId>io.debezium</groupId>
    <artifactId>debezium-connector-mongodb</artifactId>
    <version>2.6.1.Final</version>
</dependency>
```
**Purpose**: MongoDB-specific connector
**What it provides**:
- MongoDB Change Stream integration
- Document change detection
- MongoDB-specific converters

**Key Classes**:
- `MongoDbConnector`: MongoDB connector implementation
- MongoDB-specific change event processing

---

#### 3. Kafka Connect API

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>connect-api</artifactId>
    <version>3.7.0</version>
</dependency>
```
**Purpose**: Kafka Connect framework (required by Debezium)
**What it provides**:
- `SourceRecord`: Change event record structure
- `Struct`: Data structure for change events
- Connect framework interfaces

**Why needed?**
- Debezium is built on Kafka Connect framework
- Even without Kafka, uses Connect data structures
- `SourceRecord` is the standard change event format

**Key Classes**:
- `SourceRecord`: Represents a change event
- `Struct`: Structured data container
- `Schema`: Data schema definition

---

#### 4. MongoDB Driver Dependencies

##### `mongodb-driver-sync`
```xml
<dependency>
    <groupId>org.mongodb</groupId>
    <artifactId>mongodb-driver-sync</artifactId>
    <version>4.11.1</version>
</dependency>
```
**Purpose**: Synchronous MongoDB Java driver
**What it provides**:
- `MongoClient`: MongoDB connection
- `MongoDatabase`: Database access
- `MongoCollection`: Collection operations
- CRUD operations

**Key Classes**:
- `MongoClients`: Factory for creating clients
- `MongoClient`: Connection to MongoDB
- `MongoCollection`: Collection operations

##### `mongodb-driver-core`
```xml
<dependency>
    <groupId>org.mongodb</groupId>
    <artifactId>mongodb-driver-core</artifactId>
    <version>4.11.1</version>
</dependency>
```
**Purpose**: Core MongoDB driver functionality
**What it provides**:
- Connection management
- Protocol implementation
- Core utilities
- `StreamFactory` (required for connections)

**Why needed?**
- `mongodb-driver-sync` depends on it
- Contains core connection logic
- Required for MongoDB operations

##### `bson`
```xml
<dependency>
    <groupId>org.mongodb</groupId>
    <artifactId>bson</artifactId>
    <version>4.11.1</version>
</dependency>
```
**Purpose**: BSON (Binary JSON) support
**What it provides**:
- BSON document representation
- `Document` class
- BSON encoding/decoding
- Type conversions

**Key Classes**:
- `Document`: MongoDB document representation
- `Bson`: BSON value interface

---

#### 5. Jackson (JSON Processing)

```xml
<dependency>
    <groupId>com.fasterxml.jackson.core</groupId>
    <artifactId>jackson-databind</artifactId>
</dependency>
```
**Purpose**: JSON serialization/deserialization
**What it provides**:
- `ObjectMapper`: JSON processing
- Annotations support (`@JsonProperty`, etc.)
- Date/time handling

**Why needed?**
- Convert objects to/from JSON
- Handle date formats
- REST API serialization

---

#### 6. Lombok

```xml
<dependency>
    <groupId>org.projectlombok</groupId>
    <artifactId>lombok</artifactId>
</dependency>
```
**Purpose**: Reduces boilerplate code
**What it provides**:
- `@Data`: Generates getters, setters, toString, equals, hashCode
- `@Builder`: Builder pattern
- `@RequiredArgsConstructor`: Constructor with required fields

**Example**:
```java
@Data  // Generates all getters/setters automatically
public class MyClass {
    private String name;
}
```

---

### Dependency Tree

```
debezium-demo
├── Spring Boot 3.5.7
│   ├── spring-boot-starter-web
│   └── spring-boot-starter-test
├── Debezium 2.6.1.Final
│   ├── debezium-api
│   ├── debezium-embedded
│   └── debezium-connector-mongodb
├── Kafka Connect API 3.7.0
│   └── connect-api
├── MongoDB Driver 4.11.1
│   ├── mongodb-driver-sync
│   ├── mongodb-driver-core
│   └── bson
└── Jackson (via Spring Boot)
    └── jackson-databind
```

---

## Configuration Guide

### Application Properties (`application.properties`)

#### Source Configuration
```properties
# MongoDB connection string (must include replicaSet)
debezium.mongodb.connection-string=mongodb://localhost:27017/?replicaSet=rs0&directConnection=true

# Source database to monitor
debezium.mongodb.database=pnt_sync_central_db

# Collections to monitor (comma-separated, empty = all)
debezium.mongodb.collections=ChangeEvent
```

#### Destination Configuration
```properties
# Destination MongoDB connection
debezium.mongodb.destination.connection-string=mongodb://localhost:27017/?replicaSet=rs0&directConnection=true

# Destination database
debezium.mongodb.destination.database=test

# Destination collection
debezium.mongodb.destination.collection=ChangeEvent
```

#### Connector Settings
```properties
# Connector name (used for offset tracking)
debezium.mongodb.connector-name=mongodb-connector

# Offset storage (tracks last processed change)
debezium.mongodb.offset-storage-file=./data/offsets.dat

# History storage (schema history)
debezium.mongodb.history-storage-file=./data/history.dat

# Performance tuning
debezium.mongodb.max-batch-size=2048        # Max events per batch
debezium.mongodb.max-queue-size=8192        # Max events in queue
debezium.mongodb.poll-interval-ms=1000      # Poll interval

# Capture settings
debezium.mongodb.capture-deleted-documents=true              # Capture deletes
debezium.mongodb.capture-full-document=true                   # Capture full document
debezium.mongodb.capture-full-document-update-description=true # Capture update details
```

### Configuration Mapping

| Property | Java Field | Description |
|----------|------------|-------------|
| `debezium.mongodb.connection-string` | `connectionString` | Source MongoDB connection |
| `debezium.mongodb.database` | `database` | Source database name |
| `debezium.mongodb.collections` | `collections` | Collections to monitor |
| `debezium.mongodb.destination.database` | `destination.database` | Destination database |
| `debezium.mongodb.destination.collection` | `destination.collection` | Destination collection |

---

## Usage Examples

### Starting the Application

```bash
# Build the project
mvn clean install

# Run the application
mvn spring-boot:run
```

### Testing CREATE Operation

```javascript
// In MongoDB shell
use pnt_sync_central_db

db.ChangeEvent.insertOne({
  _id: "test_001",
  modificationDate: new Date(),
  oneSendingKo: false,
  subscriptionSendingStatuses: [],
  crudOperation: "CREATE",
  content: "test_content",
  topic: "TEST_TOPIC",
  communicationPath: {
    sourceNode: { pointOfDelivery: "001" },
    destinationNode: { isBroadcaster: false, pointOfDelivery: "CENTRAL" }
  },
  _class: "it.pnt.nit.sync.local.lib.entity.changeEvent.ChangeEventDocument"
})
```

**Expected Result**:
- Document appears in `test.ChangeEvent`
- Log shows: "Inserted document into test.ChangeEvent: test_001"

### Testing UPDATE Operation

```javascript
// In MongoDB shell
use pnt_sync_central_db

db.ChangeEvent.updateOne(
  { _id: "test_001" },
  { $set: { oneSendingKo: true, crudOperation: "UPDATE" } }
)
```

**Expected Result**:
- Document updated in `test.ChangeEvent`
- Log shows: "Updated document in test.ChangeEvent: id=test_001, matched=1, modified=1"

### Testing DELETE Operation

```javascript
// In MongoDB shell
use pnt_sync_central_db

db.ChangeEvent.deleteOne({ _id: "test_001" })
```

**Expected Result**:
- Document deleted from `test.ChangeEvent`
- Log shows: "Deleted document from test.ChangeEvent: test_001"

### Verifying Changes

```javascript
// Check destination database
use test
db.ChangeEvent.find().pretty()
```

### Monitoring via API

```bash
# Check connector status
curl http://localhost:8080/api/debezium/status

# Health check
curl http://localhost:8080/api/debezium/health
```

---

## Troubleshooting

### Issue: "Replica set not specified in connection string"

**Error**:
```
Replica set not specified in connection string for REPLICA_SET cluster
```

**Solution**:
Update connection string to include replica set:
```properties
debezium.mongodb.connection-string=mongodb://localhost:27017/?replicaSet=rs0&directConnection=true
```

---

### Issue: "The $changeStream stage is only supported on replica sets"

**Error**:
```
Command failed with error 40573: 'The $changeStream stage is only supported on replica sets'
```

**Solution**:
1. Initialize MongoDB as replica set:
   ```javascript
   rs.initiate({
     _id: "rs0",
     members: [{ _id: 0, host: "localhost:27017" }]
   })
   ```
2. Wait a few seconds for replica set to become PRIMARY
3. Verify: `rs.status()`

---

### Issue: "Change event has no ID extracted"

**Error**:
```
Change event has no ID extracted. Operation: u, After: false, Before: false
```

**Solution**:
- ID should be extracted from source record key
- Check logs for "Extracted document ID from key"
- If still null, check key structure in logs

**Current Fix**:
- ID extraction from key is implemented
- Fallback to after/before documents
- Logs show extraction process

---

### Issue: "Update event has no 'after' document"

**Error**:
```
Update event has no 'after' document, skipping
```

**Solution**:
- Current implementation fetches full document from source
- Check that source MongoDB connection is working
- Verify document exists in source database

---

### Issue: "NoSuchFileException: .\data\offsets.dat"

**Error**:
```
java.nio.file.NoSuchFileException: .\data\offsets.dat
```

**Solution**:
- Data directory is created automatically on startup
- If still fails, manually create `./data` directory
- Check file permissions

---

### Issue: Document not syncing to destination

**Checklist**:
1. ✅ MongoDB replica set is configured
2. ✅ Connection string includes `replicaSet=rs0`
3. ✅ Source database and collection names are correct
4. ✅ Destination database and collection names are correct
5. ✅ Application logs show "Debezium connector started successfully"
6. ✅ Check logs for change events being received
7. ✅ Verify document ID is being extracted (not null)

---

## Best Practices

### 1. Replica Set Configuration
- Always use replica set (even for single-node)
- Use descriptive replica set names
- For production, use multi-node replica set

### 2. Connection Strings
- Always include `replicaSet` parameter
- Use `directConnection=true` for single-node
- Include authentication if needed

### 3. Error Handling
- Implement retry logic for transient errors
- Log all errors for debugging
- Monitor destination write failures

### 4. Performance Tuning
- Adjust `max-batch-size` based on document size
- Increase `max-queue-size` for high-volume scenarios
- Tune `poll-interval-ms` based on latency requirements

### 5. Monitoring
- Use REST API endpoints for health checks
- Monitor application logs
- Track offset file updates
- Monitor destination database size

### 6. Data Consistency
- Verify documents are synced correctly
- Check for missing updates
- Monitor for duplicate documents
- Validate data integrity periodically

---

## Advanced Topics

### Custom Event Processing

To add custom business logic:

```java
@Service
public class ChangeEventProcessor {
    
    private final DestinationWriterService destinationWriter;
    private final YourCustomService customService; // Add your service
    
    public void process(ChangeEvent event) {
        // Custom logic before writing
        if (shouldProcess(event)) {
            customService.processBeforeWrite(event);
        }
        
        // Write to destination
        destinationWriter.writeChangeEvent(event);
        
        // Custom logic after writing
        customService.processAfterWrite(event);
    }
}
```

### Filtering Events

To filter specific events:

```java
public void process(ChangeEvent event) {
    // Only process specific topics
    if (event.getAfter() != null) {
        String topic = (String) event.getAfter().get("topic");
        if ("TELEMEDICINE_EVENT_ENDED".equals(topic)) {
            destinationWriter.writeChangeEvent(event);
        }
    }
}
```

### Transforming Documents

To transform documents before writing:

```java
private void handleUpdate(ChangeEvent event) {
    Document document = convertMapToDocument(event.getAfter());
    
    // Transform document
    document.put("syncedAt", new Date());
    document.put("syncSource", "debezium");
    
    // Write transformed document
    destinationCollection.replaceOne(Filters.eq("_id", id), document);
}
```

---

## Summary

This implementation provides:

✅ **Real-time Change Detection**: Monitors MongoDB changes as they happen  
✅ **Automatic Replication**: Syncs changes to destination database  
✅ **Robust ID Extraction**: Handles multiple ID sources  
✅ **Full Document Fetching**: Gets complete documents when needed  
✅ **Error Handling**: Comprehensive error handling and logging  
✅ **REST API**: Monitoring and health check endpoints  
✅ **Configurable**: All settings via properties file  

The system is production-ready with proper error handling, logging, and monitoring capabilities.

---

## License

This project is a demo implementation for educational purposes.
