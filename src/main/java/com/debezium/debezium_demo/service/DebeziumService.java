package com.debezium.debezium_demo.service;

import com.debezium.debezium_demo.config.DebeziumProperties;
import com.debezium.debezium_demo.model.ChangeEvent;
import io.debezium.config.Configuration;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.springframework.stereotype.Service;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static io.debezium.data.Envelope.FieldName.*;
import static io.debezium.data.Envelope.Operation;

/**
 * Service for managing Debezium MongoDB connector lifecycle.
 * Handles engine initialization, event processing, and resource cleanup.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DebeziumService {
    
    private static final String CONNECTOR_CLASS = "io.debezium.connector.mongodb.MongoDbConnector";
    private static final String OFFSET_STORAGE_CLASS = "org.apache.kafka.connect.storage.FileOffsetBackingStore";
    private static final String CAPTURE_MODE = "change_streams";
    private static final String CAPTURE_SCOPE = "deployment";
    private static final String SNAPSHOT_MODE = "initial";
    private static final int SHUTDOWN_TIMEOUT_SECONDS = 30;
    
    private final DebeziumProperties debeziumProperties;
    private final ChangeEventProcessor eventProcessor;
    
    private DebeziumEngine<RecordChangeEvent<SourceRecord>> engine;
    private ExecutorService executor;
    private volatile boolean running = false;
    
    @PostConstruct
    public void start() {
        if (running) {
            log.warn("Debezium engine is already running");
            return;
        }
        
        try {
            log.info("Starting Debezium MongoDB connector...");
            createDataDirectory();
            engine = createEngine();
            executor = Executors.newSingleThreadExecutor(r -> {
                Thread thread = new Thread(r, "debezium-engine");
                thread.setDaemon(true);
                return thread;
            });
            executor.execute(engine);
            running = true;
            log.info("Debezium MongoDB connector started successfully");
        } catch (Exception e) {
            log.error("Failed to start Debezium engine", e);
            cleanupResources();
            throw new IllegalStateException("Failed to start Debezium engine", e);
        }
    }
    
    @PreDestroy
    public void stop() {
        if (!running || engine == null) {
            return;
        }
        
        try {
            log.info("Stopping Debezium MongoDB connector...");
            running = false;
            
            if (engine instanceof Closeable) {
                ((Closeable) engine).close();
            }
            
            shutdownExecutor();
            log.info("Debezium MongoDB connector stopped successfully");
        } catch (Exception e) {
            log.error("Error stopping Debezium engine", e);
        }
    }
    
    /**
     * Check if the service is running
     * 
     * @return true if running, false otherwise
     */
    public boolean isRunning() {
        return running;
    }
    
    /**
     * Create data directory for offset and history files
     */
    private void createDataDirectory() {
        String offsetFile = debeziumProperties.getOffsetStorageFile();
        if (offsetFile == null || offsetFile.isEmpty()) {
            return;
        }
        
        try {
            File offsetFileObj = new File(offsetFile);
            File dataDir = offsetFileObj.getParentFile();
            if (dataDir != null && !dataDir.exists()) {
                boolean created = dataDir.mkdirs();
                if (created) {
                    log.info("Created data directory: {}", dataDir.getAbsolutePath());
                } else {
                    log.warn("Failed to create data directory: {}", dataDir.getAbsolutePath());
                }
            }
        } catch (Exception e) {
            log.warn("Failed to create data directory: {}", e.getMessage());
        }
    }
    
    /**
     * Create and configure Debezium engine
     */
    private DebeziumEngine<RecordChangeEvent<SourceRecord>> createEngine() {
        Configuration config = buildConfiguration();
        
        return DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                .using(config.asProperties())
                .notifying(this::handleChangeEvent)
                .build();
    }
    
    /**
     * Build Debezium configuration from properties
     */
    private Configuration buildConfiguration() {
        Configuration.Builder configBuilder = Configuration.create()
                .with("name", debeziumProperties.getConnectorName())
                .with("connector.class", CONNECTOR_CLASS)
                .with("mongodb.connection.string", debeziumProperties.getConnectionString())
                .with("mongodb.name", debeziumProperties.getConnectorName())
                .with("database.include.list", debeziumProperties.getDatabase())
                .with("capture.mode", CAPTURE_MODE)
                .with("capture.scope", CAPTURE_SCOPE)
                .with("snapshot.mode", SNAPSHOT_MODE)
                .with("offset.storage", OFFSET_STORAGE_CLASS)
                .with("offset.storage.file.filename", debeziumProperties.getOffsetStorageFile())
                .with("offset.flush.interval.ms", debeziumProperties.getPollIntervalMs())
                .with("max.batch.size", debeziumProperties.getMaxBatchSize())
                .with("max.queue.size", debeziumProperties.getMaxQueueSize())
                .with("poll.interval.ms", debeziumProperties.getPollIntervalMs())
                .with("mongodb.capture.deleted.documents", String.valueOf(debeziumProperties.isCaptureDeletedDocuments()))
                .with("mongodb.capture.full.document", String.valueOf(debeziumProperties.isCaptureFullDocument()))
                .with("mongodb.capture.full.document.update.description", 
                      String.valueOf(debeziumProperties.isCaptureFullDocumentUpdateDescription()))
                .with("topic.prefix", debeziumProperties.getConnectorName());
        
        String collectionList = buildCollectionIncludeList();
        if (collectionList != null && !collectionList.trim().isEmpty()) {
            configBuilder.with("collection.include.list", collectionList);
        }
        
        return configBuilder.build();
    }
    
    /**
     * Build collection include list from properties
     */
    private String buildCollectionIncludeList() {
        String collections = debeziumProperties.getCollections();
        if (collections == null || collections.trim().isEmpty()) {
            return "";
        }
        
        String database = debeziumProperties.getDatabase();
        return java.util.Arrays.stream(collections.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(collection -> database + "." + collection)
                .collect(Collectors.joining(","));
    }
    
    /**
     * Handle change events from Debezium
     */
    private void handleChangeEvent(RecordChangeEvent<SourceRecord> recordChangeEvent) {
        SourceRecord sourceRecord = recordChangeEvent.record();
        log.debug("Received change event from topic: {}", sourceRecord.topic());
        
        try {
            Struct sourceRecordChangeValue = (Struct) sourceRecord.value();
            if (sourceRecordChangeValue == null) {
                log.warn("Received null value in change event");
                return;
            }
            
            Operation operation = extractOperation(sourceRecordChangeValue);
            if (operation == null) {
                return;
            }
            
            String documentIdFromKey = extractDocumentIdFromKey(sourceRecord);
            ChangeEvent changeEvent = buildChangeEvent(sourceRecord, sourceRecordChangeValue, operation, documentIdFromKey);
            
            if (changeEvent.getId() == null) {
                log.warn("Change event has no ID extracted. Operation: {}, Key: {}", 
                        operation.code(), documentIdFromKey);
            }
            
            eventProcessor.process(changeEvent);
        } catch (Exception e) {
            log.error("Error handling change event from topic: {}", sourceRecord.topic(), e);
        }
    }
    
    /**
     * Extract operation type from source record value
     */
    private Operation extractOperation(Struct sourceRecordChangeValue) {
        try {
            String operationCode = (String) sourceRecordChangeValue.get(OPERATION);
            Operation operation = Operation.forCode(operationCode);
            if (operation == null) {
                log.warn("Unknown operation code: {}", operationCode);
            }
            return operation;
        } catch (Exception e) {
            log.error("Failed to extract operation from change event", e);
            return null;
        }
    }
    
    /**
     * Extract document ID from source record key
     */
    private String extractDocumentIdFromKey(SourceRecord sourceRecord) {
        try {
            Struct key = (Struct) sourceRecord.key();
            if (key == null) {
                return null;
            }
            
            Object id = extractIdFromKeyStruct(key);
            if (id == null) {
                log.debug("Could not extract document ID from key structure");
                return null;
            }
            
            String idString = sanitizeIdString(id.toString());
            log.debug("Extracted ID from key: {}", idString);
            return idString;
        } catch (Exception e) {
            log.warn("Could not extract ID from source record key: {}", e.getMessage());
            return null;
        }
    }
    
    /**
     * Extract ID from key struct by trying different field names
     */
    private Object extractIdFromKeyStruct(Struct key) {
        // Try "id" field first
        if (key.schema().field("id") != null) {
            return key.get("id");
        }
        
        // Try "_id" field
        if (key.schema().field("_id") != null) {
            return key.get("_id");
        }
        
        // Try to get the first field value (usually the ID)
        if (!key.schema().fields().isEmpty()) {
            return key.get(key.schema().fields().get(0));
        }
        
        return null;
    }
    
    /**
     * Sanitize ID string by removing quotes if present
     */
    private String sanitizeIdString(String idString) {
        if (idString != null && idString.length() >= 2 && 
            idString.startsWith("\"") && idString.endsWith("\"")) {
            return idString.substring(1, idString.length() - 1);
        }
        return idString;
    }
    
    /**
     * Build ChangeEvent from Debezium source record
     */
    private ChangeEvent buildChangeEvent(SourceRecord sourceRecord, 
                                        Struct sourceRecordChangeValue, 
                                        Operation operation,
                                        String documentIdFromKey) {
        ChangeEvent.ChangeEventBuilder builder = ChangeEvent.builder();
        
        extractSourceInfo(sourceRecordChangeValue, builder);
        builder.op(operation.code());
        extractTimestamp(sourceRecordChangeValue, builder);
        extractDocumentData(sourceRecordChangeValue, builder, documentIdFromKey);
        extractUpdateDescription(sourceRecordChangeValue, operation, builder);
        
        return builder.build();
    }
    
    /**
     * Extract source information from change event
     */
    private void extractSourceInfo(Struct sourceRecordChangeValue, ChangeEvent.ChangeEventBuilder builder) {
        Struct source = (Struct) sourceRecordChangeValue.get(SOURCE);
        if (source == null) {
            return;
        }
        
        ChangeEvent.SourceInfo.SourceInfoBuilder sourceInfoBuilder = ChangeEvent.SourceInfo.builder();
        
        setFieldIfPresent(source, "version", sourceInfoBuilder::version);
        setFieldIfPresent(source, "connector", sourceInfoBuilder::connector);
        setFieldIfPresent(source, "name", sourceInfoBuilder::name);
        setFieldIfPresent(source, "db", sourceInfoBuilder::db);
        setFieldIfPresent(source, "rs", sourceInfoBuilder::rs);
        setFieldIfPresent(source, "collection", sourceInfoBuilder::collection);
        setSnapshotField(source, sourceInfoBuilder);
        setObjectFieldAsString(source, "ts_ms", sourceInfoBuilder::tsMs);
        setIntFieldIfPresent(source, "ord", sourceInfoBuilder::ord);
        setObjectFieldAsString(source, "lsid", sourceInfoBuilder::lsid);
        setLongFieldIfPresent(source, "txn_number", sourceInfoBuilder::txnNumber);
        
        builder.source(sourceInfoBuilder.build());
    }
    
    /**
     * Set field if present in struct (for String fields)
     */
    private void setFieldIfPresent(Struct struct, String fieldName, java.util.function.Consumer<String> setter) {
        if (struct.schema().field(fieldName) != null) {
            try {
                String value = struct.getString(fieldName);
                if (value != null) {
                    setter.accept(value);
                }
            } catch (Exception e) {
                log.debug("Field '{}' is not a String type, skipping: {}", fieldName, e.getMessage());
            }
        }
    }
    
    /**
     * Set field as string if present in struct (handles any type by converting to string)
     */
    private void setObjectFieldAsString(Struct struct, String fieldName, java.util.function.Consumer<String> setter) {
        if (struct.schema().field(fieldName) != null) {
            try {
                Object value = struct.get(fieldName);
                if (value != null) {
                    setter.accept(value.toString());
                }
            } catch (Exception e) {
                log.warn("Failed to extract field '{}' as string: {}", fieldName, e.getMessage());
            }
        }
    }
    
    /**
     * Set integer field if present in struct
     */
    private void setIntFieldIfPresent(Struct struct, String fieldName, java.util.function.Consumer<Integer> setter) {
        if (struct.schema().field(fieldName) != null) {
            Integer value = struct.getInt32(fieldName);
            if (value != null) {
                setter.accept(value);
            }
        }
    }
    
    /**
     * Set long field if present in struct
     */
    private void setLongFieldIfPresent(Struct struct, String fieldName, java.util.function.Consumer<Long> setter) {
        if (struct.schema().field(fieldName) != null) {
            Long value = struct.getInt64(fieldName);
            if (value != null) {
                setter.accept(value);
            }
        }
    }
    
    /**
     * Set snapshot field with proper type handling
     */
    private void setSnapshotField(Struct source, ChangeEvent.SourceInfo.SourceInfoBuilder sourceInfoBuilder) {
        if (source.schema().field("snapshot") == null) {
            return;
        }
        
        try {
            Object snapshotValue = source.get("snapshot");
            if (snapshotValue instanceof Boolean) {
                sourceInfoBuilder.snapshot((Boolean) snapshotValue);
            } else if (snapshotValue != null) {
                sourceInfoBuilder.snapshot(Boolean.parseBoolean(snapshotValue.toString()));
            }
        } catch (Exception e) {
            log.warn("Failed to parse snapshot field: {}", e.getMessage());
        }
    }
    
    /**
     * Extract timestamp from change event
     */
    private void extractTimestamp(Struct sourceRecordChangeValue, ChangeEvent.ChangeEventBuilder builder) {
        Long tsMs = sourceRecordChangeValue.getInt64(TIMESTAMP);
        if (tsMs != null) {
            builder.tsMs(java.time.Instant.ofEpochMilli(tsMs));
        }
    }
    
    /**
     * Extract document data (before/after) and ID
     */
    private void extractDocumentData(Struct sourceRecordChangeValue, 
                                    ChangeEvent.ChangeEventBuilder builder,
                                    String documentIdFromKey) {
        Struct before = (Struct) sourceRecordChangeValue.get(BEFORE);
        if (before != null) {
            builder.before(convertStructToMap(before));
        }
        
        Struct after = (Struct) sourceRecordChangeValue.get(AFTER);
        String extractedId = null;
        
        if (after != null) {
            Map<String, Object> afterMap = convertStructToMap(after);
            builder.after(afterMap);
            extractedId = extractIdFromDocument(after, afterMap);
        }
        
        // For update operations, try to get ID from before if not found in after
        if (extractedId == null && before != null) {
            Map<String, Object> beforeMap = convertStructToMap(before);
            extractedId = extractIdFromDocument(before, beforeMap);
        }
        
        // Use ID from key as fallback
        if (extractedId == null && documentIdFromKey != null) {
            extractedId = documentIdFromKey;
            log.debug("Using ID from key as fallback: {}", extractedId);
        }
        
        if (extractedId != null) {
            builder.id(extractedId);
        } else {
            log.error("No ID could be extracted for change event. Key: {}, After: {}, Before: {}", 
                    documentIdFromKey, after != null, before != null);
        }
    }
    
    /**
     * Extract ID from document struct or map
     */
    private String extractIdFromDocument(Struct struct, Map<String, Object> map) {
        // Try to extract from Struct first
        try {
            if (struct != null) {
                Object id = struct.get("_id");
                if (id != null) {
                    return id.toString();
                }
            }
        } catch (Exception e) {
            log.debug("Could not extract _id from Struct: {}", e.getMessage());
        }
        
        // Try from map
        if (map != null && map.containsKey("_id")) {
            Object idFromMap = map.get("_id");
            if (idFromMap != null) {
                return idFromMap.toString();
            }
        }
        
        return null;
    }
    
    /**
     * Extract update description for update operations
     */
    private void extractUpdateDescription(Struct sourceRecordChangeValue, 
                                         Operation operation,
                                         ChangeEvent.ChangeEventBuilder builder) {
        if (operation != Operation.UPDATE) {
            return;
        }
        
        if (sourceRecordChangeValue.schema().field("updateDescription") == null) {
            return;
        }
        
        Struct updateDescription = (Struct) sourceRecordChangeValue.get("updateDescription");
        if (updateDescription == null) {
            return;
        }
        
        ChangeEvent.UpdateDescription.UpdateDescriptionBuilder updateDescBuilder = 
                ChangeEvent.UpdateDescription.builder();
        
        extractUpdatedFields(updateDescription, updateDescBuilder);
        extractRemovedFields(updateDescription, updateDescBuilder);
        extractTruncatedArrays(updateDescription, updateDescBuilder);
        
        builder.updateDescription(updateDescBuilder.build());
    }
    
    /**
     * Extract updated fields from update description
     */
    private void extractUpdatedFields(Struct updateDescription, 
                                     ChangeEvent.UpdateDescription.UpdateDescriptionBuilder builder) {
        if (updateDescription.schema().field("updatedFields") == null) {
            return;
        }
        
        Object updatedFields = updateDescription.get("updatedFields");
        if (updatedFields instanceof Struct) {
            builder.updatedFields(convertStructToMap((Struct) updatedFields));
        } else if (updatedFields instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) updatedFields;
            builder.updatedFields(map);
        }
    }
    
    /**
     * Extract removed fields from update description
     */
    private void extractRemovedFields(Struct updateDescription, 
                                     ChangeEvent.UpdateDescription.UpdateDescriptionBuilder builder) {
        if (updateDescription.schema().field("removedFields") == null) {
            return;
        }
        
        Object removedFields = updateDescription.get("removedFields");
        if (removedFields instanceof List) {
            builder.removedFields(((List<?>) removedFields).toArray(new String[0]));
        }
    }
    
    /**
     * Extract truncated arrays from update description
     */
    private void extractTruncatedArrays(Struct updateDescription, 
                                       ChangeEvent.UpdateDescription.UpdateDescriptionBuilder builder) {
        if (updateDescription.schema().field("truncatedArrays") == null) {
            return;
        }
        
        Object truncatedArrays = updateDescription.get("truncatedArrays");
        if (truncatedArrays instanceof Struct) {
            builder.truncatedArrays(convertStructToMap((Struct) truncatedArrays));
        } else if (truncatedArrays instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) truncatedArrays;
            builder.truncatedArrays(map);
        }
    }
    
    /**
     * Convert Struct to Map recursively
     */
    private Map<String, Object> convertStructToMap(Struct struct) {
        if (struct == null) {
            return null;
        }
        
        Map<String, Object> map = new HashMap<>();
        struct.schema().fields().forEach(field -> {
            try {
                Object value = struct.get(field);
                if (value == null) {
                    map.put(field.name(), null);
                } else if (value instanceof Struct) {
                    map.put(field.name(), convertStructToMap((Struct) value));
                } else if (value instanceof List) {
                    map.put(field.name(), convertList((List<?>) value));
                } else {
                    map.put(field.name(), value);
                }
            } catch (Exception e) {
                log.warn("Error converting field {} to map", field.name(), e);
            }
        });
        return map;
    }
    
    /**
     * Convert List to List recursively (handling nested Structs)
     */
    private List<Object> convertList(List<?> list) {
        if (list == null) {
            return null;
        }
        
        List<Object> result = new java.util.ArrayList<>();
        for (Object item : list) {
            if (item instanceof Struct) {
                result.add(convertStructToMap((Struct) item));
            } else if (item instanceof List) {
                result.add(convertList((List<?>) item));
            } else {
                result.add(item);
            }
        }
        return result;
    }
    
    /**
     * Shutdown executor service gracefully
     */
    private void shutdownExecutor() {
        if (executor == null) {
            return;
        }
        
        executor.shutdown();
        try {
            if (!executor.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Executor did not terminate within {} seconds, forcing shutdown", SHUTDOWN_TIMEOUT_SECONDS);
                executor.shutdownNow();
                if (!executor.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    log.error("Executor did not terminate after forced shutdown");
                }
            }
        } catch (InterruptedException e) {
            log.warn("Interrupted while waiting for executor shutdown", e);
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
    
    /**
     * Cleanup resources in case of initialization failure
     */
    private void cleanupResources() {
        if (engine instanceof Closeable) {
            try {
                ((Closeable) engine).close();
            } catch (IOException e) {
                log.error("Error closing engine during cleanup", e);
            }
        }
        shutdownExecutor();
    }
}
