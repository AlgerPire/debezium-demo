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
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.springframework.stereotype.Service;

import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import static io.debezium.data.Envelope.FieldName.*;
import static io.debezium.data.Envelope.Operation;

/**
 * Service for managing Debezium MongoDB connector lifecycle
 */
@Slf4j
@Service
public class DebeziumService {
    
    private final DebeziumProperties debeziumProperties;
    private final ChangeEventProcessor eventProcessor;
    private DebeziumEngine<RecordChangeEvent<SourceRecord>> engine;
    private final Executor executor = Executors.newSingleThreadExecutor();
    private volatile boolean running = false;
    
    public DebeziumService(DebeziumProperties debeziumProperties, 
                          ChangeEventProcessor eventProcessor) {
        this.debeziumProperties = debeziumProperties;
        this.eventProcessor = eventProcessor;
    }
    
    @PostConstruct
    public void start() {
        if (running) {
            log.warn("Debezium engine is already running");
            return;
        }
        
        try {
            log.info("Starting Debezium MongoDB connector...");
            
            // Create data directory if it doesn't exist
            createDataDirectory();
            
            engine = createEngine();
            executor.execute(engine);
            running = true;
            log.info("Debezium MongoDB connector started successfully");
        } catch (Exception e) {
            log.error("Failed to start Debezium engine", e);
            throw new RuntimeException("Failed to start Debezium engine", e);
        }
    }
    
    /**
     * Create data directory for offset and history files
     */
    private void createDataDirectory() {
        try {
            String offsetFile = debeziumProperties.getOffsetStorageFile();
            if (offsetFile != null && !offsetFile.isEmpty()) {
                java.io.File offsetFileObj = new java.io.File(offsetFile);
                java.io.File dataDir = offsetFileObj.getParentFile();
                if (dataDir != null && !dataDir.exists()) {
                    dataDir.mkdirs();
                    log.info("Created data directory: {}", dataDir.getAbsolutePath());
                }
            }
        } catch (Exception e) {
            log.warn("Failed to create data directory: {}", e.getMessage());
        }
    }
    
    @PreDestroy
    public void stop() {
        if (!running || engine == null) {
            return;
        }
        
        try {
            log.info("Stopping Debezium MongoDB connector...");
            if (engine instanceof java.io.Closeable) {
                ((java.io.Closeable) engine).close();
            }
            running = false;
            log.info("Debezium MongoDB connector stopped successfully");
        } catch (Exception e) {
            log.error("Error stopping Debezium engine", e);
        }
    }
    
    /**
     * Create and configure Debezium engine
     */
    private DebeziumEngine<RecordChangeEvent<SourceRecord>> createEngine() {
        Configuration.Builder configBuilder = Configuration.create()
                .with("name", debeziumProperties.getConnectorName())
                .with("connector.class", "io.debezium.connector.mongodb.MongoDbConnector")
                .with("mongodb.connection.string", debeziumProperties.getConnectionString())
                .with("mongodb.name", debeziumProperties.getConnectorName())
                .with("database.include.list", debeziumProperties.getDatabase())
                .with("capture.mode", "change_streams")
                .with("capture.scope", "deployment")
                .with("snapshot.mode", "initial")
                .with("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore")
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
        
        // Add collection include list if specified
        String collectionList = buildCollectionIncludeList();
        if (collectionList != null && !collectionList.trim().isEmpty()) {
            configBuilder.with("collection.include.list", collectionList);
        }
        
        Configuration config = configBuilder.build();
        
        return DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                .using(config.asProperties())
                .notifying(this::handleChangeEvent)
                .build();
    }
    
    /**
     * Handle change events from Debezium
     */
    private void handleChangeEvent(RecordChangeEvent<SourceRecord> sourceRecordRecordChangeEvent) {
        SourceRecord sourceRecord = sourceRecordRecordChangeEvent.record();
        log.debug("Received change event from topic: {}", sourceRecord.topic());
        
        try {
            Struct sourceRecordChangeValue = (Struct) sourceRecord.value();
            if (sourceRecordChangeValue == null) {
                log.warn("Received null value in change event");
                return;
            }
            
            // Extract operation type
            Operation operation = Operation.forCode((String) sourceRecordChangeValue.get(OPERATION));
            if (operation == null) {
                log.warn("Unknown operation code: {}", sourceRecordChangeValue.get(OPERATION));
                return;
            }
            
            // Extract document ID from source record key (documentKey)
            String documentIdFromKey = extractDocumentIdFromKey(sourceRecord);
            
            // Log key extraction for debugging
            if (documentIdFromKey != null) {
                log.debug("Extracted document ID from key: {}", documentIdFromKey);
            } else {
                log.warn("Could not extract document ID from key. Key structure: {}", 
                        sourceRecord.key() != null ? sourceRecord.key().toString() : "null");
            }
            
            // Build change event
            ChangeEvent changeEvent = buildChangeEvent(sourceRecord, sourceRecordChangeValue, operation, documentIdFromKey);
            
            // Log ID extraction for debugging
            if (changeEvent.getId() == null) {
                log.warn("Change event has no ID extracted. Operation: {}, After: {}, Before: {}, Key: {}", 
                        operation.code(),
                        changeEvent.getAfter() != null && changeEvent.getAfter().containsKey("_id"),
                        changeEvent.getBefore() != null && changeEvent.getBefore().containsKey("_id"),
                        documentIdFromKey);
            }
            
            // Process the event
            eventProcessor.process(changeEvent);
            
        } catch (Exception e) {
            log.error("Error handling change event", e);
        }
    }
    
    /**
     * Extract document ID from source record key (documentKey)
     */
    private String extractDocumentIdFromKey(SourceRecord sourceRecord) {
        try {
            Struct key = (Struct) sourceRecord.key();
            if (key != null) {
                // MongoDB document key structure: { "id": "documentId" }
                // Try different field names that might contain the ID
                Object id = null;
                
                // Try "id" field first
                if (key.schema().field("id") != null) {
                    id = key.get("id");
                }
                
                // If not found, try "_id" field
                if (id == null && key.schema().field("_id") != null) {
                    id = key.get("_id");
                }
                
                // If still not found, try to get any field that might be the ID
                if (id == null && key.schema().fields().size() > 0) {
                    // Get the first field value (usually the ID)
                    id = key.get(key.schema().fields().get(0));
                }
                
                if (id != null) {
                    String idString = id.toString();
                    // Remove quotes if present
                    if (idString.startsWith("\"") && idString.endsWith("\"")) {
                        idString = idString.substring(1, idString.length() - 1);
                    }
                    log.debug("Extracted ID from key: {}", idString);
                    return idString;
                }
            }
        } catch (Exception e) {
            log.warn("Could not extract ID from source record key: {}", e.getMessage());
        }
        return null;
    }
    
    /**
     * Build ChangeEvent from Debezium source record
     */
    private ChangeEvent buildChangeEvent(SourceRecord sourceRecord, 
                                        Struct sourceRecordChangeValue, 
                                        Operation operation,
                                        String documentIdFromKey) {
        ChangeEvent.ChangeEventBuilder builder = ChangeEvent.builder();
        
        // Extract source information
        Struct source = (Struct) sourceRecordChangeValue.get(SOURCE);
        if (source != null) {
            ChangeEvent.SourceInfo.SourceInfoBuilder sourceInfoBuilder = ChangeEvent.SourceInfo.builder();
            
            if (source.schema().field("version") != null) {
                sourceInfoBuilder.version(source.getString("version"));
            }
            if (source.schema().field("connector") != null) {
                sourceInfoBuilder.connector(source.getString("connector"));
            }
            if (source.schema().field("name") != null) {
                sourceInfoBuilder.name(source.getString("name"));
            }
            if (source.schema().field("db") != null) {
                sourceInfoBuilder.db(source.getString("db"));
            }
            if (source.schema().field("rs") != null) {
                sourceInfoBuilder.rs(source.getString("rs"));
            }
            if (source.schema().field("collection") != null) {
                sourceInfoBuilder.collection(source.getString("collection"));
            }
            if (source.schema().field("snapshot") != null) {
                try {
                    Object snapshotValue = source.get("snapshot");
                    if (snapshotValue instanceof Boolean) {
                        sourceInfoBuilder.snapshot((Boolean) snapshotValue);
                    } else if (snapshotValue instanceof String) {
                        sourceInfoBuilder.snapshot(Boolean.parseBoolean((String) snapshotValue));
                    } else if (snapshotValue != null) {
                        sourceInfoBuilder.snapshot(Boolean.parseBoolean(snapshotValue.toString()));
                    }
                } catch (Exception e) {
                    log.warn("Failed to parse snapshot field, skipping: {}", e.getMessage());
                }
            }
            if (source.schema().field("ts_ms") != null) {
                Object tsMsObj = source.get("ts_ms");
                if (tsMsObj != null) {
                    sourceInfoBuilder.tsMs(tsMsObj.toString());
                }
            }
            if (source.schema().field("ord") != null) {
                sourceInfoBuilder.ord(source.getInt32("ord"));
            }
            if (source.schema().field("lsid") != null) {
                Object lsid = source.get("lsid");
                if (lsid != null) {
                    sourceInfoBuilder.lsid(lsid.toString());
                }
            }
            if (source.schema().field("txn_number") != null) {
                sourceInfoBuilder.txnNumber(source.getInt64("txn_number"));
            }
            
            builder.source(sourceInfoBuilder.build());
        }
        
        // Set operation
        builder.op(operation.code());
        
        // Set timestamp
        Long tsMs = sourceRecordChangeValue.getInt64(TIMESTAMP);
        if (tsMs != null) {
            builder.tsMs(java.time.Instant.ofEpochMilli(tsMs));
        }
        
        // Extract before and after documents
        Struct before = (Struct) sourceRecordChangeValue.get(BEFORE);
        if (before != null) {
            builder.before(convertStructToMap(before));
        }
        
        Struct after = (Struct) sourceRecordChangeValue.get(AFTER);
        String extractedId = null;
        java.util.Map<String, Object> afterMap = null;
        
        if (after != null) {
            afterMap = convertStructToMap(after);
            builder.after(afterMap);
            
            // Try to extract _id from Struct first
            try {
                Object id = after.get("_id");
                if (id != null) {
                    extractedId = id.toString();
                }
            } catch (Exception e) {
                log.debug("Could not extract _id from Struct, will try from map: {}", e.getMessage());
            }
            
            // If not found in Struct, try from converted map
            if (extractedId == null && afterMap != null && afterMap.containsKey("_id")) {
                Object idFromMap = afterMap.get("_id");
                if (idFromMap != null) {
                    extractedId = idFromMap.toString();
                }
            }
        }
        
        // For update operations, if ID not found in after, try to get from before
        if (extractedId == null && before != null) {
            try {
                Object id = before.get("_id");
                if (id != null) {
                    extractedId = id.toString();
                }
            } catch (Exception e) {
                log.debug("Could not extract _id from before Struct: {}", e.getMessage());
            }
            
            // Try from before map if Struct extraction failed
            if (extractedId == null) {
                java.util.Map<String, Object> beforeMap = convertStructToMap(before);
                if (beforeMap != null && beforeMap.containsKey("_id")) {
                    Object idFromMap = beforeMap.get("_id");
                    if (idFromMap != null) {
                        extractedId = idFromMap.toString();
                    }
                }
            }
        }
        
        // Use ID from key as fallback (this is the most reliable source for MongoDB change streams)
        // For MongoDB change streams, the key is the most reliable source of the document ID
        if (extractedId == null && documentIdFromKey != null) {
            extractedId = documentIdFromKey;
            log.info("Using ID from key as fallback: {}", extractedId);
        }
        
        // Set the ID in the builder - this is critical for updates
        if (extractedId != null) {
            builder.id(extractedId);
            log.info("Set ChangeEvent ID to: {}", extractedId);
        } else {
            log.error("No ID could be extracted for change event. Key: {}, After: {}, Before: {}, Operation: {}", 
                    documentIdFromKey,
                    after != null,
                    before != null,
                    operation.code());
        }
        
        // Extract update description for update operations
        if (operation == Operation.UPDATE) {
            if (sourceRecordChangeValue.schema().field("updateDescription") != null) {
                Struct updateDescription = (Struct) sourceRecordChangeValue.get("updateDescription");
                if (updateDescription != null) {
                    ChangeEvent.UpdateDescription.UpdateDescriptionBuilder updateDescBuilder = 
                            ChangeEvent.UpdateDescription.builder();
                    
                    if (updateDescription.schema().field("updatedFields") != null) {
                        Object updatedFields = updateDescription.get("updatedFields");
                        if (updatedFields instanceof Struct) {
                            updateDescBuilder.updatedFields(convertStructToMap((Struct) updatedFields));
                        } else if (updatedFields instanceof java.util.Map) {
                            @SuppressWarnings("unchecked")
                            java.util.Map<String, Object> map = (java.util.Map<String, Object>) updatedFields;
                            updateDescBuilder.updatedFields(map);
                        }
                    }
                    
                    if (updateDescription.schema().field("removedFields") != null) {
                        updateDescBuilder.removedFields(extractStringArray(updateDescription, "removedFields"));
                    }
                    
                    if (updateDescription.schema().field("truncatedArrays") != null) {
                        Object truncatedArrays = updateDescription.get("truncatedArrays");
                        if (truncatedArrays instanceof Struct) {
                            updateDescBuilder.truncatedArrays(convertStructToMap((Struct) truncatedArrays));
                        } else if (truncatedArrays instanceof java.util.Map) {
                            @SuppressWarnings("unchecked")
                            java.util.Map<String, Object> map = (java.util.Map<String, Object>) truncatedArrays;
                            updateDescBuilder.truncatedArrays(map);
                        }
                    }
                    
                    builder.updateDescription(updateDescBuilder.build());
                }
            }
        }
        
        return builder.build();
    }
    
    /**
     * Convert Struct to Map
     */
    private java.util.Map<String, Object> convertStructToMap(Struct struct) {
        if (struct == null) {
            return null;
        }
        
        java.util.Map<String, Object> map = new java.util.HashMap<>();
        struct.schema().fields().forEach(field -> {
            try {
                Object value = struct.get(field);
                if (value == null) {
                    map.put(field.name(), null);
                } else if (value instanceof Struct) {
                    map.put(field.name(), convertStructToMap((Struct) value));
                } else if (value instanceof java.util.List) {
                    map.put(field.name(), convertList((java.util.List<?>) value));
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
     * Convert List to List (handling nested Structs)
     */
    private java.util.List<Object> convertList(java.util.List<?> list) {
        if (list == null) {
            return null;
        }
        java.util.List<Object> result = new java.util.ArrayList<>();
        for (Object item : list) {
            if (item instanceof Struct) {
                result.add(convertStructToMap((Struct) item));
            } else if (item instanceof java.util.List) {
                result.add(convertList((java.util.List<?>) item));
            } else {
                result.add(item);
            }
        }
        return result;
    }
    
    /**
     * Extract string array from Struct
     */
    private String[] extractStringArray(Struct struct, String fieldName) {
        Object value = struct.get(fieldName);
        if (value == null) {
            return null;
        }
        if (value instanceof java.util.List) {
            return ((java.util.List<?>) value).toArray(new String[0]);
        }
        return null;
    }
    
    /**
     * Build collection include list
     */
    private String buildCollectionIncludeList() {
        if (debeziumProperties.getCollections() == null || 
            debeziumProperties.getCollections().trim().isEmpty()) {
            return "";
        }
        
        String database = debeziumProperties.getDatabase();
        return java.util.Arrays.stream(debeziumProperties.getCollections().split(","))
                .map(String::trim)
                .map(collection -> database + "." + collection)
                .collect(java.util.stream.Collectors.joining(","));
    }
    
    
    /**
     * Check if the service is running
     */
    public boolean isRunning() {
        return running;
    }
}

