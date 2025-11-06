package com.debezium.debezium_demo.service;

import com.debezium.debezium_demo.config.DebeziumProperties;
import com.debezium.debezium_demo.model.ChangeEvent;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOptions;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * Service for writing change events to the destination MongoDB database.
 * Handles create, update, delete, and read operations.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DestinationWriterService {
    
    private static final String ID_FIELD = "_id";
    private static final String DATE_FIELD = "$date";
    private static final ReplaceOptions UPSERT_OPTIONS = new ReplaceOptions().upsert(true);
    
    private final DebeziumProperties debeziumProperties;
    
    private MongoClient mongoClient;
    private MongoClient sourceMongoClient;
    private MongoDatabase destinationDatabase;
    private MongoCollection<Document> destinationCollection;
    private MongoDatabase sourceDatabase;
    private MongoCollection<Document> sourceCollection;
    
    @PostConstruct
    public void init() {
        try {
            initializeDestinationConnection();
            initializeSourceConnection();
            log.info("Destination writer service initialized successfully");
        } catch (Exception e) {
            log.error("Failed to initialize destination writer service", e);
            cleanup();
            throw new IllegalStateException("Failed to initialize destination writer service", e);
        }
    }
    
    @PreDestroy
    public void cleanup() {
        closeSourceConnection();
        closeDestinationConnection();
    }
    
    /**
     * Write change event to destination database
     * 
     * @param event The change event to write
     * @throws IllegalStateException if destination collection is not initialized
     * @throws RuntimeException if writing fails
     */
    public void writeChangeEvent(ChangeEvent event) {
        if (destinationCollection == null) {
            log.error("Destination collection not initialized");
            throw new IllegalStateException("Destination collection not initialized");
        }
        
        if (event == null) {
            log.warn("Received null change event, skipping");
            return;
        }
        
        try {
            OperationType operationType = OperationType.fromCode(event.getOp());
            if (operationType == null) {
                log.warn("Unknown operation type: {}, skipping event", event.getOp());
                return;
            }
            
            switch (operationType) {
                case CREATE -> handleCreate(event);
                case UPDATE -> handleUpdate(event);
                case DELETE -> handleDelete(event);
                case READ -> handleRead(event);
            }
        } catch (Exception e) {
            log.error("Error writing change event to destination: id={}, operation={}", 
                    event.getId(), event.getOp(), e);
            throw new RuntimeException("Failed to write change event", e);
        }
    }
    
    /**
     * Initialize destination MongoDB connection
     */
    private void initializeDestinationConnection() {
        DebeziumProperties.Destination destination = debeziumProperties.getDestination();
        String connectionString = destination.getConnectionString();
        
        if (connectionString == null || connectionString.isEmpty()) {
            throw new IllegalStateException("Destination connection string is not configured");
        }
        
        log.info("Connecting to destination MongoDB: {} -> {}.{}", 
                connectionString, 
                destination.getDatabase(), 
                destination.getCollection());
        
        mongoClient = MongoClients.create(connectionString);
        destinationDatabase = mongoClient.getDatabase(destination.getDatabase());
        destinationCollection = destinationDatabase.getCollection(destination.getCollection());
        
        log.info("Connected to destination MongoDB successfully");
    }
    
    /**
     * Initialize source MongoDB connection for fetching full documents
     */
    private void initializeSourceConnection() {
        String sourceConnectionString = debeziumProperties.getConnectionString();
        if (sourceConnectionString == null || sourceConnectionString.isEmpty()) {
            log.warn("Source connection string not configured, will not be able to fetch full documents");
            return;
        }
        
        String collections = debeziumProperties.getCollections();
        if (collections == null || collections.trim().isEmpty()) {
            log.warn("Source collections not configured, will not be able to fetch full documents");
            return;
        }
        
        try {
            sourceMongoClient = MongoClients.create(sourceConnectionString);
            sourceDatabase = sourceMongoClient.getDatabase(debeziumProperties.getDatabase());
            String firstCollection = collections.split(",")[0].trim();
            sourceCollection = sourceDatabase.getCollection(firstCollection);
            
            log.info("Connected to source MongoDB for fetching full documents: {}.{}", 
                    debeziumProperties.getDatabase(), 
                    sourceCollection.getNamespace().getCollectionName());
        } catch (Exception e) {
            log.warn("Failed to connect to source MongoDB, will not be able to fetch full documents: {}", 
                    e.getMessage());
        }
    }
    
    /**
     * Close source MongoDB connection
     */
    private void closeSourceConnection() {
        if (sourceMongoClient != null) {
            try {
                sourceMongoClient.close();
                log.info("Closed source MongoDB connection");
            } catch (Exception e) {
                log.error("Error closing source MongoDB connection", e);
            }
        }
    }
    
    /**
     * Close destination MongoDB connection
     */
    private void closeDestinationConnection() {
        if (mongoClient != null) {
            try {
                mongoClient.close();
                log.info("Closed destination MongoDB connection");
            } catch (Exception e) {
                log.error("Error closing destination MongoDB connection", e);
            }
        }
    }
    
    /**
     * Handle create operation - insert document into destination
     */
    private void handleCreate(ChangeEvent event) {
        if (event.getAfter() == null || event.getAfter().isEmpty()) {
            log.warn("Create event has no 'after' document, skipping. ID: {}", event.getId());
            return;
        }
        
        Document document = convertMapToDocument(event.getAfter());
        Object id = extractAndConvertId(event);
        
        if (id != null) {
            document.put(ID_FIELD, id);
        }
        
        destinationCollection.replaceOne(
                Filters.eq(ID_FIELD, id != null ? id : convertId(event.getId())),
                document,
                UPSERT_OPTIONS
        );
        
        log.info("Inserted document into {}.{}: {}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                event.getId());
    }
    
    /**
     * Handle update operation - replace document in destination
     */
    private void handleUpdate(ChangeEvent event) {
        Object id = extractAndConvertId(event);
        if (id == null) {
            log.error("Update event has no document ID, cannot update. Event ID: {}", event.getId());
            return;
        }
        
        Document document = buildUpdateDocument(event, id);
        if (document == null) {
            log.warn("Could not build update document, skipping. ID: {}", id);
            return;
        }
        
        var result = destinationCollection.replaceOne(
                Filters.eq(ID_FIELD, id),
                document,
                UPSERT_OPTIONS
        );
        
        log.info("Updated document in {}.{}: id={}, matched={}, modified={}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                id,
                result.getMatchedCount(),
                result.getModifiedCount());
    }
    
    /**
     * Build document for update operation
     */
    private Document buildUpdateDocument(ChangeEvent event, Object id) {
        // If after document is available, use it
        if (event.getAfter() != null && !event.getAfter().isEmpty()) {
            Document document = convertMapToDocument(event.getAfter());
            document.put(ID_FIELD, id);
            return document;
        }
        
        // If after document is not available, fetch full document from source MongoDB
        log.debug("After document not available, fetching full document from source MongoDB: {}", id);
        Document document = fetchFullDocumentFromSource(id);
        
        if (document == null) {
            log.warn("Could not fetch document from source MongoDB for update, skipping. ID: {}", id);
            return null;
        }
        
        // Apply update description if available
        if (event.getUpdateDescription() != null) {
            applyUpdateDescription(document, event.getUpdateDescription());
        }
        
        return document;
    }
    
    /**
     * Fetch full document from source MongoDB
     */
    private Document fetchFullDocumentFromSource(Object id) {
        if (sourceCollection == null) {
            log.warn("Source collection not initialized, cannot fetch document");
            return null;
        }
        
        try {
            Document doc = sourceCollection.find(Filters.eq(ID_FIELD, id)).first();
            if (doc != null) {
                log.debug("Fetched full document from source: {}", id);
            } else {
                log.warn("Document not found in source MongoDB: {}", id);
            }
            return doc;
        } catch (Exception e) {
            log.error("Error fetching document from source MongoDB: {}", id, e);
            return null;
        }
    }
    
    /**
     * Apply update description to document
     */
    private void applyUpdateDescription(Document document, ChangeEvent.UpdateDescription updateDescription) {
        if (updateDescription == null) {
            return;
        }
        
        // Apply updated fields
        if (updateDescription.getUpdatedFields() != null) {
            updateDescription.getUpdatedFields().forEach(document::put);
        }
        
        // Remove removed fields
        if (updateDescription.getRemovedFields() != null) {
            for (String field : updateDescription.getRemovedFields()) {
                document.remove(field);
            }
        }
        
        // Handle truncated arrays
        if (updateDescription.getTruncatedArrays() != null) {
            updateDescription.getTruncatedArrays().forEach((fieldName, length) -> {
                Object value = document.get(fieldName);
                if (value instanceof List && length instanceof Number) {
                    int arrayLength = ((Number) length).intValue();
                    List<?> list = (List<?>) value;
                    if (list.size() > arrayLength) {
                        document.put(fieldName, list.subList(0, arrayLength));
                    }
                }
            });
        }
    }
    
    /**
     * Handle delete operation - delete document from destination
     */
    private void handleDelete(ChangeEvent event) {
        Object id = extractAndConvertId(event);
        if (id == null) {
            log.warn("Delete event has no document ID, skipping");
            return;
        }
        
        destinationCollection.deleteOne(Filters.eq(ID_FIELD, id));
        log.info("Deleted document from {}.{}: {}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                event.getId());
    }
    
    /**
     * Handle read operation (snapshot) - insert document into destination
     */
    private void handleRead(ChangeEvent event) {
        if (event.getAfter() == null || event.getAfter().isEmpty()) {
            log.warn("Read event has no 'after' document, skipping. ID: {}", event.getId());
            return;
        }
        
        Document document = convertMapToDocument(event.getAfter());
        Object id = extractAndConvertId(event);
        
        if (id != null) {
            document.put(ID_FIELD, id);
        }
        
        destinationCollection.replaceOne(
                Filters.eq(ID_FIELD, id != null ? id : convertId(event.getId())),
                document,
                UPSERT_OPTIONS
        );
        
        log.debug("Synced snapshot document to {}.{}: {}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                event.getId());
    }
    
    /**
     * Extract and convert ID from event
     */
    private Object extractAndConvertId(ChangeEvent event) {
        if (event.getId() != null && !event.getId().isEmpty()) {
            return convertId(event.getId());
        }
        
        if (event.getAfter() != null && event.getAfter().containsKey(ID_FIELD)) {
            Object idFromAfter = event.getAfter().get(ID_FIELD);
            if (idFromAfter != null) {
                return convertId(idFromAfter.toString());
            }
        }
        
        return null;
    }
    
    /**
     * Convert Map to MongoDB Document recursively
     * Handles nested structures, dates, and special MongoDB types
     */
    private Document convertMapToDocument(Map<String, Object> map) {
        if (map == null) {
            return new Document();
        }
        
        Document document = new Document();
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            
            document.put(key, convertValue(value, key));
        }
        return document;
    }
    
    /**
     * Convert value to appropriate MongoDB type
     */
    @SuppressWarnings("unchecked")
    private Object convertValue(Object value, String key) {
        if (value == null) {
            return null;
        }
        
        // Handle nested maps
        if (value instanceof Map) {
            Map<String, Object> nestedMap = (Map<String, Object>) value;
            
            // Handle MongoDB date format: { "$date": "2025-06-12T09:30:08.901Z" }
            if (nestedMap.containsKey(DATE_FIELD)) {
                return convertDateValue(nestedMap.get(DATE_FIELD));
            }
            
            // Regular nested map
            return convertMapToDocument(nestedMap);
        }
        
        // Handle lists
        if (value instanceof List) {
            return convertList((List<?>) value);
        }
        
        // Handle _id field - convert string to ObjectId if needed
        if (ID_FIELD.equals(key) && value instanceof String) {
            return convertId((String) value);
        }
        
        // Handle Instant/Date objects
        if (value instanceof Instant) {
            return Date.from((Instant) value);
        }
        
        if (value instanceof Date) {
            return value;
        }
        
        return value;
    }
    
    /**
     * Convert date value from MongoDB date format
     */
    private Date convertDateValue(Object dateValue) {
        if (dateValue instanceof String) {
            try {
                Instant instant = Instant.parse((String) dateValue);
                return Date.from(instant);
            } catch (Exception e) {
                log.warn("Failed to parse date: {}", dateValue, e);
                return null;
            }
        }
        
        if (dateValue instanceof Number) {
            // Handle epoch milliseconds
            return new Date(((Number) dateValue).longValue());
        }
        
        return null;
    }
    
    /**
     * Convert List to List recursively (handling nested structures)
     */
    @SuppressWarnings("unchecked")
    private List<Object> convertList(List<?> list) {
        if (list == null) {
            return null;
        }
        
        List<Object> result = new java.util.ArrayList<>();
        for (Object item : list) {
            if (item instanceof Map) {
                result.add(convertMapToDocument((Map<String, Object>) item));
            } else if (item instanceof List) {
                result.add(convertList((List<?>) item));
            } else {
                result.add(item);
            }
        }
        return result;
    }
    
    /**
     * Convert string ID to ObjectId if it's a valid ObjectId string, otherwise return as-is
     */
    private Object convertId(String id) {
        if (id == null || id.isEmpty()) {
            return null;
        }
        
        try {
            return new ObjectId(id);
        } catch (IllegalArgumentException e) {
            // If not a valid ObjectId string, return as string
            return id;
        }
    }
}
