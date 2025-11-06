package com.debezium.debezium_demo.service;

import com.debezium.debezium_demo.config.DebeziumProperties;
import com.debezium.debezium_demo.model.ChangeEvent;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOptions;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.Map;

/**
 * Service for writing change events to the destination MongoDB database
 */
@Slf4j
@Service
public class DestinationWriterService {
    
    private final DebeziumProperties debeziumProperties;
    private MongoClient mongoClient;
    private MongoClient sourceMongoClient;
    private MongoDatabase destinationDatabase;
    private MongoCollection<Document> destinationCollection;
    private MongoDatabase sourceDatabase;
    private MongoCollection<Document> sourceCollection;
    
    public DestinationWriterService(DebeziumProperties debeziumProperties) {
        this.debeziumProperties = debeziumProperties;
    }
    
    @PostConstruct
    public void init() {
        try {
            DebeziumProperties.Destination destination = debeziumProperties.getDestination();
            String connectionString = destination.getConnectionString();
            
            log.info("Connecting to destination MongoDB: {} -> {}.{}", 
                    connectionString, 
                    destination.getDatabase(), 
                    destination.getCollection());
            
            mongoClient = MongoClients.create(connectionString);
            destinationDatabase = mongoClient.getDatabase(destination.getDatabase());
            destinationCollection = destinationDatabase.getCollection(destination.getCollection());
            
            // Also connect to source MongoDB for fetching full documents when needed
            String sourceConnectionString = debeziumProperties.getConnectionString();
            sourceMongoClient = MongoClients.create(sourceConnectionString);
            sourceDatabase = sourceMongoClient.getDatabase(debeziumProperties.getDatabase());
            sourceCollection = sourceDatabase.getCollection(
                    debeziumProperties.getCollections().split(",")[0].trim());
            
            log.info("Connected to destination MongoDB successfully");
            log.info("Connected to source MongoDB for fetching full documents: {}.{}", 
                    debeziumProperties.getDatabase(), 
                    sourceCollection.getNamespace().getCollectionName());
        } catch (Exception e) {
            log.error("Failed to connect to MongoDB", e);
            throw new RuntimeException("Failed to initialize destination writer", e);
        }
    }
    
    @PreDestroy
    public void cleanup() {
        if (sourceMongoClient != null) {
            try {
                sourceMongoClient.close();
                log.info("Closed source MongoDB connection");
            } catch (Exception e) {
                log.error("Error closing source MongoDB connection", e);
            }
        }
        if (mongoClient != null) {
            try {
                mongoClient.close();
                log.info("Closed destination MongoDB connection");
            } catch (Exception e) {
                log.error("Error closing MongoDB connection", e);
            }
        }
    }
    
    /**
     * Write change event to destination database
     */
    public void writeChangeEvent(ChangeEvent event) {
        if (destinationCollection == null) {
            log.error("Destination collection not initialized");
            return;
        }
        
        try {
            switch (event.getOp()) {
                case "c" -> handleCreate(event);
                case "u" -> handleUpdate(event);
                case "d" -> handleDelete(event);
                case "r" -> handleRead(event);
                default -> log.warn("Unknown operation type: {}", event.getOp());
            }
        } catch (Exception e) {
            log.error("Error writing change event to destination: {}", event.getId(), e);
            throw new RuntimeException("Failed to write change event", e);
        }
    }
    
    /**
     * Handle create operation - insert document into destination
     */
    private void handleCreate(ChangeEvent event) {
        if (event.getAfter() == null) {
            log.warn("Create event has no 'after' document, skipping");
            return;
        }
        
        Document document = convertMapToDocument(event.getAfter());
        // Ensure _id is preserved - use upsert to handle duplicates
        if (event.getId() != null) {
            document.put("_id", convertId(event.getId()));
        }
        
        // Use replaceOne with upsert to handle potential duplicates
        ReplaceOptions options = new ReplaceOptions().upsert(true);
        destinationCollection.replaceOne(
                Filters.eq("_id", convertId(event.getId())),
                document,
                options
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
        // Extract ID - try from event ID first, then from after document
        Object id = null;
        if (event.getId() != null && !event.getId().isEmpty()) {
            id = convertId(event.getId());
        } else if (event.getAfter() != null && event.getAfter().containsKey("_id")) {
            Object idFromAfter = event.getAfter().get("_id");
            if (idFromAfter != null) {
                id = convertId(idFromAfter.toString());
            }
        }
        
        if (id == null) {
            log.error("Update event has no document ID, cannot update. Event: {}", event);
            return;
        }
        
        Document document;
        
        // If after document is available, use it
        if (event.getAfter() != null && !event.getAfter().isEmpty()) {
            document = convertMapToDocument(event.getAfter());
            document.put("_id", id);
        } else {
            // If after document is not available, fetch full document from source MongoDB
            log.debug("After document not available, fetching full document from source MongoDB: {}", id);
            document = fetchFullDocumentFromSource(id);
            
            if (document == null) {
                log.warn("Could not fetch document from source MongoDB for update, skipping. ID: {}", id);
                return;
            }
            
            // Apply update description if available
            if (event.getUpdateDescription() != null) {
                applyUpdateDescription(document, event.getUpdateDescription());
            }
        }
        
        ReplaceOptions options = new ReplaceOptions().upsert(true);
        var result = destinationCollection.replaceOne(
                Filters.eq("_id", id),
                document,
                options
        );
        
        log.info("Updated document in {}.{}: id={}, matched={}, modified={}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                id,
                result.getMatchedCount(),
                result.getModifiedCount());
    }
    
    /**
     * Fetch full document from source MongoDB
     */
    private Document fetchFullDocumentFromSource(Object id) {
        try {
            if (sourceCollection == null) {
                log.warn("Source collection not initialized, cannot fetch document");
                return null;
            }
            
            Document doc = sourceCollection.find(Filters.eq("_id", id)).first();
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
            for (java.util.Map.Entry<String, Object> entry : updateDescription.getUpdatedFields().entrySet()) {
                document.put(entry.getKey(), entry.getValue());
            }
        }
        
        // Remove removed fields
        if (updateDescription.getRemovedFields() != null) {
            for (String field : updateDescription.getRemovedFields()) {
                document.remove(field);
            }
        }
        
        // Handle truncated arrays (if needed)
        if (updateDescription.getTruncatedArrays() != null) {
            for (java.util.Map.Entry<String, Object> entry : updateDescription.getTruncatedArrays().entrySet()) {
                // Truncate array to specified length
                Object value = document.get(entry.getKey());
                if (value instanceof java.util.List && entry.getValue() instanceof Number) {
                    int length = ((Number) entry.getValue()).intValue();
                    java.util.List<?> list = (java.util.List<?>) value;
                    if (list.size() > length) {
                        document.put(entry.getKey(), list.subList(0, length));
                    }
                }
            }
        }
    }
    
    /**
     * Handle delete operation - delete document from destination
     */
    private void handleDelete(ChangeEvent event) {
        if (event.getId() == null) {
            log.warn("Delete event has no document ID, skipping");
            return;
        }
        
        Object id = convertId(event.getId());
        destinationCollection.deleteOne(Filters.eq("_id", id));
        log.info("Deleted document from {}.{}: {}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                event.getId());
    }
    
    /**
     * Handle read operation (snapshot) - insert document into destination
     */
    private void handleRead(ChangeEvent event) {
        if (event.getAfter() == null) {
            log.warn("Read event has no 'after' document, skipping");
            return;
        }
        
        Document document = convertMapToDocument(event.getAfter());
        // Ensure _id is preserved
        Object id = convertId(event.getId());
        if (id != null) {
            document.put("_id", id);
        }
        
        ReplaceOptions options = new ReplaceOptions().upsert(true);
        destinationCollection.replaceOne(
                Filters.eq("_id", id),
                document,
                options
        );
        
        log.debug("Synced snapshot document to {}.{}: {}", 
                debeziumProperties.getDestination().getDatabase(),
                debeziumProperties.getDestination().getCollection(),
                event.getId());
    }
    
    /**
     * Convert Map to MongoDB Document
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
            
            // Handle nested maps
            if (value instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> nestedMap = (Map<String, Object>) value;
                
                // Handle MongoDB date format: { "$date": "2025-06-12T09:30:08.901Z" }
                if (nestedMap.containsKey("$date")) {
                    Object dateValue = nestedMap.get("$date");
                    if (dateValue instanceof String) {
                        try {
                            java.time.Instant instant = java.time.Instant.parse((String) dateValue);
                            document.put(key, java.util.Date.from(instant));
                        } catch (Exception e) {
                            log.warn("Failed to parse date: {}", dateValue, e);
                            document.put(key, value);
                        }
                    } else if (dateValue instanceof Number) {
                        // Handle epoch milliseconds
                        document.put(key, new java.util.Date(((Number) dateValue).longValue()));
                    } else {
                        document.put(key, value);
                    }
                } else {
                    // Regular nested map
                    document.put(key, convertMapToDocument(nestedMap));
                }
            } 
            // Handle lists
            else if (value instanceof java.util.List) {
                document.put(key, convertList((java.util.List<?>) value));
            }
            // Handle _id field - convert string to ObjectId if needed
            else if ("_id".equals(key) && value instanceof String) {
                try {
                    // Try to convert string to ObjectId
                    org.bson.types.ObjectId objectId = new org.bson.types.ObjectId((String) value);
                    document.put(key, objectId);
                } catch (IllegalArgumentException e) {
                    // If not a valid ObjectId string, keep as string
                    document.put(key, value);
                }
            }
            // Handle Instant/Date objects
            else if (value instanceof java.time.Instant) {
                document.put(key, java.util.Date.from((java.time.Instant) value));
            }
            else {
                document.put(key, value);
            }
        }
        return document;
    }
    
    /**
     * Convert List to List (handling nested structures)
     */
    private java.util.List<Object> convertList(java.util.List<?> list) {
        if (list == null) {
            return null;
        }
        java.util.List<Object> result = new java.util.ArrayList<>();
        for (Object item : list) {
            if (item instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> map = (Map<String, Object>) item;
                result.add(convertMapToDocument(map));
            } else if (item instanceof java.util.List) {
                result.add(convertList((java.util.List<?>) item));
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
        if (id == null) {
            return null;
        }
        try {
            // Try to convert string to ObjectId
            return new org.bson.types.ObjectId(id);
        } catch (IllegalArgumentException e) {
            // If not a valid ObjectId string, return as string
            return id;
        }
    }
}

