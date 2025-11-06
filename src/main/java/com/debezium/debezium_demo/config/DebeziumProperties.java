package com.debezium.debezium_demo.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration properties for Debezium MongoDB connector
 * 
 * All properties are loaded from application.properties with prefix "debezium.mongodb"
 * Default values are only used if properties are not specified in application.properties
 */
@Data
@Configuration
@ConfigurationProperties(prefix = "debezium.mongodb")
public class DebeziumProperties {
    
    /**
     * MongoDB connection string for source database
     * Configured in: debezium.mongodb.connection-string
     */
    private String connectionString;
    
    /**
     * MongoDB database name to monitor (source)
     * Configured in: debezium.mongodb.database
     * Current value: pnt_sync_central_db
     */
    private String database;
    
    /**
     * MongoDB collection names to monitor (comma-separated)
     * Configured in: debezium.mongodb.collections
     * Current value: ChangeEvent
     * If empty, monitors all collections
     */
    private String collections;
    
    /**
     * Connector name
     * Configured in: debezium.mongodb.connector-name
     */
    private String connectorName;
    
    /**
     * Offset storage file path
     * Configured in: debezium.mongodb.offset-storage-file
     */
    private String offsetStorageFile;
    
    /**
     * History storage file path
     * Configured in: debezium.mongodb.history-storage-file
     */
    private String historyStorageFile;
    
    /**
     * Maximum batch size for processing events
     * Configured in: debezium.mongodb.max-batch-size
     */
    private int maxBatchSize;
    
    /**
     * Maximum queue size for buffering events
     * Configured in: debezium.mongodb.max-queue-size
     */
    private int maxQueueSize;
    
    /**
     * Poll interval in milliseconds
     * Configured in: debezium.mongodb.poll-interval-ms
     */
    private long pollIntervalMs;
    
    /**
     * Whether to capture deleted documents
     * Configured in: debezium.mongodb.capture-deleted-documents
     */
    private boolean captureDeletedDocuments;
    
    /**
     * Whether to capture full document on update
     * Configured in: debezium.mongodb.capture-full-document
     */
    private boolean captureFullDocument;
    
    /**
     * Whether to capture full document update description
     * Configured in: debezium.mongodb.capture-full-document-update-description
     */
    private boolean captureFullDocumentUpdateDescription;
    
    /**
     * Destination database configuration
     * Configured with prefix: debezium.mongodb.destination.*
     */
    private Destination destination = new Destination();
    
    /**
     * Destination database configuration
     * Properties loaded from application.properties with prefix "debezium.mongodb.destination"
     */
    @Data
    public static class Destination {
        /**
         * Destination MongoDB connection string
         * Configured in: debezium.mongodb.destination.connection-string
         */
        private String connectionString;
        
        /**
         * Destination database name
         * Configured in: debezium.mongodb.destination.database
         * Current value: test
         */
        private String database;
        
        /**
         * Destination collection name
         * Configured in: debezium.mongodb.destination.collection
         * Current value: ChangeEvent
         */
        private String collection;
    }
}

