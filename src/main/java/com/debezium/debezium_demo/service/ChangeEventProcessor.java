package com.debezium.debezium_demo.service;

import com.debezium.debezium_demo.model.ChangeEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Service for processing MongoDB change events
 * Processes changes from source and writes to destination
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChangeEventProcessor {
    
    private final DestinationWriterService destinationWriter;
    
    /**
     * Process a change event
     * 
     * @param event The change event to process
     */
    public void process(ChangeEvent event) {
        log.info("Processing change event: operation={}, source={}.{}, id={}", 
                event.getOp(), 
                event.getSource() != null ? event.getSource().getDb() : "unknown",
                event.getSource() != null ? event.getSource().getCollection() : "unknown",
                event.getId());
        
        try {
            // Write change event to destination database
            destinationWriter.writeChangeEvent(event);
            
            // Log the operation details
            switch (event.getOp()) {
                case "c" -> logCreate(event);
                case "u" -> logUpdate(event);
                case "d" -> logDelete(event);
                case "r" -> logRead(event);
                default -> log.warn("Unknown operation type: {}", event.getOp());
            }
        } catch (Exception e) {
            log.error("Error processing change event: {}", event.getId(), e);
            throw new RuntimeException("Failed to process change event", e);
        }
    }
    
    /**
     * Log create operation
     */
    private void logCreate(ChangeEvent event) {
        log.info("Document created in source {}.{} and written to destination: id={}", 
                event.getSource().getDb(),
                event.getSource().getCollection(),
                event.getId());
        
        // Log document details if available
        if (event.getAfter() != null) {
            Object topic = event.getAfter().get("topic");
            Object crudOp = event.getAfter().get("crudOperation");
            Object content = event.getAfter().get("content");
            log.debug("Document details: topic={}, crudOperation={}, content={}", 
                    topic, crudOp, content);
        }
    }
    
    /**
     * Log update operation
     */
    private void logUpdate(ChangeEvent event) {
        log.info("Document updated in source {}.{} and synced to destination: {}", 
                event.getSource().getDb(),
                event.getSource().getCollection(),
                event.getId());
        
        if (event.getUpdateDescription() != null) {
            log.debug("Updated fields: {}", event.getUpdateDescription().getUpdatedFields());
            if (event.getUpdateDescription().getRemovedFields() != null) {
                log.debug("Removed fields: {}", (Object[]) event.getUpdateDescription().getRemovedFields());
            }
        }
    }
    
    /**
     * Log delete operation
     */
    private void logDelete(ChangeEvent event) {
        log.info("Document deleted in source {}.{} and removed from destination: {}", 
                event.getSource().getDb(),
                event.getSource().getCollection(),
                event.getId());
    }
    
    /**
     * Log read operation (snapshot)
     */
    private void logRead(ChangeEvent event) {
        log.debug("Document read (snapshot) from source {}.{} and synced to destination: {}", 
                event.getSource().getDb(),
                event.getSource().getCollection(),
                event.getId());
    }
}

