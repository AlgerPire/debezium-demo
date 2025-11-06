package com.debezium.debezium_demo.service;

import com.debezium.debezium_demo.model.ChangeEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Service for processing MongoDB change events.
 * Acts as a coordinator between Debezium event capture and destination writing.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChangeEventProcessor {
    
    private final DestinationWriterService destinationWriter;
    
    /**
     * Process a change event by writing it to the destination database.
     * 
     * @param event The change event to process
     * @throws IllegalArgumentException if event is null
     * @throws RuntimeException if processing fails
     */
    public void process(ChangeEvent event) {
        if (event == null) {
            log.warn("Received null change event, skipping");
            return;
        }
        
        validateEvent(event);
        
        try {
            log.debug("Processing change event: operation={}, source={}.{}, id={}", 
                    event.getOp(), 
                    getSourceDatabase(event),
                    getSourceCollection(event),
                    event.getId());
            
            destinationWriter.writeChangeEvent(event);
            
            log.debug("Successfully processed change event: id={}, operation={}", 
                    event.getId(), event.getOp());
        } catch (Exception e) {
            log.error("Error processing change event: id={}, operation={}", 
                    event.getId(), event.getOp(), e);
            throw new RuntimeException("Failed to process change event", e);
        }
    }
    
    /**
     * Validate change event before processing
     */
    private void validateEvent(ChangeEvent event) {
        if (event.getOp() == null || event.getOp().isEmpty()) {
            throw new IllegalArgumentException("Change event operation is null or empty");
        }
        
        if (!OperationType.isValid(event.getOp())) {
            log.warn("Invalid operation type in change event: {}", event.getOp());
        }
        
        if (event.getId() == null || event.getId().isEmpty()) {
            log.warn("Change event has no ID: operation={}, source={}.{}", 
                    event.getOp(),
                    getSourceDatabase(event),
                    getSourceCollection(event));
        }
    }
    
    /**
     * Get source database name from event
     */
    private String getSourceDatabase(ChangeEvent event) {
        return event.getSource() != null ? event.getSource().getDb() : "unknown";
    }
    
    /**
     * Get source collection name from event
     */
    private String getSourceCollection(ChangeEvent event) {
        return event.getSource() != null ? event.getSource().getCollection() : "unknown";
    }
}

