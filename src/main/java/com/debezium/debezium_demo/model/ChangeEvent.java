package com.debezium.debezium_demo.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;

/**
 * Represents a MongoDB change event captured by Debezium
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class ChangeEvent {
    
    /**
     * Event metadata
     */
    @JsonProperty("_id")
    private String id;
    
    /**
     * Source information (database, collection, etc.)
     */
    private SourceInfo source;
    
    /**
     * Operation type: c (create), u (update), d (delete), r (read)
     */
    private String op;
    
    /**
     * Timestamp when the change occurred
     */
    private Instant tsMs;
    
    /**
     * Transaction information (if available)
     */
    private TransactionInfo transaction;
    
    /**
     * Document before the change (for updates/deletes)
     */
    private Map<String, Object> before;
    
    /**
     * Document after the change (for creates/updates)
     */
    private Map<String, Object> after;
    
    /**
     * Update description (for update operations)
     */
    private UpdateDescription updateDescription;
    
    /**
     * Source information about the MongoDB change
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class SourceInfo {
        private String version;
        private String connector;
        private String name;
        private String db;
        private String rs;
        private String collection;
        private Boolean snapshot;
        private String tsMs;
        private Integer ord;
        private String lsid;
        private Long txnNumber;
    }
    
    /**
     * Transaction information
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class TransactionInfo {
        private String id;
        private Long totalOrder;
        private Long dataCollectionOrder;
    }
    
    /**
     * Update description for update operations
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class UpdateDescription {
        private Map<String, Object> updatedFields;
        private String[] removedFields;
        private Map<String, Object> truncatedArrays;
    }
}


