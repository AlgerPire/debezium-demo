package com.debezium.debezium_demo.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

/**
 * Represents the actual ChangeEvent document stored in MongoDB
 * This matches the structure of documents in pnt_sync_central_db.ChangeEvent
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class ChangeEventDocument {
    
    /**
     * Document ID
     */
    @JsonProperty("_id")
    private String id;
    
    /**
     * Modification date
     */
    @JsonProperty("modificationDate")
    private Instant modificationDate;
    
    /**
     * One sending KO flag
     */
    @JsonProperty("oneSendingKo")
    private Boolean oneSendingKo;
    
    /**
     * Subscription sending statuses
     */
    @JsonProperty("subscriptionSendingStatuses")
    private List<Object> subscriptionSendingStatuses;
    
    /**
     * CRUD operation type: CREATE, UPDATE, DELETE
     */
    @JsonProperty("crudOperation")
    private String crudOperation;
    
    /**
     * Content (e.g., telemedicineId)
     */
    @JsonProperty("content")
    private String content;
    
    /**
     * Topic (e.g., TELEMEDICINE_EVENT_ENDED)
     */
    @JsonProperty("topic")
    private String topic;
    
    /**
     * Communication path
     */
    @JsonProperty("communicationPath")
    private CommunicationPath communicationPath;
    
    /**
     * Class name for deserialization
     */
    @JsonProperty("_class")
    private String className;
    
    /**
     * Communication path structure
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class CommunicationPath {
        /**
         * Source node
         */
        @JsonProperty("sourceNode")
        private Node sourceNode;
        
        /**
         * Destination node
         */
        @JsonProperty("destinationNode")
        private Node destinationNode;
    }
    
    /**
     * Node structure (source or destination)
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Node {
        /**
         * Point of delivery
         */
        @JsonProperty("pointOfDelivery")
        private String pointOfDelivery;
        
        /**
         * Is broadcaster (for destination node)
         */
        @JsonProperty("isBroadcaster")
        private Boolean isBroadcaster;
    }
}


