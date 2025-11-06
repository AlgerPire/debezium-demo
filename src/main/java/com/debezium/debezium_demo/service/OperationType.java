package com.debezium.debezium_demo.service;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * Enum representing MongoDB change event operation types
 */
@Getter
@RequiredArgsConstructor
public enum OperationType {
    CREATE("c", "create"),
    UPDATE("u", "update"),
    DELETE("d", "delete"),
    READ("r", "read");
    
    private final String code;
    private final String description;
    
    /**
     * Get operation type from code
     * 
     * @param code Operation code (c, u, d, r)
     * @return OperationType or null if not found
     */
    public static OperationType fromCode(String code) {
        if (code == null) {
            return null;
        }
        for (OperationType type : values()) {
            if (type.code.equals(code)) {
                return type;
            }
        }
        return null;
    }
    
    /**
     * Check if the given code is a valid operation type
     * 
     * @param code Operation code to check
     * @return true if valid, false otherwise
     */
    public static boolean isValid(String code) {
        return fromCode(code) != null;
    }
}

