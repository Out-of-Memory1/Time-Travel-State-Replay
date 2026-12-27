package com.timetravel.replay.persistence.audit;

/**
 * Audit log entry classification matching {@code audit_log.entry_kind}
 * ({@code ENUM('DO','UNDO','REDO') NOT NULL}) in {@code V1__audit_log.sql}
 * (WBS 3.1, 3.5).
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains aligned with canonical Jackson serialization conventions.
 */
public enum EntryKind {
    DO,
    UNDO,
    REDO;

    /**
     * Returns {@code true} when entries of this kind compensate or replay an
     * earlier log entry and therefore require a positive {@code ref_log_id}
     * ({@link #UNDO} and {@link #REDO}).
     */
    public boolean requiresRefLogId() {
        return this != DO;
    }

    /**
     * Resolves a database {@code ENUM('DO','UNDO','REDO')} value to its
     * {@link EntryKind} constant.
     *
     * @param value database string value
     * @return matching {@link EntryKind}
     * @throws IllegalArgumentException if {@code value} is null, blank, or unknown
     */
    public static EntryKind fromDatabaseValue(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("entry_kind must not be null or blank");
        }
        return switch (value) {
            case "DO" -> DO;
            case "UNDO" -> UNDO;
            case "REDO" -> REDO;
            default -> throw new IllegalArgumentException("Unknown audit_log entry_kind: " + value);
        };
    }
}
