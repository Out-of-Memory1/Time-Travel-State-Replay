package com.timetravel.replay.engine;

/**
 * Strategy invoked on the single writer thread during explicit rehydration to rebuild
 * authoritative {@link RehydratedState} from durable storage (WBS 5.3).
 *
 * <p>Allows {@link CommandManager} to use full {@code audit_log} replay by default in
 * WBS 5.3 and plug in snapshot-plus-tail rehydration in Module 6.1 without changing
 * the dirty-state gate contract.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
@FunctionalInterface
public interface RehydrationSource {

    /**
     * Loads and returns the authoritative {@link RehydratedState} from durable storage.
     *
     * @return non-null reconstructed state and committed {@code log_id}
     * @throws Exception if loading or verifying durable state fails
     */
    RehydratedState load() throws Exception;
}
