package com.timetravel.replay.command;

import com.timetravel.replay.domain.state.EngineState;

import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.ShardingKey;
import java.sql.Statement;
import java.sql.Struct;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.Executor;

/**
 * Immutable transaction-scoped execution context passed to {@link Command#execute(TxContext)}
 * during command validation and event emission (WBS 4.1).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Caller-owned open JDBC {@link Connection}:</strong> construction
 *         requires a non-null, currently open {@link Connection}
 *         ({@code !connection.isClosed()}) and wraps it in a lifecycle-guarded view
 *         that permits SQL query and statement preparation (such as
 *         {@code SELECT ... FOR UPDATE} or DAO read helpers) while rejecting
 *         transaction-boundary, session-closing, session-mutating, and unwrapping calls
 *         ({@code close}, {@code abort}, {@code commit}, {@code rollback},
 *         {@code setAutoCommit}, {@code setReadOnly}, {@code setTransactionIsolation},
 *         {@code setSavepoint}, {@code releaseSavepoint}, {@code unwrap}, etc.) with
 *         {@link UnsupportedOperationException}.</li>
 *     <li><strong>Immutable pre-command state view:</strong> {@link #state()} exposes the
 *         current committed {@link EngineState} snapshot without permitting in-memory
 *         mutation prior to database commit.</li>
 *     <li><strong>Canonical accessor convention:</strong> declares no {@code get*} or
 *         {@code is*} helper methods.</li>
 * </ul>
 *
 * @param connection lifecycle-guarded view of the caller's open JDBC connection
 * @param state      immutable pre-command {@link EngineState} snapshot
 */
public record TxContext(Connection connection, EngineState state) {

    /**
     * Validates that {@code connection} and {@code state} are non-null, verifies that
     * {@code connection} is open, and wraps {@code connection} in a transaction-scoped
     * guard that blocks {@code commit}, {@code rollback}, {@code close}, and session
     * reconfiguration from within commands.
     *
     * @throws NullPointerException     if {@code connection} or {@code state} is {@code null}
     * @throws IllegalArgumentException if {@code connection.isClosed()} is {@code true}
     * @throws IllegalStateException    if verifying {@code connection.isClosed()} fails with {@link SQLException}
     */
    public TxContext {
        Objects.requireNonNull(connection, "connection must not be null");
        Objects.requireNonNull(state, "state must not be null");
        verifyConnectionOpen(connection);
        connection = connection instanceof GuardedConnection
                ? connection
                : new GuardedConnection(connection);
    }

    /**
     * Creates a {@link TxContext} for {@code connection} with {@link EngineState#empty()}.
     *
     * @param connection caller-owned open JDBC connection
     * @throws NullPointerException     if {@code connection} is {@code null}
     * @throws IllegalArgumentException if {@code connection.isClosed()} is {@code true}
     * @throws IllegalStateException    if verifying {@code connection.isClosed()} fails with {@link SQLException}
     */
    public TxContext(Connection connection) {
        this(connection, EngineState.empty());
    }

    /**
     * Creates a {@link TxContext} for {@code connection} with {@link EngineState#empty()}.
     *
     * @param connection caller-owned open JDBC connection
     * @return immutable {@link TxContext}
     */
    public static TxContext of(Connection connection) {
        return new TxContext(connection, EngineState.empty());
    }

    /**
     * Creates a {@link TxContext} for {@code connection} and {@code state}.
     *
     * @param connection caller-owned open JDBC connection
     * @param state      current committed {@link EngineState}
     * @return immutable {@link TxContext}
     */
    public static TxContext of(Connection connection, EngineState state) {
        return new TxContext(connection, state);
    }

    private static void verifyConnectionOpen(Connection connection) {
        boolean closed;
        try {
            closed = connection.isClosed();
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to verify JDBC Connection open state for TxContext",
                    e
            );
        }
        if (closed) {
            throw new IllegalArgumentException(
                    "TxContext requires an open JDBC Connection, but connection.isClosed() returned true"
            );
        }
    }

    /**
     * Delegates SQL query, statement-creation, and read-only metadata operations to the
     * caller's open {@link Connection} while forbidding transaction-boundary and session
     * lifecycle mutations inside {@link Command#execute(TxContext)}.
     */
    private static final class GuardedConnection implements Connection {

        private final Connection delegate;

        private GuardedConnection(Connection delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        }

        private static UnsupportedOperationException forbidden(String operation) {
            return new UnsupportedOperationException(
                    "TxContext connection lifecycle and transaction boundaries are caller-managed; "
                            + "commands must not invoke Connection." + operation + "(...)"
            );
        }

        @Override
        public Statement createStatement() throws SQLException {
            return delegate.createStatement();
        }

        @Override
        public PreparedStatement prepareStatement(String sql) throws SQLException {
            return delegate.prepareStatement(sql);
        }

        @Override
        public CallableStatement prepareCall(String sql) throws SQLException {
            return delegate.prepareCall(sql);
        }

        @Override
        public String nativeSQL(String sql) throws SQLException {
            return delegate.nativeSQL(sql);
        }

        @Override
        public void setAutoCommit(boolean autoCommit) {
            throw forbidden("setAutoCommit");
        }

        @Override
        public boolean getAutoCommit() throws SQLException {
            return delegate.getAutoCommit();
        }

        @Override
        public void commit() {
            throw forbidden("commit");
        }

        @Override
        public void rollback() {
            throw forbidden("rollback");
        }

        @Override
        public void close() {
            throw forbidden("close");
        }

        @Override
        public boolean isClosed() throws SQLException {
            return delegate.isClosed();
        }

        @Override
        public DatabaseMetaData getMetaData() throws SQLException {
            return delegate.getMetaData();
        }

        @Override
        public void setReadOnly(boolean readOnly) {
            throw forbidden("setReadOnly");
        }

        @Override
        public boolean isReadOnly() throws SQLException {
            return delegate.isReadOnly();
        }

        @Override
        public void setCatalog(String catalog) {
            throw forbidden("setCatalog");
        }

        @Override
        public String getCatalog() throws SQLException {
            return delegate.getCatalog();
        }

        @Override
        public void setTransactionIsolation(int level) {
            throw forbidden("setTransactionIsolation");
        }

        @Override
        public int getTransactionIsolation() throws SQLException {
            return delegate.getTransactionIsolation();
        }

        @Override
        public SQLWarning getWarnings() throws SQLException {
            return delegate.getWarnings();
        }

        @Override
        public void clearWarnings() throws SQLException {
            delegate.clearWarnings();
        }

        @Override
        public Statement createStatement(int resultSetType, int resultSetConcurrency) throws SQLException {
            return delegate.createStatement(resultSetType, resultSetConcurrency);
        }

        @Override
        public PreparedStatement prepareStatement(
                String sql,
                int resultSetType,
                int resultSetConcurrency
        ) throws SQLException {
            return delegate.prepareStatement(sql, resultSetType, resultSetConcurrency);
        }

        @Override
        public CallableStatement prepareCall(
                String sql,
                int resultSetType,
                int resultSetConcurrency
        ) throws SQLException {
            return delegate.prepareCall(sql, resultSetType, resultSetConcurrency);
        }

        @Override
        public Map<String, Class<?>> getTypeMap() throws SQLException {
            return delegate.getTypeMap();
        }

        @Override
        public void setTypeMap(Map<String, Class<?>> map) {
            throw forbidden("setTypeMap");
        }

        @Override
        public void setHoldability(int holdability) {
            throw forbidden("setHoldability");
        }

        @Override
        public int getHoldability() throws SQLException {
            return delegate.getHoldability();
        }

        @Override
        public Savepoint setSavepoint() {
            throw forbidden("setSavepoint");
        }

        @Override
        public Savepoint setSavepoint(String name) {
            throw forbidden("setSavepoint");
        }

        @Override
        public void rollback(Savepoint savepoint) {
            throw forbidden("rollback");
        }

        @Override
        public void releaseSavepoint(Savepoint savepoint) {
            throw forbidden("releaseSavepoint");
        }

        @Override
        public Statement createStatement(
                int resultSetType,
                int resultSetConcurrency,
                int resultSetHoldability
        ) throws SQLException {
            return delegate.createStatement(resultSetType, resultSetConcurrency, resultSetHoldability);
        }

        @Override
        public PreparedStatement prepareStatement(
                String sql,
                int resultSetType,
                int resultSetConcurrency,
                int resultSetHoldability
        ) throws SQLException {
            return delegate.prepareStatement(sql, resultSetType, resultSetConcurrency, resultSetHoldability);
        }

        @Override
        public CallableStatement prepareCall(
                String sql,
                int resultSetType,
                int resultSetConcurrency,
                int resultSetHoldability
        ) throws SQLException {
            return delegate.prepareCall(sql, resultSetType, resultSetConcurrency, resultSetHoldability);
        }

        @Override
        public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
            return delegate.prepareStatement(sql, autoGeneratedKeys);
        }

        @Override
        public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
            return delegate.prepareStatement(sql, columnIndexes);
        }

        @Override
        public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
            return delegate.prepareStatement(sql, columnNames);
        }

        @Override
        public Clob createClob() throws SQLException {
            return delegate.createClob();
        }

        @Override
        public Blob createBlob() throws SQLException {
            return delegate.createBlob();
        }

        @Override
        public NClob createNClob() throws SQLException {
            return delegate.createNClob();
        }

        @Override
        public SQLXML createSQLXML() throws SQLException {
            return delegate.createSQLXML();
        }

        @Override
        public boolean isValid(int timeout) throws SQLException {
            return delegate.isValid(timeout);
        }

        @Override
        public void setClientInfo(String name, String value) throws SQLClientInfoException {
            throw forbidden("setClientInfo");
        }

        @Override
        public void setClientInfo(Properties properties) throws SQLClientInfoException {
            throw forbidden("setClientInfo");
        }

        @Override
        public String getClientInfo(String name) throws SQLException {
            return delegate.getClientInfo(name);
        }

        @Override
        public Properties getClientInfo() throws SQLException {
            return delegate.getClientInfo();
        }

        @Override
        public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
            return delegate.createArrayOf(typeName, elements);
        }

        @Override
        public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
            return delegate.createStruct(typeName, attributes);
        }

        @Override
        public void setSchema(String schema) {
            throw forbidden("setSchema");
        }

        @Override
        public String getSchema() throws SQLException {
            return delegate.getSchema();
        }

        @Override
        public void abort(Executor executor) {
            throw forbidden("abort");
        }

        @Override
        public void setNetworkTimeout(Executor executor, int milliseconds) {
            throw forbidden("setNetworkTimeout");
        }

        @Override
        public int getNetworkTimeout() throws SQLException {
            return delegate.getNetworkTimeout();
        }

        @Override
        public void beginRequest() {
            throw forbidden("beginRequest");
        }

        @Override
        public void endRequest() {
            throw forbidden("endRequest");
        }

        @Override
        public boolean setShardingKeyIfValid(
                ShardingKey shardingKey,
                ShardingKey superShardingKey,
                int timeout
        ) {
            throw forbidden("setShardingKeyIfValid");
        }

        @Override
        public boolean setShardingKeyIfValid(ShardingKey shardingKey, int timeout) {
            throw forbidden("setShardingKeyIfValid");
        }

        @Override
        public void setShardingKey(ShardingKey shardingKey, ShardingKey superShardingKey) {
            throw forbidden("setShardingKey");
        }

        @Override
        public void setShardingKey(ShardingKey shardingKey) {
            throw forbidden("setShardingKey");
        }

        @Override
        public <T> T unwrap(Class<T> iface) {
            Objects.requireNonNull(iface, "iface must not be null");
            throw forbidden("unwrap");
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) {
            Objects.requireNonNull(iface, "iface must not be null");
            return false;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof GuardedConnection other)) {
                return false;
            }
            return delegate.equals(other.delegate);
        }

        @Override
        public int hashCode() {
            return delegate.hashCode();
        }

        @Override
        public String toString() {
            return "TxContext.GuardedConnection[" + delegate + "]";
        }
    }
}
