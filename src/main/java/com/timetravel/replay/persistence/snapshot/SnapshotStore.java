package com.timetravel.replay.persistence.snapshot;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import com.timetravel.replay.serialization.StateHasher;

import javax.sql.DataSource;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.GZIPOutputStream;
import java.util.zip.Inflater;

/**
 * Persistence store for the {@code snapshots} table with gzip {@code LONGBLOB}
 * compression and SHA-256 {@code state_hash} verification on load (WBS 3.2, 3.6).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Genesis sentinel {@code 0}:</strong> {@code last_log_id = 0} is supported
 *         with no foreign key to {@code audit_log}, representing the empty/genesis baseline
 *         before {@code log_id = 1}.</li>
 *     <li><strong>Least-privilege SQL discipline:</strong> executes only {@code INSERT},
 *         {@code UPDATE} (via {@code ON DUPLICATE KEY UPDATE}), and {@code SELECT} statements
 *         (never {@code DELETE} or {@code REPLACE INTO}), complying with the split app and
 *         maintenance grants in {@code mysql_grants.sql}.</li>
 *     <li><strong>Caller-owned write transactions:</strong> {@link #save(Connection, NewSnapshot)}
 *         never commits, rolls back, or closes the caller-supplied {@link Connection}.</li>
 *     <li><strong>Canonical gzip + SHA-256 integrity:</strong> canonical state JSON produced
 *         via {@link StateHasher#canonicalJson(EngineState)} is gzip-compressed into
 *         {@code state_blob} alongside its 32-byte SHA-256 {@code state_hash}; loads enforce
 *         strict RFC 1952 gzip framing, bounded decompression (anti-zip-bomb), constant-time
 *         SHA-256 verification, canonical state round-trip parity, and strict JSON array
 *         validation for {@code undo_stack} and {@code redo_stack}, throwing
 *         {@link CorruptSnapshotException} on any mismatch or corruption.</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains aligned with project conventions.
 */
public final class SnapshotStore {

    /**
     * Reserved {@code last_log_id} sentinel representing the genesis/empty state
     * before {@code audit_log.log_id = 1} (WBS 3.2).
     */
    public static final long GENESIS_LAST_LOG_ID = 0L;

    /**
     * Current persisted {@code snapshots.format_version} ({@code SMALLINT}).
     */
    public static final int CURRENT_FORMAT_VERSION = 1;

    /**
     * Exact byte length of {@code snapshots.state_hash} ({@code BINARY(32)}).
     */
    public static final int SHA256_BINARY_LENGTH = 32;

    /**
     * Maximum UTF-8 byte length of MySQL {@code TEXT} columns ({@code undo_stack}, {@code redo_stack}).
     */
    public static final int MAX_STACK_TEXT_BYTES = 65_535;

    /**
     * Default upper bound (64 MiB) on decompressed {@code state_blob} UTF-8 bytes
     * enforced during load to prevent unbounded memory expansion on corrupt or malicious blobs.
     */
    public static final int DEFAULT_MAX_DECOMPRESSED_BYTES = 64 * 1024 * 1024;

    private static final String SHA_256 = "SHA-256";
    private static final TimeZone UTC_TIME_ZONE = TimeZone.getTimeZone(ZoneOffset.UTC);

    private static final int GZIP_ID1 = 0x1F;
    private static final int GZIP_ID2 = 0x8B;
    private static final int GZIP_CM_DEFLATE = 8;
    private static final int GZIP_HEADER_FIXED_BYTES = 10;
    private static final int GZIP_TRAILER_BYTES = 8;
    private static final int GZIP_MIN_MEMBER_BYTES = GZIP_HEADER_FIXED_BYTES + GZIP_TRAILER_BYTES;
    private static final int GZIP_FLG_FHCRC = 0x02;
    private static final int GZIP_FLG_FEXTRA = 0x04;
    private static final int GZIP_FLG_FNAME = 0x08;
    private static final int GZIP_FLG_FCOMMENT = 0x10;
    private static final int GZIP_FLG_RESERVED_MASK = 0xE0;
    private static final int INFLATE_CHUNK_BYTES = 8_192;

    private static final ObjectReader STRICT_STATE_READER = CanonicalObjectMapper.get()
            .readerFor(EngineState.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private static final ObjectReader STRICT_TREE_READER = CanonicalObjectMapper.get()
            .reader()
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private static final String SELECT_COLUMNS =
            "snapshot_id, last_log_id, format_version, state_blob, state_hash, "
                    + "undo_stack, redo_stack, created_at";

    private static final String UPSERT_SQL =
            "INSERT INTO snapshots ("
                    + "last_log_id, format_version, state_blob, state_hash, "
                    + "undo_stack, redo_stack, created_at"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?) AS incoming "
                    + "ON DUPLICATE KEY UPDATE "
                    + "snapshot_id = LAST_INSERT_ID(snapshots.snapshot_id), "
                    + "format_version = incoming.format_version, "
                    + "state_blob = incoming.state_blob, "
                    + "state_hash = incoming.state_hash, "
                    + "undo_stack = incoming.undo_stack, "
                    + "redo_stack = incoming.redo_stack, "
                    + "created_at = incoming.created_at";

    private static final String SELECT_SNAPSHOT_ID_BY_LAST_LOG_ID_SQL =
            "SELECT snapshot_id FROM snapshots WHERE last_log_id = ?";

    private static final String LATEST_AT_OR_BEFORE_SQL =
            "SELECT " + SELECT_COLUMNS
                    + " FROM snapshots WHERE last_log_id <= ? ORDER BY last_log_id DESC LIMIT 1";

    private static final String FIND_BY_LAST_LOG_ID_SQL =
            "SELECT " + SELECT_COLUMNS + " FROM snapshots WHERE last_log_id = ?";

    private static final int COL_SNAPSHOT_ID = 1;
    private static final int COL_LAST_LOG_ID = 2;
    private static final int COL_FORMAT_VERSION = 3;
    private static final int COL_STATE_BLOB = 4;
    private static final int COL_STATE_HASH = 5;
    private static final int COL_UNDO_STACK = 6;
    private static final int COL_REDO_STACK = 7;
    private static final int COL_CREATED_AT = 8;

    private final DataSource dataSource;
    private final int maxDecompressedBytes;

    /**
     * Creates a {@link SnapshotStore} backed by {@code dataSource} with
     * {@link #DEFAULT_MAX_DECOMPRESSED_BYTES}.
     *
     * @throws NullPointerException if {@code dataSource} is {@code null}
     */
    public SnapshotStore(DataSource dataSource) {
        this(dataSource, DEFAULT_MAX_DECOMPRESSED_BYTES);
    }

    /**
     * Creates a {@link SnapshotStore} backed by {@code dataSource} with an explicit
     * positive upper bound on decompressed {@code state_blob} size in bytes.
     *
     * @throws NullPointerException     if {@code dataSource} is {@code null}
     * @throws IllegalArgumentException if {@code maxDecompressedBytes <= 0}
     */
    public SnapshotStore(DataSource dataSource, int maxDecompressedBytes) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        if (maxDecompressedBytes <= 0) {
            throw new IllegalArgumentException(
                    "maxDecompressedBytes must be > 0, got: " + maxDecompressedBytes
            );
        }
        this.maxDecompressedBytes = maxDecompressedBytes;
    }

    /**
     * Returns the configured upper bound in bytes on decompressed {@code state_blob} payloads.
     */
    public int maxDecompressedBytes() {
        return maxDecompressedBytes;
    }

    /**
     * Persists {@code snapshot} into {@code snapshots} on the caller-supplied
     * {@link Connection} and returns its {@code snapshot_id} (WBS 3.6).
     *
     * <p>The supplied {@link Connection} is never committed, rolled back, or closed
     * by this method. If a snapshot row already exists for {@code snapshot.lastLogId()},
     * it is updated in place via {@code ON DUPLICATE KEY UPDATE} using only
     * {@code INSERT} and {@code UPDATE} privileges (never {@code DELETE}).
     *
     * @param conn     caller-managed JDBC connection
     * @param snapshot immutable snapshot specification to persist
     * @return generated (or existing upserted) {@code snapshot_id} ({@code >= 1})
     * @throws NullPointerException     if {@code conn} or {@code snapshot} is {@code null}
     * @throws IllegalArgumentException if {@code snapshot.formatVersion()} is unsupported or
     *                                  serialized state/stacks exceed configured bounds
     * @throws SQLException             if a database error occurs
     */
    public long save(Connection conn, NewSnapshot snapshot) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        Objects.requireNonNull(snapshot, "snapshot must not be null");

        if (snapshot.formatVersion() != CURRENT_FORMAT_VERSION) {
            throw new IllegalArgumentException(
                    "Unsupported snapshot formatVersion " + snapshot.formatVersion()
                            + "; current supported version is " + CURRENT_FORMAT_VERSION
            );
        }

        String canonicalStateJson = StateHasher.canonicalJson(snapshot.state());
        byte[] canonicalStateUtf8 = canonicalStateJson.getBytes(StandardCharsets.UTF_8);
        if (canonicalStateUtf8.length > maxDecompressedBytes) {
            throw new IllegalArgumentException(
                    "Canonical state JSON (" + canonicalStateUtf8.length
                            + " bytes) exceeds configured maxDecompressedBytes ("
                            + maxDecompressedBytes + ")"
            );
        }

        byte[] computedHash = sha256(canonicalStateUtf8);
        byte[] providedHash = snapshot.stateHash();
        if (!MessageDigest.isEqual(computedHash, providedHash)) {
            throw new IllegalArgumentException(
                    "Snapshot stateHash does not match canonical state SHA-256: expected "
                            + StateHasher.toHex(computedHash)
                            + ", got " + StateHasher.toHex(providedHash)
            );
        }

        byte[] compressedBlob = gzipCompress(canonicalStateUtf8);
        String undoStackJson = serializeStackJson(snapshot.undoStack(), "undo_stack");
        String redoStackJson = serializeStackJson(snapshot.redoStack(), "redo_stack");

        try (PreparedStatement ps = conn.prepareStatement(UPSERT_SQL, Statement.RETURN_GENERATED_KEYS)) {
            ps.setLong(1, snapshot.lastLogId());
            ps.setInt(2, snapshot.formatVersion());
            ps.setBytes(3, compressedBlob);
            ps.setBytes(4, computedHash);
            ps.setString(5, undoStackJson);
            ps.setString(6, redoStackJson);
            ps.setTimestamp(7, Timestamp.from(snapshot.createdAt()), utcCalendar());

            ps.executeUpdate();

            try (ResultSet keys = ps.getGeneratedKeys()) {
                if (keys.next()) {
                    long generatedId = keys.getLong(1);
                    if (!keys.wasNull() && generatedId > 0) {
                        return generatedId;
                    }
                }
            }
        }

        return lookupExistingSnapshotId(conn, snapshot.lastLogId());
    }

    /**
     * Loads and verifies the snapshot with the greatest {@code last_log_id <= logId}
     * using a pooled connection from the configured {@link DataSource} (WBS 3.6, 6.1, 6.4).
     *
     * <p>Pass {@code 0L} ({@link #GENESIS_LAST_LOG_ID}) to look up the genesis baseline
     * snapshot specifically, or {@link Long#MAX_VALUE} to load the most recent snapshot.
     *
     * @param logId upper bound {@code log_id} ({@code >= 0})
     * @return verified {@link Snapshot}, or {@link Optional#empty()} if no snapshot exists at or before {@code logId}
     * @throws IllegalArgumentException if {@code logId < 0}
     * @throws CorruptSnapshotException if the matching snapshot row fails decompression, bounds, format, or SHA-256 hash verification
     * @throws SQLException             if a database error occurs
     */
    public Optional<Snapshot> latestAtOrBefore(long logId) throws SQLException {
        validateNonNegativeLogId(logId);
        try (Connection conn = dataSource.getConnection()) {
            return latestAtOrBefore(conn, logId);
        }
    }

    /**
     * Loads and verifies the snapshot with the greatest {@code last_log_id <= logId}
     * on the caller-supplied {@link Connection} (leaving {@code conn} open).
     *
     * @param conn  caller-managed JDBC connection
     * @param logId upper bound {@code log_id} ({@code >= 0})
     * @return verified {@link Snapshot}, or {@link Optional#empty()} if no snapshot exists at or before {@code logId}
     * @throws NullPointerException     if {@code conn} is {@code null}
     * @throws IllegalArgumentException if {@code logId < 0}
     * @throws CorruptSnapshotException if the matching snapshot row fails decompression, bounds, format, or SHA-256 hash verification
     * @throws SQLException             if a database error occurs
     */
    public Optional<Snapshot> latestAtOrBefore(Connection conn, long logId) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        validateNonNegativeLogId(logId);

        try (PreparedStatement ps = conn.prepareStatement(LATEST_AT_OR_BEFORE_SQL)) {
            ps.setLong(1, logId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapAndVerifyRow(rs, logId));
            }
        }
    }

    /**
     * Loads and verifies the snapshot at exact {@code last_log_id == lastLogId}
     * using a pooled connection from the configured {@link DataSource}.
     *
     * @param lastLogId target {@code last_log_id} ({@code >= 0}; {@code 0} = genesis sentinel)
     * @return verified {@link Snapshot}, or {@link Optional#empty()} if not found
     * @throws IllegalArgumentException if {@code lastLogId < 0}
     * @throws CorruptSnapshotException if the stored snapshot fails verification
     * @throws SQLException             if a database error occurs
     */
    public Optional<Snapshot> findByLastLogId(long lastLogId) throws SQLException {
        validateNonNegativeLogId(lastLogId);
        try (Connection conn = dataSource.getConnection()) {
            return findByLastLogId(conn, lastLogId);
        }
    }

    /**
     * Loads and verifies the snapshot at exact {@code last_log_id == lastLogId}
     * on the caller-supplied {@link Connection} (leaving {@code conn} open).
     *
     * @param conn      caller-managed JDBC connection
     * @param lastLogId target {@code last_log_id} ({@code >= 0}; {@code 0} = genesis sentinel)
     * @return verified {@link Snapshot}, or {@link Optional#empty()} if not found
     * @throws NullPointerException     if {@code conn} is {@code null}
     * @throws IllegalArgumentException if {@code lastLogId < 0}
     * @throws CorruptSnapshotException if the stored snapshot fails verification
     * @throws SQLException             if a database error occurs
     */
    public Optional<Snapshot> findByLastLogId(Connection conn, long lastLogId) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        validateNonNegativeLogId(lastLogId);

        try (PreparedStatement ps = conn.prepareStatement(FIND_BY_LAST_LOG_ID_SQL)) {
            ps.setLong(1, lastLogId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                Snapshot snapshot = mapAndVerifyRow(rs, lastLogId);
                if (snapshot.lastLogId() != lastLogId) {
                    throw new CorruptSnapshotException(
                            snapshot.snapshotId(),
                            snapshot.lastLogId(),
                            "Expected snapshots.last_log_id " + lastLogId
                                    + ", got " + snapshot.lastLogId(),
                            null
                    );
                }
                return Optional.of(snapshot);
            }
        }
    }

    private Snapshot mapAndVerifyRow(ResultSet rs, long upperBoundLogId) throws SQLException {
        long rawSnapshotId = rs.getLong(COL_SNAPSHOT_ID);
        if (rs.wasNull() || rawSnapshotId <= 0) {
            throw new CorruptSnapshotException(
                    null,
                    null,
                    "Invalid or NULL snapshots.snapshot_id: " + rawSnapshotId,
                    null
            );
        }
        Long snapshotId = rawSnapshotId;

        long rawLastLogId = rs.getLong(COL_LAST_LOG_ID);
        if (rs.wasNull() || rawLastLogId < 0) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    null,
                    "Invalid or NULL snapshots.last_log_id for snapshot_id " + snapshotId
                            + ": " + rawLastLogId,
                    null
            );
        }
        Long lastLogId = rawLastLogId;

        if (rawLastLogId > upperBoundLogId) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Returned snapshots.last_log_id (" + rawLastLogId
                            + ") exceeds requested upper bound (" + upperBoundLogId + ")",
                    null
            );
        }

        int formatVersion = rs.getInt(COL_FORMAT_VERSION);
        if (rs.wasNull() || formatVersion != CURRENT_FORMAT_VERSION) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Unsupported or NULL snapshots.format_version for snapshot_id " + snapshotId
                            + ": " + (rs.wasNull() ? "NULL" : formatVersion),
                    null
            );
        }

        byte[] stateBlob = rs.getBytes(COL_STATE_BLOB);
        if (stateBlob == null || stateBlob.length == 0) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "snapshots.state_blob must not be NULL or empty for snapshot_id " + snapshotId,
                    null
            );
        }

        byte[] storedStateHash = rs.getBytes(COL_STATE_HASH);
        if (storedStateHash == null || storedStateHash.length != SHA256_BINARY_LENGTH) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "snapshots.state_hash must be " + SHA256_BINARY_LENGTH
                            + " bytes for snapshot_id " + snapshotId + ", got: "
                            + (storedStateHash == null ? "NULL" : storedStateHash.length),
                    null
            );
        }

        String rawUndoStack = rs.getString(COL_UNDO_STACK);
        String rawRedoStack = rs.getString(COL_REDO_STACK);

        Timestamp createdAtTs = rs.getTimestamp(COL_CREATED_AT, utcCalendar());
        if (createdAtTs == null) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "snapshots.created_at must not be NULL for snapshot_id " + snapshotId,
                    null
            );
        }
        Instant createdAt = createdAtTs.toInstant().truncatedTo(ChronoUnit.MICROS);

        byte[] decompressedUtf8 = gzipDecompressBounded(
                stateBlob,
                maxDecompressedBytes,
                snapshotId,
                lastLogId
        );

        byte[] computedBlobHash = sha256(decompressedUtf8);
        if (!MessageDigest.isEqual(computedBlobHash, storedStateHash)) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "SHA-256 state_hash mismatch for snapshot_id " + snapshotId
                            + " (last_log_id=" + rawLastLogId + "): stored "
                            + StateHasher.toHex(storedStateHash)
                            + ", computed " + StateHasher.toHex(computedBlobHash),
                    null
            );
        }

        EngineState state = deserializeAndVerifyCanonicalState(
                decompressedUtf8,
                storedStateHash,
                snapshotId,
                lastLogId
        );

        List<Long> undoStack = parseAndVerifyStackJson(
                rawUndoStack,
                "undo_stack",
                rawLastLogId,
                snapshotId,
                lastLogId
        );
        List<Long> redoStack = parseAndVerifyStackJson(
                rawRedoStack,
                "redo_stack",
                rawLastLogId,
                snapshotId,
                lastLogId
        );

        return new Snapshot(
                rawSnapshotId,
                rawLastLogId,
                formatVersion,
                state,
                storedStateHash,
                undoStack,
                redoStack,
                createdAt
        );
    }

    static byte[] gzipCompress(byte[] plainBytes) {
        Objects.requireNonNull(plainBytes, "plainBytes must not be null");
        int initialCapacity = Math.min(65_536, Math.max(64, plainBytes.length / 2));
        ByteArrayOutputStream baos = new ByteArrayOutputStream(initialCapacity);
        try (GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
            gzipOut.write(plainBytes);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to gzip-compress snapshot state JSON", e);
        }
        return baos.toByteArray();
    }

    /**
     * Strictly validates and decompresses an RFC 1952 gzip byte stream while enforcing
     * {@code maxDecompressedBytes} mid-stream (preventing zip-bomb heap exhaustion) and
     * rejecting truncated members, corrupt CRC-32/ISIZE trailers, and trailing garbage bytes.
     */
    static byte[] gzipDecompressBounded(
            byte[] compressedBytes,
            int maxDecompressedBytes,
            Long snapshotId,
            Long lastLogId
    ) {
        if (compressedBytes == null || compressedBytes.length < GZIP_MIN_MEMBER_BYTES) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "snapshots.state_blob is null or shorter than minimum GZIP framing ("
                            + (compressedBytes == null ? "NULL" : compressedBytes.length) + " bytes)",
                    null
            );
        }
        if (maxDecompressedBytes <= 0) {
            throw new IllegalArgumentException("maxDecompressedBytes must be > 0");
        }

        int initialBufferSize = Math.min(
                maxDecompressedBytes,
                Math.min(65_536, Math.max(256, compressedBytes.length * 2))
        );
        ByteArrayOutputStream out = new ByteArrayOutputStream(initialBufferSize);
        byte[] chunk = new byte[INFLATE_CHUNK_BYTES];
        long totalDecompressed = 0L;
        int pos = 0;

        while (pos < compressedBytes.length) {
            int memberStart = pos;
            if (pos + GZIP_HEADER_FIXED_BYTES > compressedBytes.length) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Truncated GZIP member header or trailing garbage in snapshots.state_blob at offset " + pos,
                        null
                );
            }

            int id1 = compressedBytes[pos] & 0xFF;
            int id2 = compressedBytes[pos + 1] & 0xFF;
            int cm = compressedBytes[pos + 2] & 0xFF;
            int flg = compressedBytes[pos + 3] & 0xFF;

            if (id1 != GZIP_ID1 || id2 != GZIP_ID2) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Invalid GZIP magic header in snapshots.state_blob at offset " + pos,
                        null
                );
            }
            if (cm != GZIP_CM_DEFLATE) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Unsupported GZIP compression method in snapshots.state_blob: " + cm,
                        null
                );
            }
            if ((flg & GZIP_FLG_RESERVED_MASK) != 0) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Reserved GZIP header flag bits set in snapshots.state_blob: 0x"
                                + Integer.toHexString(flg),
                        null
                );
            }

            pos += GZIP_HEADER_FIXED_BYTES;

            if ((flg & GZIP_FLG_FEXTRA) != 0) {
                if (pos + 2 > compressedBytes.length) {
                    throw new CorruptSnapshotException(
                            snapshotId, lastLogId, "Truncated GZIP FEXTRA length in snapshots.state_blob", null
                    );
                }
                int xlen = readUInt16LE(compressedBytes, pos);
                pos += 2;
                if (pos + xlen > compressedBytes.length) {
                    throw new CorruptSnapshotException(
                            snapshotId, lastLogId, "Truncated GZIP FEXTRA field in snapshots.state_blob", null
                    );
                }
                pos += xlen;
            }

            if ((flg & GZIP_FLG_FNAME) != 0) {
                pos = skipZeroTerminatedField(compressedBytes, pos, "FNAME", snapshotId, lastLogId);
            }

            if ((flg & GZIP_FLG_FCOMMENT) != 0) {
                pos = skipZeroTerminatedField(compressedBytes, pos, "FCOMMENT", snapshotId, lastLogId);
            }

            if ((flg & GZIP_FLG_FHCRC) != 0) {
                if (pos + 2 > compressedBytes.length) {
                    throw new CorruptSnapshotException(
                            snapshotId, lastLogId, "Truncated GZIP FHCRC header in snapshots.state_blob", null
                    );
                }
                CRC32 headerCrc = new CRC32();
                headerCrc.update(compressedBytes, memberStart, pos - memberStart);
                int expectedCrc16 = ((int) headerCrc.getValue()) & 0xFFFF;
                int actualCrc16 = readUInt16LE(compressedBytes, pos);
                if (expectedCrc16 != actualCrc16) {
                    throw new CorruptSnapshotException(
                            snapshotId, lastLogId, "Corrupt GZIP header CRC16 in snapshots.state_blob", null
                    );
                }
                pos += 2;
            }

            CRC32 memberCrc = new CRC32();
            long memberDecompressed = 0L;
            long consumedDeflateBytes;
            Inflater inflater = new Inflater(true);
            try {
                inflater.setInput(compressedBytes, pos, compressedBytes.length - pos);
                while (!inflater.finished()) {
                    int n;
                    try {
                        n = inflater.inflate(chunk);
                    } catch (DataFormatException e) {
                        throw new CorruptSnapshotException(
                                snapshotId,
                                lastLogId,
                                "Corrupt DEFLATE data in snapshots.state_blob: " + e.getMessage(),
                                e
                        );
                    }

                    if (n > 0) {
                        totalDecompressed += n;
                        if (totalDecompressed > maxDecompressedBytes) {
                            throw new CorruptSnapshotException(
                                    snapshotId,
                                    lastLogId,
                                    "Decompressed snapshots.state_blob exceeds maxDecompressedBytes limit ("
                                            + maxDecompressedBytes + " bytes)",
                                    null
                            );
                        }
                        memberDecompressed += n;
                        memberCrc.update(chunk, 0, n);
                        out.write(chunk, 0, n);
                    } else if (inflater.finished()) {
                        break;
                    } else if (inflater.needsDictionary() || inflater.needsInput()) {
                        throw new CorruptSnapshotException(
                                snapshotId,
                                lastLogId,
                                "Truncated or incomplete DEFLATE stream in snapshots.state_blob",
                                null
                        );
                    } else {
                        throw new CorruptSnapshotException(
                                snapshotId,
                                lastLogId,
                                "Non-progressing DEFLATE stream in snapshots.state_blob",
                                null
                        );
                    }
                }
                consumedDeflateBytes = inflater.getBytesRead();
            } finally {
                inflater.end();
            }

            if (consumedDeflateBytes < 0 || consumedDeflateBytes > compressedBytes.length - pos) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Invalid DEFLATE byte count in snapshots.state_blob: " + consumedDeflateBytes,
                        null
                );
            }
            pos += (int) consumedDeflateBytes;

            if (pos + GZIP_TRAILER_BYTES > compressedBytes.length) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Truncated GZIP 8-byte trailer in snapshots.state_blob",
                        null
                );
            }

            int expectedCrc32 = readInt32LE(compressedBytes, pos);
            int expectedISize = readInt32LE(compressedBytes, pos + 4);
            if (((int) memberCrc.getValue()) != expectedCrc32) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "GZIP CRC-32 mismatch in snapshots.state_blob",
                        null
                );
            }
            if (((int) memberDecompressed) != expectedISize) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "GZIP ISIZE length mismatch in snapshots.state_blob",
                        null
                );
            }
            pos += GZIP_TRAILER_BYTES;
        }

        return out.toByteArray();
    }

    private static EngineState deserializeAndVerifyCanonicalState(
            byte[] decompressedUtf8,
            byte[] storedStateHash,
            Long snapshotId,
            Long lastLogId
    ) {
        String stateJson = decodeStrictUtf8(decompressedUtf8, snapshotId, lastLogId);
        if (stateJson.isBlank()) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Decompressed snapshots.state_blob JSON is blank",
                    null
            );
        }

        EngineState state;
        try {
            state = STRICT_STATE_READER.readValue(stateJson);
        } catch (IOException | RuntimeException e) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Failed to deserialize snapshots.state_blob into EngineState: " + e.getMessage(),
                    e
            );
        }

        if (state == null) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Deserialized EngineState from snapshots.state_blob must not be null",
                    null
            );
        }

        for (Map.Entry<UUID, ItemState> entry : state.items().entrySet()) {
            if (!entry.getKey().equals(entry.getValue().id())) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogId,
                        "Mismatched EngineState item key (" + entry.getKey()
                                + ") vs ItemState.id() (" + entry.getValue().id() + ")",
                        null
                );
            }
        }

        byte[] canonicalStateHash = StateHasher.sha256Bytes(state);
        if (!MessageDigest.isEqual(canonicalStateHash, storedStateHash)) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Non-canonical state JSON detected in snapshots.state_blob for snapshot_id "
                            + snapshotId + ": stored hash " + StateHasher.toHex(storedStateHash)
                            + " differs from canonical EngineState hash "
                            + StateHasher.toHex(canonicalStateHash),
                    null
            );
        }

        return state;
    }

    private static List<Long> parseAndVerifyStackJson(
            String rawJson,
            String columnName,
            long rowLastLogId,
            Long snapshotId,
            Long lastLogIdContext
    ) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogIdContext,
                    "snapshots." + columnName + " must not be NULL or blank",
                    null
            );
        }
        int utf8Bytes = rawJson.getBytes(StandardCharsets.UTF_8).length;
        if (utf8Bytes > MAX_STACK_TEXT_BYTES) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogIdContext,
                    "snapshots." + columnName + " exceeds TEXT byte bound (" + MAX_STACK_TEXT_BYTES
                            + " bytes): " + utf8Bytes,
                    null
            );
        }

        JsonNode root;
        try {
            root = STRICT_TREE_READER.readTree(rawJson);
        } catch (IOException e) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogIdContext,
                    "Failed to parse snapshots." + columnName + " JSON array: " + e.getMessage(),
                    e
            );
        }

        if (root == null || !root.isArray()) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogIdContext,
                    "snapshots." + columnName + " must be a JSON array, got: "
                            + (root == null ? "null" : root.getNodeType()),
                    null
            );
        }

        List<Long> entries = new ArrayList<>(root.size());
        for (int i = 0; i < root.size(); i++) {
            JsonNode element = root.get(i);
            if (element == null || !element.isIntegralNumber() || !element.canConvertToLong()) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogIdContext,
                        "snapshots." + columnName + "[" + i + "] must be a 64-bit integer log_id, got: "
                                + element,
                        null
                );
            }
            long entryLogId = element.longValue();
            if (entryLogId <= 0 || entryLogId > rowLastLogId) {
                throw new CorruptSnapshotException(
                        snapshotId,
                        lastLogIdContext,
                        "snapshots." + columnName + "[" + i + "] log_id (" + entryLogId
                                + ") must satisfy 1 <= log_id <= last_log_id (" + rowLastLogId + ")",
                        null
                );
            }
            entries.add(entryLogId);
        }

        return List.copyOf(entries);
    }

    private static String serializeStackJson(List<Long> stack, String columnName) {
        String json;
        try {
            json = CanonicalObjectMapper.get().writeValueAsString(stack);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "Failed to serialize " + columnName + " to canonical JSON: " + e.getOriginalMessage(),
                    e
            );
        }
        int utf8Length = json.getBytes(StandardCharsets.UTF_8).length;
        if (utf8Length > MAX_STACK_TEXT_BYTES) {
            throw new IllegalArgumentException(
                    columnName + " JSON length (" + utf8Length
                            + " bytes) exceeds MySQL TEXT limit (" + MAX_STACK_TEXT_BYTES + " bytes)"
            );
        }
        return json;
    }

    private static long lookupExistingSnapshotId(Connection conn, long lastLogId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SELECT_SNAPSHOT_ID_BY_LAST_LOG_ID_SQL)) {
            ps.setLong(1, lastLogId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long existingId = rs.getLong(1);
                    if (!rs.wasNull() && existingId > 0) {
                        return existingId;
                    }
                }
            }
        }
        throw new SQLException(
                "INSERT/UPSERT into snapshots completed without returning a positive snapshot_id for last_log_id "
                        + lastLogId
        );
    }

    private static String decodeStrictUtf8(byte[] bytes, Long snapshotId, Long lastLogId) {
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new CorruptSnapshotException(
                    snapshotId,
                    lastLogId,
                    "Decompressed snapshots.state_blob contains malformed UTF-8 byte sequence",
                    e
            );
        }
    }

    private static int skipZeroTerminatedField(
            byte[] bytes,
            int offset,
            String fieldName,
            Long snapshotId,
            Long lastLogId
    ) {
        int pos = offset;
        while (pos < bytes.length) {
            if (bytes[pos] == 0) {
                return pos + 1;
            }
            pos++;
        }
        throw new CorruptSnapshotException(
                snapshotId,
                lastLogId,
                "Unterminated GZIP " + fieldName + " header string in snapshots.state_blob",
                null
        );
    }

    private static int readUInt16LE(byte[] bytes, int offset) {
        return (bytes[offset] & 0xFF) | ((bytes[offset + 1] & 0xFF) << 8);
    }

    private static int readInt32LE(byte[] bytes, int offset) {
        return (bytes[offset] & 0xFF)
                | ((bytes[offset + 1] & 0xFF) << 8)
                | ((bytes[offset + 2] & 0xFF) << 16)
                | ((bytes[offset + 3] & 0xFF) << 24);
    }

    private static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance(SHA_256).digest(input);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 MessageDigest algorithm is unavailable", e);
        }
    }

    private static Calendar utcCalendar() {
        return Calendar.getInstance(UTC_TIME_ZONE);
    }

    private static void validateNonNegativeLogId(long logId) {
        if (logId < 0) {
            throw new IllegalArgumentException("logId must be >= 0, got: " + logId);
        }
    }
}
