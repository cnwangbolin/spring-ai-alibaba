/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.cloud.ai.graph.checkpoint.savers.mysql;

import com.alibaba.cloud.ai.graph.RunnableConfig;
import com.alibaba.cloud.ai.graph.StateGraph;
import com.alibaba.cloud.ai.graph.checkpoint.Checkpoint;
import com.alibaba.cloud.ai.graph.checkpoint.savers.jdbc.JdbcCheckpointDialect;
import com.alibaba.cloud.ai.graph.checkpoint.savers.jdbc.JdbcManagedCheckpointSaver;
import com.alibaba.cloud.ai.graph.serializer.StateSerializer;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * <p>
 * MysqlSaver stores Graph state in a MySQL database and keeps only a bounded
 * latest-checkpoint cache in memory.
 * </p>
 * <p>
 * Two tables are used to store the workflow state:
 *
 * <pre>
 *     CREATE TABLE GRAPH_THREAD (
 *          thread_id VARCHAR(36) PRIMARY KEY,
 *          thread_name VARCHAR(255),
 *          is_released BOOLEAN DEFAULT FALSE NOT NULL,
 *          active_thread_name VARCHAR(255) GENERATED ALWAYS AS (
 *              CASE WHEN is_released = FALSE THEN thread_name ELSE NULL END
 *          ) STORED
 *     )
 *     CREATE UNIQUE INDEX IDX_GRAPH_THREAD_ACTIVE_NAME
 *          ON GRAPH_THREAD(active_thread_name)
 *
 *     CREATE TABLE GRAPH_CHECKPOINT (
 *          checkpoint_seq BIGINT NOT NULL AUTO_INCREMENT UNIQUE,
 *          checkpoint_id VARCHAR(36) PRIMARY KEY,
 *          thread_id VARCHAR(36) NOT NULL,
 *          node_id VARCHAR(255),
 *          next_node_id VARCHAR(255),
 *          state_data JSON NOT NULL,
 *          saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
 *
 *          CONSTRAINT GRAPH_FK_THREAD
 *              FOREIGN KEY(thread_id)
 *              REFERENCES GRAPH_THREAD(thread_id)
 *              ON DELETE CASCADE
 *     )
 * </pre>
 * </p>
 * <p>
 * A builder can be used to create an instance of MysqlSaver. The builder
 * allows to configure the following options:
 * - DataSource: indicates which data source should be used to connect
 * to the database
 * - CreateOption : indicates whether the tables should be created or
 * existing tables should be used.
 * - MaxCachedThreads: indicates how many latest checkpoints are kept in memory.
 * - MaxCachedThreads: indicates how many latest checkpoints are kept in memory.
 * - CompressState / CompressThresholdBytes: gzips state payloads from a given size (KLD)
 * - RetainPerThread: keeps only the newest N checkpoints of each thread (KLD)
 * - RetainBeforeNodes: additionally keeps the newest checkpoint leading into each given node (KLD)
 * - TenantCodeSupplier (setter): stores the tenant code on thread and checkpoint rows (KLD)
 *
 * The KLD options apply to the original two-table storage. Managed checkpoints (see
 * {@link Builder#managedCheckpoints(boolean)}) use the upstream schema and format unchanged.
 * </p>
 * <p>
 * Ex:
 *
 * <pre>
 * var saver = MysqlSaver.builder()
 *         .stateSerializer(STATE_SERIALIZER)
 *         .createOption(CreateOption.CREATE_OR_REPLACE)
 *         .dataSource(DATA_SOURCE)
 *         .build();
 * </pre>
 * </p>
 */
public class MysqlSaver extends JdbcManagedCheckpointSaver {

	private static final Logger log = LoggerFactory.getLogger(MysqlSaver.class);

	// DDL statements
	private static final String CREATE_THREAD_TABLE = """
			CREATE TABLE IF NOT EXISTS GRAPH_THREAD (
			   thread_id VARCHAR(36) PRIMARY KEY,
			   thread_name VARCHAR(255),
			   is_released BOOLEAN DEFAULT FALSE NOT NULL,
			   tenant_code VARCHAR(64) NOT NULL DEFAULT 'kld',
			   active_thread_name VARCHAR(255) GENERATED ALWAYS AS (
			       CASE WHEN is_released = FALSE THEN thread_name ELSE NULL END
			   ) STORED
			) ENGINE=InnoDB""";

	private static final String INDEX_THREAD_TABLE = """
			CREATE UNIQUE INDEX IDX_GRAPH_THREAD_ACTIVE_NAME
			  ON GRAPH_THREAD(active_thread_name)
			""";

	/**
	 * Every statement of this saver looks threads up by {@code thread_name}. The unique index
	 * on the generated column above cannot serve those lookups, so without this index they
	 * scan the whole table and, under REPEATABLE READ, lock every row they read.
	 */
	private static final String INDEX_THREAD_NAME = """
			CREATE INDEX IDX_GRAPH_THREAD_NAME
			  ON GRAPH_THREAD(thread_name)
			""";

	private static final String CREATE_CHECKPOINT_TABLE = """
			CREATE TABLE IF NOT EXISTS GRAPH_CHECKPOINT (
			   checkpoint_seq BIGINT NOT NULL AUTO_INCREMENT UNIQUE,
			   checkpoint_id VARCHAR(36) PRIMARY KEY,
			   thread_id VARCHAR(36) NOT NULL,
			   node_id VARCHAR(255),
			   next_node_id VARCHAR(255),
			   state_data JSON NOT NULL,
			   saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			   tenant_code VARCHAR(64) NOT NULL DEFAULT 'kld',
			
			   CONSTRAINT GRAPH_FK_THREAD
			       FOREIGN KEY(thread_id)
			       REFERENCES GRAPH_THREAD(thread_id)
			       ON DELETE CASCADE
			) ENGINE=InnoDB""";

	private static final String UPSERT_THREAD_WITH_TENANT = """
			INSERT INTO GRAPH_THREAD (thread_id, thread_name, is_released, tenant_code)
			VALUES (?, ?, FALSE, ?)
			ON DUPLICATE KEY UPDATE thread_id = thread_id
			""";

	private static final String INSERT_CHECKPOINT_WITH_TENANT = """
			INSERT INTO GRAPH_CHECKPOINT(checkpoint_id, thread_id, node_id, next_node_id, state_data, tenant_code)
			VALUES (?, ?, ?, ?, ?, ?)
			""";

	private static final String INSERT_REPLACEMENT_CHECKPOINT_WITH_TENANT = """
			INSERT INTO GRAPH_CHECKPOINT(checkpoint_seq, checkpoint_id, thread_id, node_id, next_node_id, state_data, saved_at, tenant_code)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			""";

	private static final String DROP_CHECKPOINT_TABLE = "DROP TABLE IF EXISTS GRAPH_CHECKPOINT";
	private static final String DROP_THREAD_TABLE = "DROP TABLE IF EXISTS GRAPH_THREAD";
	private static final String DROP_LEGACY_THREAD_INDEX = "DROP INDEX IDX_GRAPH_THREAD_NAME_RELEASED ON GRAPH_THREAD";

	private static final String INDEX_CHECKPOINT_THREAD_SEQUENCE = """
			CREATE INDEX IDX_GRAPH_CHECKPOINT_THREAD_SEQUENCE
			  ON GRAPH_CHECKPOINT(thread_id, checkpoint_seq)
			""";

	private static final String ADD_CHECKPOINT_SEQUENCE_COLUMN = """
			ALTER TABLE GRAPH_CHECKPOINT
			ADD COLUMN checkpoint_seq BIGINT NOT NULL AUTO_INCREMENT UNIQUE
			""";

	private static final String HAS_CHECKPOINT_SEQUENCE_COLUMN = """
			SHOW COLUMNS FROM GRAPH_CHECKPOINT LIKE 'checkpoint_seq'
			""";

	private static final String ADD_ACTIVE_THREAD_NAME_COLUMN = """
			ALTER TABLE GRAPH_THREAD
			ADD COLUMN active_thread_name VARCHAR(255) GENERATED ALWAYS AS (
			    CASE WHEN is_released = FALSE THEN thread_name ELSE NULL END
			) STORED
			""";

	private static final String HAS_ACTIVE_THREAD_NAME_COLUMN = """
			SHOW COLUMNS FROM GRAPH_THREAD LIKE 'active_thread_name'
			""";

	// DML statements
	private static final String UPSERT_THREAD = """
			INSERT INTO GRAPH_THREAD (thread_id, thread_name, is_released)
			VALUES (?, ?, FALSE)
			ON DUPLICATE KEY UPDATE thread_id = thread_id
			""";

	/**
	 * Reads the thread with a plain (non-locking) statement. The checkpoint insert used to be
	 * an {@code INSERT ... SELECT ... FROM GRAPH_THREAD WHERE thread_name = ?}: under
	 * REPEATABLE READ that takes shared locks on every row it reads, while the upsert right
	 * before it already holds the exclusive lock on the thread's own row. Two instances
	 * saving checkpoints at the same time therefore always deadlocked one of them, and the
	 * failed save aborted the running graph (production incident, 2026-11-27).
	 */
	private static final String SELECT_ACTIVE_THREAD_ID = """
			SELECT thread_id FROM GRAPH_THREAD
			WHERE thread_name = ? AND is_released = FALSE
			LIMIT 1
			""";

	private static final String INSERT_CHECKPOINT = """
			INSERT INTO GRAPH_CHECKPOINT(checkpoint_id, thread_id, node_id, next_node_id, state_data)
			VALUES (?, ?, ?, ?, ?)
			""";

	private static final String UPDATE_CHECKPOINT = """
			UPDATE GRAPH_CHECKPOINT c
			INNER JOIN GRAPH_THREAD t ON c.thread_id = t.thread_id
			SET
			  c.checkpoint_id = ?,
			  c.node_id = ?,
			  c.next_node_id = ?,
			  c.state_data = ?
			WHERE t.thread_name = ? AND t.is_released != TRUE
			  AND c.checkpoint_id = ?
			""";

	/**
	 * Identifies the row a replacement takes over. A plain read on purpose: it only looks
	 * the row up, the delete in {@link #replaceCheckpoint} is what claims it.
	 */
	private static final String SELECT_CHECKPOINT_TO_REPLACE = """
			SELECT c.thread_id, c.checkpoint_seq, c.saved_at
			FROM GRAPH_CHECKPOINT c
			  INNER JOIN GRAPH_THREAD t ON c.thread_id = t.thread_id
			WHERE t.thread_name = ? AND t.is_released != TRUE
			  AND c.checkpoint_id = ?
			""";

	private static final String DELETE_CHECKPOINT_BY_ID = """
			DELETE FROM GRAPH_CHECKPOINT WHERE checkpoint_id = ?
			""";

	/**
	 * Retention boundary of a thread: the sequence number of the K-th newest checkpoint
	 * ({@code LIMIT 1 OFFSET K-1}). Everything older than it has been superseded.
	 */
	private static final String SELECT_RETENTION_BOUNDARY = """
			SELECT checkpoint_seq FROM GRAPH_CHECKPOINT
			WHERE thread_id = ? ORDER BY checkpoint_seq DESC LIMIT 1 OFFSET ?
			""";

	private static final String DELETE_SUPERSEDED_CHECKPOINTS = """
			DELETE FROM GRAPH_CHECKPOINT WHERE thread_id = ? AND checkpoint_seq < ?
			""";

	/**
	 * The same cut as {@link #DELETE_SUPERSEDED_CHECKPOINTS}, minus the newest checkpoint that leads into each
	 * retained node (see {@link Builder#retainBeforeNodes}). MySQL rejects a subquery on the delete target in
	 * the WHERE clause ({@code ERROR 1093}), so the sequence numbers to keep come from a joined derived table.
	 */
	private static final String DELETE_SUPERSEDED_KEEPING_RETAINED_NODES = """
			DELETE c FROM GRAPH_CHECKPOINT c
			  LEFT JOIN (
			    SELECT MAX(checkpoint_seq) AS keep_seq
			    FROM GRAPH_CHECKPOINT
			    WHERE thread_id = ? AND next_node_id IN (%s)
			    GROUP BY next_node_id
			  ) k ON k.keep_seq = c.checkpoint_seq
			WHERE c.thread_id = ? AND c.checkpoint_seq < ? AND k.keep_seq IS NULL
			""";

	private static final String INSERT_REPLACEMENT_CHECKPOINT = """
			INSERT INTO GRAPH_CHECKPOINT(checkpoint_seq, checkpoint_id, thread_id, node_id, next_node_id, state_data, saved_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			""";

	private static final String SELECT_CHECKPOINTS = """
			SELECT
			  c.checkpoint_id,
			  c.node_id,
			  c.next_node_id,
			  JSON_UNQUOTE(JSON_EXTRACT(c.state_data, '$.binaryPayload')) AS base64_data
			FROM GRAPH_CHECKPOINT c
			  INNER JOIN GRAPH_THREAD t ON c.thread_id = t.thread_id
			WHERE t.thread_name = ? AND t.is_released != TRUE
			ORDER BY c.checkpoint_seq DESC
			""";

	private static final String RELEASE_THREAD = """
			UPDATE GRAPH_THREAD SET is_released = TRUE WHERE thread_name = ? AND is_released = FALSE
			""";

	private static final String DELETE_CHECKPOINTS = """
			DELETE c FROM GRAPH_CHECKPOINT c
			INNER JOIN GRAPH_THREAD t ON c.thread_id = t.thread_id
			WHERE t.thread_name = ? AND t.is_released != TRUE
			  AND c.checkpoint_id IN (%s)
			""";

	private static final String SELECT_LATEST_CHECKPOINT = """
			SELECT
			  c.checkpoint_id,
			  c.node_id,
			  c.next_node_id,
			  JSON_UNQUOTE(JSON_EXTRACT(c.state_data, '$.binaryPayload')) AS base64_data
			FROM GRAPH_CHECKPOINT c
			  INNER JOIN GRAPH_THREAD t ON c.thread_id = t.thread_id
			WHERE t.thread_name = ? AND t.is_released != TRUE
			ORDER BY c.checkpoint_seq DESC
			LIMIT 1
			""";

	private static final String SELECT_CHECKPOINT_BY_ID = """
			SELECT
			  c.checkpoint_id,
			  c.node_id,
			  c.next_node_id,
			  JSON_UNQUOTE(JSON_EXTRACT(c.state_data, '$.binaryPayload')) AS base64_data
			FROM GRAPH_CHECKPOINT c
			  INNER JOIN GRAPH_THREAD t ON c.thread_id = t.thread_id
			WHERE t.thread_name = ? AND t.is_released != TRUE
			  AND c.checkpoint_id = ?
			""";

	// Configuration
	private final CreateOption createOption;
	private final StateSerializer stateSerializer;
	private final Boolean requestedCheckpointMode;
	private final boolean compressState;
	private final int compressThresholdBytes;
	private final int retainPerThread;
	/** Node ids whose newest leading-in checkpoint is never superseded; empty when the option is off */
	private final Set<String> retainBeforeNodes;

	/**
	 * 租户编码的来源（KLD 定制，2026-12-15）。设置以后，线程行和检查点行都带上 {@code tenant_code} 列；
	 * 没有设置时和原来完全一样（不带这一列，由数据库默认值兜底）。多租户平台按当前线程上的登录态给出租户。
	 */
	private volatile Supplier<String> tenantCodeSupplier;

	public void setTenantCodeSupplier(Supplier<String> supplier) {
		this.tenantCodeSupplier = supplier;
	}

	private String withTenant(String plain, String withTenant) {
		return tenantCodeSupplier == null ? plain : withTenant;
	}

	private String tenantCode() {
		Supplier<String> supplier = tenantCodeSupplier;
		return supplier == null ? null : supplier.get();
	}


	/**
	 * Private constructor used by the builder to create a new instance of
	 * MysqlSaver.
	 *
	 * @param builder the builder
	 */
	private MysqlSaver(Builder builder) {
		super(builder.dataSource, builder.maxCachedThreads, Boolean.TRUE.equals(builder.managedCheckpoints), JdbcCheckpointDialect.MYSQL);
		this.createOption = builder.createOption;
		this.stateSerializer = builder.stateSerializer;
		this.requestedCheckpointMode = builder.managedCheckpoints;
		this.compressState = builder.compressState;
		this.compressThresholdBytes = builder.compressThresholdBytes;
		this.retainPerThread = builder.retainPerThread;
		this.retainBeforeNodes = Set.copyOf(builder.retainBeforeNodes);
		initTables();
	}

	/**
	 * Creates an instance of a builder that allows to configure and create a new
	 * instance of MysqlSaver.
	 *
	 * @return a new instance of the builder.
	 */
	public static Builder builder() {
		return new Builder();
	}

	/**
	 * Rolls back a transaction and logs the error.
	 *
	 * @param conn      the database connection
	 * @param checkpoint the checkpoint being processed
	 * @param threadId  the thread ID
	 */
	private void rollback(Connection conn, Checkpoint checkpoint, String threadId) {
		if (conn == null) {
			return;
		}

		requireNonNull(checkpoint, "checkpoint cannot be null");

		try {
			conn.rollback();
			log.warn("Transaction rolled back for checkpoint {}", checkpoint.getId());
		}
		catch (SQLException exRollback) {
			log.error("Failed to rollback transaction for checkpoint id {} in thread {}",
					checkpoint.getId(),
					threadId,
					exRollback);
		}
	}

	/**
	 * Rolls back a transaction and logs the error (for operations without checkpoint).
	 *
	 * @param conn     the database connection
	 * @param threadId the thread ID
	 */
	private void rollback(Connection conn, String threadId) {
		if (conn == null) {
			return;
		}

		try {
			conn.rollback();
			log.warn("Transaction rolled back for thread {}", threadId);
		}
		catch (SQLException exRollback) {
			log.error("Failed to rollback transaction for thread {}", threadId, exRollback);
		}
	}

	/**
	 * MySQL error code of a deadlock: InnoDB rolled the transaction back to break a lock
	 * cycle, so the only thing left to do is to run it again.
	 */
	private static final int ER_LOCK_DEADLOCK = 1213;

	/** How many times a transaction is repeated after a deadlock before the failure is reported. */
	private static final int MAX_DEADLOCK_RETRIES = 4;

	/** Process-wide number of transactions that had to be repeated after a deadlock. */
	static final AtomicInteger DEADLOCK_RETRIES = new AtomicInteger();

	/** A unit of work that owns one database transaction. */
	@FunctionalInterface
	private interface Transaction {

		void run() throws Exception;

	}

	private static boolean isDeadlock(Throwable error) {
		for (Throwable cause = error; cause != null; cause = cause.getCause()) {
			if (cause instanceof SQLException sqlException
					&& (sqlException.getErrorCode() == ER_LOCK_DEADLOCK || "40001".equals(sqlException.getSQLState()))) {
				return true;
			}
			if (cause.getCause() == cause) {
				break;
			}
		}
		return false;
	}

	/**
	 * Repeats a transaction when MySQL reports a deadlock.
	 * <p>
	 * The deadlocks that several instances could run into on every save are gone: saving no
	 * longer locks the whole thread table (see {@link #SELECT_ACTIVE_THREAD_ID}) and no
	 * longer rewrites keys in place (see {@link #replaceCheckpoint}). What is left is
	 * inherent to the schema: inserting into a unique index right after the old entry was
	 * deleted (a thread name used before, a checkpoint re-inserted under a new id) has to
	 * wait for InnoDB's purge of that entry, and two such inserts running at the same time
	 * are reported as a deadlock. InnoDB's documentation is explicit that this
	 * is not an error condition; the transaction just has to be run again.
	 * </p>
	 */
	private void runRetryingOnDeadlock(String what, Transaction transaction) throws Exception {
		for (int attempt = 1;; attempt++) {
			try {
				transaction.run();
				return;
			}
			catch (Exception ex) {
				if (attempt > MAX_DEADLOCK_RETRIES || !isDeadlock(ex)) {
					throw ex;
				}
				DEADLOCK_RETRIES.incrementAndGet();
				long backoffMillis = 20L * attempt;
				log.warn("Deadlock while {}, running the transaction again ({}/{}) after {} ms", what, attempt,
						MAX_DEADLOCK_RETRIES, backoffMillis);
				try {
					Thread.sleep(backoffMillis);
				}
				catch (InterruptedException interrupted) {
					Thread.currentThread().interrupt();
					throw ex;
				}
			}
		}
	}

	/**
	 * Serializes the state to the JSON column. With {@link Builder#compressState(boolean)} payloads
	 * from {@link Builder#compressThresholdBytes(int)} on are gzipped before base64: every checkpoint
	 * carries the whole state, so a long run rewrites hundreds of KB per node (production, 2026-11-30:
	 * median 58 KB, p90 192 KB per row).
	 */
	private String encodeState(Checkpoint checkpoint) throws IOException {
		byte[] binaryData = canWriteBareState(checkpoint)
				? stateSerializer.dataToBytes(checkpoint.bareStateForStorage())
				: checkpoint.stateBytesForStorage(stateSerializer);
		if (compressState && binaryData.length >= compressThresholdBytes) {
			binaryData = gzip(binaryData);
		}
		var base64Data = Base64.getEncoder().encodeToString(binaryData);
		return format("{\"binaryPayload\": \"%s\"}", base64Data);
	}

	/**
	 * Whether this checkpoint fits the published (bare) format. Interrupt checkpoints (tool approval,
	 * human in the loop) carry the pending interruption in runtime data, which the bare format cannot
	 * hold: those are written in the versioned format instead. Every other checkpoint stays bare so
	 * replicas still running the previous code, and a rollback to it, keep reading them. Reading accepts
	 * both ({@code Checkpoint.Builder#stateFromBytes}).
	 */
	private static boolean canWriteBareState(Checkpoint checkpoint) {
		return !checkpoint.hasExternalFormat()
				&& com.alibaba.cloud.ai.graph.GraphRunnerContext.canWriteBareCheckpoint(checkpoint.runtimeData());
	}

	private static byte[] gzip(byte[] data) throws IOException {
		java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(data.length / 4);
		GZIPOutputStream gzip = new GZIPOutputStream(out) {
			{
				def.setLevel(Deflater.BEST_SPEED);
			}
		};
		gzip.write(data);
		gzip.close();
		return out.toByteArray();
	}

	/**
	 * Undoes {@link #gzip(byte[])}. Gzip starts with the magic bytes 1f 8b and a Java serialization
	 * stream with ac ed, so the two never collide: rows written before compression was enabled (or
	 * below the threshold) decode unchanged.
	 */
	private static byte[] inflateIfCompressed(byte[] bytes) throws IOException {
		if (bytes.length >= 2 && bytes[0] == 0x1f && bytes[1] == (byte) 0x8b) {
			try (GZIPInputStream in = new GZIPInputStream(new java.io.ByteArrayInputStream(bytes))) {
				return in.readAllBytes();
			}
		}
		return bytes;
	}

	@Override
	protected StateSerializer checkpointSerializer() {
		return stateSerializer;
	}

	@Override
	protected Checkpoint readManagedCheckpoint(ResultSet resultSet)
			throws SQLException, IOException, ClassNotFoundException {
		return readCheckpoint(resultSet);
	}


	/**
	 * Initializes the database according the create options.
	 */
	protected void initTables() {
		try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
			boolean lockSchema = createOption != CreateOption.CREATE_NONE;
			if (lockSchema) {
				MysqlCheckpointSchema.lockInstallation(statement);
			}
			try {
				boolean fresh = createOption == CreateOption.CREATE_OR_REPLACE
						|| createOption == CreateOption.CREATE_IF_NOT_EXISTS
						&& !checkpointTableExists(connection, "GRAPH_CHECKPOINT");
				initializeTables(connection, statement, fresh);
				initializeCheckpointMode(connection, fresh, requestedCheckpointMode);
			}
			finally {
				if (lockSchema) {
					MysqlCheckpointSchema.unlockInstallation(statement);
				}
			}
		}
		catch (SQLException sqlException) {
			throw new IllegalStateException("Unable to create MySQL checkpoint tables", sqlException);
		}
	}

	private void initializeTables(Connection connection, Statement statement, boolean fresh) throws SQLException {
		if (createOption == CreateOption.CREATE_OR_REPLACE) {
			MysqlCheckpointSchema.drop(statement);
			// Indexes are automatically dropped with tables in MySQL.
			statement.addBatch(DROP_CHECKPOINT_TABLE);
			statement.addBatch(DROP_THREAD_TABLE);
			statement.addBatch(DROP_EXECUTION_LEASE);
			statement.executeBatch();
		}
		if (createOption == CreateOption.CREATE_OR_REPLACE ||
				createOption == CreateOption.CREATE_IF_NOT_EXISTS) {
			statement.execute(CREATE_THREAD_TABLE);
			statement.execute(CREATE_CHECKPOINT_TABLE);
			statement.execute(CREATE_EXECUTION_LEASE.formatted("TIMESTAMP(6)") + " ENGINE=InnoDB");
			ensureActiveThreadNameColumn(connection);
			ensureCheckpointSequenceColumn(connection);
			replaceThreadIndex(statement);
			createIndexIfAbsent(statement, INDEX_THREAD_NAME);
			createIndexIfAbsent(statement, INDEX_CHECKPOINT_THREAD_SEQUENCE);
			if (Boolean.TRUE.equals(requestedCheckpointMode) || fresh && requestedCheckpointMode == null) {
				MysqlCheckpointSchema.install(connection, statement);
			}
		}
	}

	private void createIndexIfAbsent(Statement statement, String indexSql) throws SQLException {
		try {
			statement.execute(indexSql);
		}
		catch (SQLException e) {
			// Ignore "Duplicate key name" error (error code 1061)
			if (e.getErrorCode() != 1061) {
				throw e;
			}
		}
	}

	private void replaceThreadIndex(Statement statement) throws SQLException {
		try {
			statement.execute(DROP_LEGACY_THREAD_INDEX);
		}
		catch (SQLException e) {
			// Ignore "Can't DROP ...; check that column/key exists" error (error code 1091)
			if (e.getErrorCode() != 1091) {
				throw e;
			}
		}
		createIndexIfAbsent(statement, INDEX_THREAD_TABLE);
	}

	private void ensureActiveThreadNameColumn(Connection connection) throws SQLException {
		try (Statement statement = connection.createStatement();
			 ResultSet resultSet = statement.executeQuery(HAS_ACTIVE_THREAD_NAME_COLUMN)) {
			if (resultSet.next()) {
				return;
			}
		}

		try (Statement statement = connection.createStatement()) {
			statement.execute(ADD_ACTIVE_THREAD_NAME_COLUMN);
		}
	}

	private void ensureCheckpointSequenceColumn(Connection connection) throws SQLException {
		try (Statement statement = connection.createStatement();
			 ResultSet resultSet = statement.executeQuery(HAS_CHECKPOINT_SEQUENCE_COLUMN)) {
			if (resultSet.next()) {
				return;
			}
		}

		try (Statement statement = connection.createStatement()) {
			statement.execute(ADD_CHECKPOINT_SEQUENCE_COLUMN);
		}
	}

	Checkpoint readCheckpoint(ResultSet resultSet)
			throws SQLException, IOException, ClassNotFoundException {
		return Checkpoint.builder()
				.id(resultSet.getString(1))
				.nodeId(resultSet.getString(2))
				.nextNodeId(resultSet.getString(3))
				.stateFromBytes(stateSerializer,
						inflateIfCompressed(Base64.getDecoder().decode(resultSet.getBytes(4))))
				.build();
	}

	/**
	 * Loads full checkpoint history on demand without retaining it in cache.
	 */
	@Override
	protected LinkedList<Checkpoint> selectCheckpoints(String threadName) throws Exception {
		LinkedList<Checkpoint> checkpoints = new LinkedList<>();
		try (Connection connection = dataSource.getConnection();
				PreparedStatement preparedStatement = connection.prepareStatement(SELECT_CHECKPOINTS)) {

			preparedStatement.setString(1, threadName);
			try (ResultSet resultSet = preparedStatement.executeQuery()) {
				while (resultSet.next()) {
					checkpoints.add(readCheckpoint(resultSet));
				}
			}
		}
		catch (SQLException | IOException | ClassNotFoundException ex) {
			throw new Exception("Unable to load checkpoints", ex);
		}
		return checkpoints;
	}

	@Override
	protected Optional<Checkpoint> selectLatestCheckpoint(String threadName) throws Exception {
		try (Connection connection = dataSource.getConnection();
				PreparedStatement preparedStatement = connection.prepareStatement(SELECT_LATEST_CHECKPOINT)) {

			preparedStatement.setString(1, threadName);
			try (ResultSet resultSet = preparedStatement.executeQuery()) {
				if (resultSet.next()) {
					return Optional.of(readCheckpoint(resultSet));
				}
				return Optional.empty();
			}
		}
		catch (SQLException | IOException | ClassNotFoundException ex) {
			throw new Exception("Unable to load latest checkpoint", ex);
		}
	}

	@Override
	protected Optional<Checkpoint> selectCheckpointById(String threadName, String checkpointId) throws Exception {
		try (Connection connection = dataSource.getConnection();
				PreparedStatement preparedStatement = connection.prepareStatement(SELECT_CHECKPOINT_BY_ID)) {

			preparedStatement.setString(1, threadName);
			preparedStatement.setString(2, checkpointId);
			try (ResultSet resultSet = preparedStatement.executeQuery()) {
				if (resultSet.next()) {
					return Optional.of(readCheckpoint(resultSet));
				}
				return Optional.empty();
			}
		}
		catch (SQLException | IOException | ClassNotFoundException ex) {
			throw new Exception("Unable to load checkpoint", ex);
		}
	}

	@Override
	protected void insertCheckpoint(String threadName, Checkpoint checkpoint) throws Exception {
		if (managedCheckpointsEnabled()) {
			writeManagedCheckpoint(threadName, null, checkpoint);
			return;
		}
		// Creating the thread row is the step that can still deadlock (thread names used
		// before), see runRetryingOnDeadlock.
		runRetryingOnDeadlock(format("inserting checkpoint %s for thread %s", checkpoint.getId(), threadName),
				() -> insertCheckpointOnce(threadName, checkpoint));
	}

	private void insertCheckpointOnce(String threadName, Checkpoint checkpoint) throws Exception {
		Connection conn = null;
		try (Connection ignored = conn = dataSource.getConnection()) {
			beginCheckpointWrite(conn);

			try (PreparedStatement upsertStatement = conn.prepareStatement(withTenant(UPSERT_THREAD, UPSERT_THREAD_WITH_TENANT));
					PreparedStatement selectThreadStatement = conn.prepareStatement(SELECT_ACTIVE_THREAD_ID);
					PreparedStatement insertCheckpointStatement = conn.prepareStatement(withTenant(INSERT_CHECKPOINT, INSERT_CHECKPOINT_WITH_TENANT))) {

				upsertStatement.setString(1, UUID.randomUUID().toString());
				upsertStatement.setString(2, threadName);
				String tenantForThread = tenantCode();
				if (tenantForThread != null) {
					upsertStatement.setString(3, tenantForThread);
				}
				upsertStatement.execute();

				// The upsert above guarantees an active row with this name in the current
				// transaction; reading it without INSERT ... SELECT keeps the shared locks
				// off the other threads' rows (see SELECT_ACTIVE_THREAD_ID).
				String threadId;
				selectThreadStatement.setString(1, threadName);
				try (ResultSet resultSet = selectThreadStatement.executeQuery()) {
					if (!resultSet.next()) {
						throw new SQLException(format("No active thread named '%s' after the upsert", threadName));
					}
					threadId = resultSet.getString(1);
				}

				insertCheckpointStatement.setString(1, checkpoint.getId());
				insertCheckpointStatement.setString(2, threadId);
				insertCheckpointStatement.setString(3, checkpoint.getNodeId());
				insertCheckpointStatement.setString(4, checkpoint.getNextNodeId());
				insertCheckpointStatement.setString(5, encodeState(checkpoint));
				String tenantForCheckpoint = tenantCode();
				if (tenantForCheckpoint != null) {
					insertCheckpointStatement.setString(6, tenantForCheckpoint);
				}
				insertCheckpointStatement.execute();

				if (retainPerThread > 0) {
					deleteSuperseded(conn, threadId, retainPerThread);
				}
			}

			conn.commit();
			log.debug("Checkpoint {} for thread {} inserted successfully.", checkpoint.getId(), threadName);
		}
		catch (SQLException | IOException ex) {
			log.error("Error inserting checkpoint with id {} in thread {}", checkpoint.getId(), threadName, ex);
			rollback(conn, checkpoint, threadName);
			throw new Exception("Unable to insert checkpoint", ex);
		}
	}

	/**
	 * Keeps only the newest {@code retain} checkpoints of the thread and deletes the rest, except for the
	 * newest checkpoint leading into each retained node (see {@link Builder#retainBeforeNodes}).
	 * A checkpoint is only ever resumed from the newest one (or the one right before the node being
	 * rerun), so the older ones are dead weight: production had threads with 10,000+ full-state rows.
	 * Runs in the inserting transaction; concurrent writers only ever insert newer rows, which are
	 * never below the boundary.
	 */
	private void deleteSuperseded(Connection conn, String threadId, int retain) throws SQLException {
		Long boundary = null;
		try (PreparedStatement select = conn.prepareStatement(SELECT_RETENTION_BOUNDARY)) {
			select.setString(1, threadId);
			select.setInt(2, retain - 1);
			try (ResultSet resultSet = select.executeQuery()) {
				if (resultSet.next()) {
					boundary = resultSet.getLong(1);
				}
			}
		}
		if (boundary == null) {
			return;
		}
		boolean keepingRetainedNodes = !retainBeforeNodes.isEmpty();
		String sql = keepingRetainedNodes
				? DELETE_SUPERSEDED_KEEPING_RETAINED_NODES
					.formatted(String.join(", ", Collections.nCopies(retainBeforeNodes.size(), "?")))
				: DELETE_SUPERSEDED_CHECKPOINTS;
		try (PreparedStatement delete = conn.prepareStatement(sql)) {
			int parameter = 1;
			if (keepingRetainedNodes) {
				delete.setString(parameter++, threadId);
				for (String nodeId : retainBeforeNodes) {
					delete.setString(parameter++, nodeId);
				}
			}
			delete.setString(parameter++, threadId);
			delete.setLong(parameter, boundary);
			int removed = delete.executeUpdate();
			if (removed > 0) {
				log.debug("Deleted {} superseded checkpoints of thread {}", removed, threadId);
			}
		}
	}

	/**
	 * Updates the checkpoint in place while it keeps its id.
	 * <p>
	 * This is what the graph engine does when state is updated: the checkpoint keeps its
	 * id, so no key changes and no index entry is rewritten. See {@link #replaceCheckpoint}
	 * for the case of a new id.
	 * </p>
	 */
	private void updateCheckpointInPlace(String threadName, String checkpointId, Checkpoint checkpoint)
			throws Exception {
		Connection conn = null;
		try (Connection ignored = conn = dataSource.getConnection()) {
			beginCheckpointWrite(conn);

			try (PreparedStatement preparedStatement = conn.prepareStatement(UPDATE_CHECKPOINT)) {
				preparedStatement.setString(1, checkpoint.getId());
				preparedStatement.setString(2, checkpoint.getNodeId());
				preparedStatement.setString(3, checkpoint.getNextNodeId());
				preparedStatement.setString(4, encodeState(checkpoint));
				preparedStatement.setString(5, threadName);
				preparedStatement.setString(6, checkpointId);
				int rowsAffected = preparedStatement.executeUpdate();
				if (rowsAffected == 0) {
					conn.rollback();
					throw new NoSuchElementException(format("Checkpoint with id %s not found!", checkpointId));
				}
			}

			conn.commit();
			log.debug("Checkpoint with id {} for thread {} updated successfully.", checkpoint.getId(), threadName);
		}
		catch (SQLException | IOException ex) {
			log.error("Error updating checkpoint with id {} in thread {}", checkpoint.getId(), threadName, ex);
			rollback(conn, checkpoint, threadName);
			throw new Exception("Unable to update checkpoint", ex);
		}
	}

	/**
	 * Replaces the checkpoint row when the update gives it a new id.
	 * <p>
	 * {@code checkpoint_id} is the primary key, so changing it with an UPDATE rewrites every
	 * secondary index entry of the row. For the unique {@code checkpoint_seq} index that
	 * rewrite includes a duplicate-key scan which takes a gap lock on the next entry: two
	 * instances saving checkpoints at the same time each hold the gap the other needs to
	 * insert into, and one of them deadlocks (reproduced by {@code MysqlSaverConcurrencyTest},
	 * 2026-11-27). Deleting the old row and inserting the new one rewrites no existing key.
	 * Sequence number and {@code saved_at} are carried over, so the checkpoint keeps its
	 * place in the thread's history.
	 * </p>
	 */
	private void replaceCheckpoint(String threadName, String checkpointId, Checkpoint checkpoint) throws Exception {
		Connection conn = null;
		try (Connection ignored = conn = dataSource.getConnection()) {
			String encodedState = encodeState(checkpoint);
			beginCheckpointWrite(conn);

			String threadId;
			long sequence;
			Timestamp savedAt;
			try (PreparedStatement selectStatement = conn.prepareStatement(SELECT_CHECKPOINT_TO_REPLACE)) {
				selectStatement.setString(1, threadName);
				selectStatement.setString(2, checkpointId);
				try (ResultSet resultSet = selectStatement.executeQuery()) {
					if (!resultSet.next()) {
						conn.rollback();
						throw new NoSuchElementException(format("Checkpoint with id %s not found!", checkpointId));
					}
					threadId = resultSet.getString(1);
					sequence = resultSet.getLong(2);
					savedAt = resultSet.getTimestamp(3);
				}
			}

			try (PreparedStatement deleteStatement = conn.prepareStatement(DELETE_CHECKPOINT_BY_ID);
					PreparedStatement insertStatement = conn.prepareStatement(withTenant(INSERT_REPLACEMENT_CHECKPOINT, INSERT_REPLACEMENT_CHECKPOINT_WITH_TENANT))) {
				deleteStatement.setString(1, checkpointId);
				int rowsAffected = deleteStatement.executeUpdate();
				if (rowsAffected == 0) {
					conn.rollback();
					throw new NoSuchElementException(format("Checkpoint with id %s not found!", checkpointId));
				}

				insertStatement.setLong(1, sequence);
				insertStatement.setString(2, checkpoint.getId());
				insertStatement.setString(3, threadId);
				insertStatement.setString(4, checkpoint.getNodeId());
				insertStatement.setString(5, checkpoint.getNextNodeId());
				insertStatement.setString(6, encodedState);
				insertStatement.setTimestamp(7, savedAt);
				String tenantForReplacement = tenantCode();
				if (tenantForReplacement != null) {
					insertStatement.setString(8, tenantForReplacement);
				}
				insertStatement.execute();
			}

			conn.commit();
			log.debug("Checkpoint with id {} for thread {} updated successfully.", checkpoint.getId(), threadName);
		}
		catch (SQLException | IOException ex) {
			log.error("Error updating checkpoint with id {} in thread {}", checkpoint.getId(), threadName, ex);
			rollback(conn, checkpoint, threadName);
			throw new Exception("Unable to update checkpoint", ex);
		}
	}

	@Override
	protected void updateCheckpoint(String threadName, String checkpointId, Checkpoint checkpoint) throws Exception {
		if (managedCheckpointsEnabled()) {
			writeManagedCheckpoint(threadName, checkpointId, checkpoint);
			return;
		}
		if (checkpoint.getId().equals(checkpointId)) {
			updateCheckpointInPlace(threadName, checkpointId, checkpoint);
			return;
		}
		// Re-inserting under the new id competes with InnoDB's purge of the deleted row's
		// unique entry, which MySQL reports as a deadlock, see runRetryingOnDeadlock.
		runRetryingOnDeadlock(format("replacing checkpoint %s with %s for thread %s", checkpointId,
				checkpoint.getId(), threadName), () -> replaceCheckpoint(threadName, checkpointId, checkpoint));
	}

	@Override
	protected void deleteCheckpoints(String threadName, Collection<String> checkpointIds) throws Exception {
		if (checkpointIds.isEmpty()) {
			return;
		}
		if (managedCheckpointsEnabled()) {
			pruneManagedCheckpoints(threadName, checkpointIds);
			return;
		}
		try (Connection connection = dataSource.getConnection();
				PreparedStatement preparedStatement = connection.prepareStatement(
						DELETE_CHECKPOINTS.formatted(String.join(", ", Collections.nCopies(checkpointIds.size(), "?"))))) {
			beginCheckpointWrite(connection);
			requireCompatibilityWrite(connection);
			preparedStatement.setString(1, threadName);
			int index = 2;
			for (String checkpointId : checkpointIds) {
				preparedStatement.setString(index++, checkpointId);
			}
			preparedStatement.executeUpdate();
			connection.commit();
		}
		catch (SQLException ex) {
			throw new Exception("Unable to delete retained checkpoints", ex);
		}
	}

	@Override
	protected LinkedList<Checkpoint> releaseAndReadCheckpoints(String threadName) throws Exception {
		return managedCheckpointsEnabled() ? archiveManagedCheckpoints(threadName)
				: super.releaseAndReadCheckpoints(threadName);
	}

	@Override
	protected void releaseThread(String threadName) throws Exception {
		Connection conn = null;
		try (Connection ignored = conn = dataSource.getConnection()) {
			beginCheckpointWrite(conn);
			requireCompatibilityWrite(conn);

			try (PreparedStatement preparedStatement = conn.prepareStatement(RELEASE_THREAD)) {
				preparedStatement.setString(1, threadName);
				int rowsAffected = preparedStatement.executeUpdate();
				if (rowsAffected == 0) {
					conn.rollback();
					throw new IllegalStateException(format("Thread '%s' not found or already released", threadName));
				}
			}

			conn.commit();
			log.debug("Thread {} released successfully.", threadName);
		}
		catch (SQLException ex) {
			log.error("Error releasing thread {}", threadName, ex);
			rollback(conn, threadName);
			throw new Exception("Unable to release checkpoint", ex);
		}
	}

	@Override
	public ExecutionLease acquireExecutionLease(RunnableConfig config) throws SQLException {
		return acquireJdbcExecutionLease(config, "CURRENT_TIMESTAMP(6)",
				"TIMESTAMPADD(SECOND, %d, CURRENT_TIMESTAMP(6))".formatted(EXECUTION_LEASE_SECONDS));
	}

	/**
	 * A builder for MysqlSaver.
	 */
	public static class Builder {
		private DataSource dataSource;
		private CreateOption createOption = CreateOption.CREATE_IF_NOT_EXISTS;
		private StateSerializer stateSerializer;
		private int maxCachedThreads = 1024;
		private Boolean managedCheckpoints;
		private boolean compressState = false;
		private int compressThresholdBytes = 2048;
		private int retainPerThread = 0;
		private Set<String> retainBeforeNodes = Set.of();


		/**
		 * Sets the maximum number of latest checkpoints retained in memory.
		 *
		 * @param maxCachedThreads max cached threads, or 0 to disable the cache
		 * @return this builder
		 */
		public Builder maxCachedThreads(int maxCachedThreads) {
			if (maxCachedThreads < 0) {
				throw new IllegalArgumentException("maxCachedThreads must be greater than or equal to 0");
			}
			this.maxCachedThreads = maxCachedThreads;
			return this;
		}

		/**
		 * Sets the state serializer
		 *
		 * @param stateSerializer the state serializer
		 * @return this builder
		 */
		public Builder stateSerializer(StateSerializer stateSerializer) {
			this.stateSerializer = stateSerializer;
			return this;
		}

		/**
		 * Sets the datasource
		 *
		 * @param dataSource the datasource
		 * @return this builder
		 */
		public Builder dataSource(DataSource dataSource) {
			this.dataSource = dataSource;
			return this;
		}

		/**
		 * Sets the create options (default {@link CreateOption#CREATE_IF_NOT_EXISTS}.
		 *
		 * @param createOption the create options
		 * @return this builder
		 */
		public Builder createOption(CreateOption createOption) {
			this.createOption = createOption;
			return this;
		}

		/**
		 * Gzips state payloads before storing them (default {@code false}, so the on-disk format
		 * only changes for callers that opt in). Readers detect gzip by its magic bytes, so rows
		 * written with and without compression coexist.
		 *
		 * @param compressState whether to compress
		 * @return this builder
		 */
		public Builder compressState(boolean compressState) {
			this.compressState = compressState;
			return this;
		}

		/**
		 * Payloads smaller than this many bytes (after serialization, before base64) are stored
		 * uncompressed; default 2048.
		 *
		 * @param compressThresholdBytes the threshold in bytes
		 * @return this builder
		 */
		public Builder compressThresholdBytes(int compressThresholdBytes) {
			if (compressThresholdBytes < 0) {
				throw new IllegalArgumentException("compressThresholdBytes must be greater than or equal to 0");
			}
			this.compressThresholdBytes = compressThresholdBytes;
			return this;
		}

		/**
		 * Keeps only the newest {@code retainPerThread} checkpoints of each thread and deletes the
		 * older ones as new ones are written; 0 (default) keeps everything.
		 *
		 * @param retainPerThread checkpoints to keep per thread, or 0 for unlimited
		 * @return this builder
		 */
		public Builder retainPerThread(int retainPerThread) {
			if (retainPerThread < 0) {
				throw new IllegalArgumentException("retainPerThread must be greater than or equal to 0");
			}
			this.retainPerThread = retainPerThread;
			return this;
		}

		/**
		 * In addition to the newest {@code retainPerThread} checkpoints, keeps the newest checkpoint that
		 * leads into each of the given nodes (one per node), so those rows are never superseded.
		 * Off by default; only meaningful together with {@link #retainPerThread(int)}.
		 * <p>
		 * Rerunning a failed node starts from the checkpoint written right before it. An engine that carries
		 * the error on to the end of the graph writes new checkpoints behind that one, and a small retention
		 * window evicts it; the resume then starts from wherever the newest checkpoint points (usually the
		 * end) and silently produces nothing.
		 * </p>
		 *
		 * @param nodeIds node ids whose newest leading-in checkpoint is kept; blank ids are ignored
		 * @return this builder
		 */
		public Builder retainBeforeNodes(String... nodeIds) {
			this.retainBeforeNodes = nodeIds == null ? Set.of()
					: Arrays.stream(nodeIds).filter(Objects::nonNull).filter(id -> !id.isBlank())
							.collect(Collectors.toCollection(LinkedHashSet::new));
			return this;
		}

		/**
		 * Enables transactional references, lazy reads and atomic forks. With
		 * CREATE_NONE, provision the managed InnoDB schema before starting the saver.
		 */
		public Builder managedCheckpoints(boolean enabled) {
			this.managedCheckpoints = enabled;
			return this;
		}

		/**
		 * Creates a new instance of MysqlSaver
		 *
		 * @return the new instance of MysqlSaver.
		 */
		public MysqlSaver build() {
			if (stateSerializer == null) {
				this.stateSerializer = StateGraph.DEFAULT_JACKSON_SERIALIZER;
			}
			return new MysqlSaver(this);
		}
	}
}
