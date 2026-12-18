/*
 * Copyright 2025-2026 the original author or authors.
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

import com.alibaba.cloud.ai.graph.checkpoint.Checkpoint;
import com.alibaba.cloud.ai.graph.GraphRunnerContext;
import com.alibaba.cloud.ai.graph.RunnableConfig;
import com.mysql.cj.jdbc.MysqlDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Interrupt checkpoints (tool approval, human in the loop) keep the pending interruption in runtime
 * data, which the published bare format cannot hold. The two-table {@link MysqlSaver} must write those
 * in the versioned format and read both formats back; every other checkpoint stays bare so replicas
 * running the previous code keep reading them.
 *
 * <p>Runs against {@code MYSQL_JDBC_URL} / {@code MYSQL_JDBC_USER} / {@code MYSQL_JDBC_PASSWORD} when
 * set (a scratch schema on a MySQL server); skipped otherwise. No Docker required.
 */
@EnabledIfEnvironmentVariable(named = "MYSQL_JDBC_URL", matches = ".+")
class MysqlSaverInterruptCheckpointTest {

	/** Same key as {@link GraphRunnerContext}'s private pending-interruption slot; opaque to the saver. */
	private static final String PENDING_INTERRUPTION = "_graph_pending_interruption_";

	/** First byte of a versioned payload ({@code Checkpoint#stateBytesForStorage}). */
	private static final byte VERSIONED_PREFIX = 1;

	private static final Map<String, Object> PENDING_REQUEST = Map.of("requests",
			List.of(Map.of("id", "call-1", "toolName", "grant", "args", Map.of("valid_days", 3))));

	/** checkpoint_id is the primary key of GRAPH_CHECKPOINT: ids carry the run so reruns never collide. */
	private static final String RUN = UUID.randomUUID().toString().substring(0, 8);

	private static MysqlDataSource dataSource;

	@BeforeAll
	static void init() {
		dataSource = new MysqlDataSource();
		dataSource.setURL(System.getenv("MYSQL_JDBC_URL"));
		dataSource.setUser(System.getenv("MYSQL_JDBC_USER"));
		dataSource.setPassword(System.getenv("MYSQL_JDBC_PASSWORD"));
	}

	/** checkpoint_id is the primary key of GRAPH_CHECKPOINT, so ids carry the run and leftovers are swept. */
	@BeforeAll
	static void sweepLeftovers() throws SQLException {
		clearThreads();
	}

	@AfterAll
	static void clearThreads() throws SQLException {
		if (dataSource == null) {
			return;
		}
		try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
			for (String table : List.of("GRAPH_CHECKPOINT", "GRAPH_THREAD")) {
				try (ResultSet tables = statement.executeQuery(
						"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '" + table + "'")) {
					if (tables.next()) {
						statement.execute("DELETE FROM " + table + " WHERE thread_id LIKE 'interrupt-%'");
					}
				}
			}
		}
	}

	private static MysqlSaver saver(boolean compressed) {
		var builder = MysqlSaver.builder().createOption(CreateOption.CREATE_IF_NOT_EXISTS).managedCheckpoints(false)
				.dataSource(dataSource);
		if (compressed) {
			builder.compressState(true).compressThresholdBytes(1);
		}
		return builder.build();
	}

	private static String thread() {
		return "interrupt-" + UUID.randomUUID();
	}

	private static RunnableConfig config(String threadId) {
		return RunnableConfig.builder().threadId(threadId).build();
	}

	/** The graph addresses an update to an existing checkpoint by thread + checkpoint id. */
	private static RunnableConfig config(String threadId, String checkpointId) {
		return RunnableConfig.builder().threadId(threadId).checkPointId(checkpointId).build();
	}

	private static Map<String, Object> pendingInterruption() {
		Map<String, Object> runtime = new LinkedHashMap<>();
		runtime.put(PENDING_INTERRUPTION, PENDING_REQUEST);
		return runtime;
	}

	private static Checkpoint checkpoint(String name, Map<String, Object> runtime) {
		Checkpoint checkpoint = Checkpoint.builder().id(RUN + "-" + name).nodeId("agent").nextNodeId("tools")
				.state(Map.of("value", name)).build();
		return runtime == null ? checkpoint : checkpoint.withRuntimeData(runtime);
	}

	/** The decoded payload bytes stored for a checkpoint: shows which format the row was written in. */
	private byte[] storedPayload(String checkpointId) throws SQLException {
		try (Connection connection = dataSource.getConnection();
				PreparedStatement statement = connection.prepareStatement(
						"SELECT JSON_UNQUOTE(JSON_EXTRACT(state_data, '$.binaryPayload')) FROM GRAPH_CHECKPOINT WHERE checkpoint_id = ?")) {
			statement.setString(1, checkpointId);
			try (ResultSet resultSet = statement.executeQuery()) {
				assertTrue(resultSet.next(), "checkpoint row is missing");
				return Base64.getDecoder().decode(resultSet.getString(1));
			}
		}
	}

	@Test
	void writesInterruptCheckpointInVersionedFormatAndReadsItBack() throws Exception {
		MysqlSaver saver = saver(false);
		String threadId = thread();
		Map<String, Object> runtime = pendingInterruption();

		// Before the fix this threw "This checkpoint requires checkpoint-v1. Complete the format cutover first."
		String id = saver.put(config(threadId), checkpoint("interrupted", runtime)).checkPointId().orElseThrow();

		assertEquals(VERSIONED_PREFIX, storedPayload(id)[0], "interrupt checkpoints are written in the versioned format");
		Checkpoint loaded = saver.get(config(threadId)).orElseThrow();
		assertEquals(id, loaded.getId());
		assertEquals("interrupted", loaded.getState().get("value"));
		assertEquals(runtime, loaded.runtimeData(), "the pending interruption must survive the round trip");
		assertEquals("agent", loaded.getNodeId());
		assertEquals("tools", loaded.getNextNodeId());
	}

	@Test
	void keepsOrdinaryCheckpointsInBareFormat() throws Exception {
		MysqlSaver saver = saver(false);
		String threadId = thread();

		String id = saver.put(config(threadId), checkpoint("plain", null)).checkPointId().orElseThrow();

		assertNotEquals(VERSIONED_PREFIX, storedPayload(id)[0],
				"ordinary checkpoints stay in the bare format so the previous code can still read them");
		Checkpoint loaded = saver.get(config(threadId)).orElseThrow();
		assertEquals("plain", loaded.getState().get("value"));
		assertTrue(loaded.runtimeData().isEmpty());
	}

	@Test
	void keepsCheckpointsWithOmittableRuntimeHintsInBareFormat() throws Exception {
		MysqlSaver saver = saver(false);
		String threadId = thread();
		// Runtime hints the bare format is allowed to drop must not switch the format
		Map<String, Object> runtime = Map.of(GraphRunnerContext.BRANCH_WRITES, Map.of());
		assertTrue(GraphRunnerContext.canWriteBareCheckpoint(runtime));

		String id = saver.put(config(threadId), checkpoint("branching", runtime)).checkPointId().orElseThrow();

		assertNotEquals(VERSIONED_PREFIX, storedPayload(id)[0]);
		assertEquals("branching", saver.get(config(threadId)).orElseThrow().getState().get("value"));
	}

	@Test
	void readsBareAndVersionedCheckpointsOfTheSameThread() throws Exception {
		MysqlSaver saver = saver(false);
		String threadId = thread();
		String first = saver.put(config(threadId), checkpoint("one", null)).checkPointId().orElseThrow();
		String second = saver.put(config(threadId), checkpoint("two", pendingInterruption())).checkPointId().orElseThrow();
		String third = saver.put(config(threadId), checkpoint("three", null)).checkPointId().orElseThrow();

		assertEquals(third, saver.get(config(threadId)).orElseThrow().getId());
		Map<String, Checkpoint> byId = new LinkedHashMap<>();
		saver.list(config(threadId)).forEach(loaded -> byId.put(loaded.getId(), loaded));
		// history comes back newest first
		assertEquals(List.of(third, second, first), List.copyOf(byId.keySet()));
		assertTrue(byId.get(first).runtimeData().isEmpty());
		assertEquals(pendingInterruption(), byId.get(second).runtimeData());
		assertTrue(byId.get(third).runtimeData().isEmpty());
		assertEquals("three", byId.get(third).getState().get("value"));
	}

	@Test
	void versionedPayloadSurvivesCompression() throws Exception {
		MysqlSaver saver = saver(true);
		String threadId = thread();

		String id = saver.put(config(threadId), checkpoint("compressed-interrupt", pendingInterruption()))
				.checkPointId().orElseThrow();

		assertEquals((byte) 0x1f, storedPayload(id)[0], "payload is gzipped above the threshold");
		Checkpoint loaded = saver.get(config(threadId)).orElseThrow();
		assertEquals("compressed-interrupt", loaded.getState().get("value"));
		assertEquals(pendingInterruption(), loaded.runtimeData());
	}

	@Test
	void replacingAnInterruptCheckpointKeepsTheFormat() throws Exception {
		MysqlSaver saver = saver(false);
		String threadId = thread();
		String id = saver.put(config(threadId), checkpoint("before", null)).checkPointId().orElseThrow();

		// The graph updates the latest checkpoint in place when the node has not changed
		saver.put(config(threadId, id), checkpoint("before", pendingInterruption()));

		assertEquals(VERSIONED_PREFIX, storedPayload(id)[0]);
		assertEquals(pendingInterruption(), saver.get(config(threadId)).orElseThrow().runtimeData());
	}

}
