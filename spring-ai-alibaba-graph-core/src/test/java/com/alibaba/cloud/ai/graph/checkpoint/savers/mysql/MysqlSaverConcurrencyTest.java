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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.mysql.cj.jdbc.MysqlDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.EnabledIfDockerAvailable;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Several saver instances (one per application replica) saving checkpoints of different
 * threads at the same time must not deadlock.
 * <p>
 * Background (production incident, 2026-11-27). Two statements deadlocked on concurrent
 * saves: the checkpoint insert was an {@code INSERT ... SELECT} over the whole thread
 * table, taking shared locks on every row it read while holding the exclusive lock on its
 * own thread row; and a checkpoint update that changed the row's id rewrote the primary
 * key, which made concurrent saves block each other through the unique sequence index.
 * Both are gone, which the first test pins down: it must get through without a single
 * retry. Inserting into a unique index right after the old entry was deleted is the one
 * case InnoDB still reports as a deadlock; the saver repeats that transaction, which the
 * second test pins down.
 * </p>
 */
@EnabledIfDockerAvailable
@EnabledIf(value = "isCI", disabledReason = "this test is designed to run only in the GitHub CI environment.")
@Testcontainers
public class MysqlSaverConcurrencyTest {

	private static boolean isCI() {
		return "true".equalsIgnoreCase(System.getProperty("CI", System.getenv("CI")));
	}

	protected static final String MYSQL_IMAGE_NAME = "mysql:8.0";

	protected static MysqlDataSource DATA_SOURCE;

	protected static MySQLContainer<?> mysqlContainer;

	@BeforeAll
	public static void setup() {
		try {
			DATA_SOURCE = new MysqlDataSource();
			String urlFromEnv = System.getenv("MYSQL_JDBC_URL");

			if (urlFromEnv == null) {
				@SuppressWarnings("resource")
				MySQLContainer<?> container = new MySQLContainer<>(MYSQL_IMAGE_NAME)
					.withDatabaseName("testdb")
					.withUsername("testuser")
					.withPassword("testpwd");
				container.start();
				mysqlContainer = container;

				initDataSource(DATA_SOURCE, mysqlContainer.getJdbcUrl(), mysqlContainer.getUsername(),
						mysqlContainer.getPassword());
			}
			else {
				initDataSource(DATA_SOURCE, urlFromEnv, System.getenv("MYSQL_JDBC_USER"),
						System.getenv("MYSQL_JDBC_PASSWORD"));
			}
		}
		catch (Exception exception) {
			throw new AssertionError(exception);
		}
	}

	@AfterAll
	public static void tearDown() {
		if (mysqlContainer != null) {
			mysqlContainer.close();
		}
	}

	static void initDataSource(MysqlDataSource dataSource, String url, String username, String password) {
		dataSource.setURL(url);
		dataSource.setUser(username);
		dataSource.setPassword(password);
	}

	private static RunnableConfig config(String threadName) {
		return RunnableConfig.builder().threadId(threadName).build();
	}

	private static RunnableConfig config(String threadName, String checkpointId) {
		return RunnableConfig.builder().threadId(threadName).checkPointId(checkpointId).build();
	}

	private static Checkpoint checkpoint(String id, String value) {
		Checkpoint.Builder builder = Checkpoint.builder()
			.nodeId("agent_1")
			.nextNodeId(StateGraph.END)
			.state(Map.of("value", value));
		if (id != null) {
			builder.id(id);
		}
		return builder.build();
	}

	/**
	 * Runs the life of a thread once per round and replica: the first checkpoint, a later
	 * checkpoint, then release.
	 * @param reuseThreadName whether every round runs under the same thread name
	 * @param newIdOnUpdate whether the later checkpoint gets a new id (the graph engine
	 * keeps the id when it updates state)
	 */
	private void runConcurrently(boolean reuseThreadName, boolean newIdOnUpdate) throws Exception {
		// One saver per "replica": an instance serializes its own calls with a JVM lock, so
		// the contention that matters is between instances, like several application pods.
		int replicas = 8;
		int rounds = 15;
		MysqlSaver[] savers = new MysqlSaver[replicas];
		for (int i = 0; i < replicas; i++) {
			savers[i] = MysqlSaver.builder()
				.createOption(i == 0 ? CreateOption.CREATE_OR_REPLACE : CreateOption.CREATE_IF_NOT_EXISTS)
				// The KLD behaviour under test lives in the two-table storage, so the saver is pinned
				// to it; a fresh database would otherwise activate managed checkpoints.
				.managedCheckpoints(false)
				.dataSource(DATA_SOURCE)
				.build();
		}

		ExecutorService executor = Executors.newFixedThreadPool(replicas);
		CountDownLatch start = new CountDownLatch(1);
		List<Future<Void>> results = new ArrayList<>();
		try {
			for (int i = 0; i < replicas; i++) {
				MysqlSaver saver = savers[i];
				String replicaThreadName = "concurrent-thread-" + i;
				results.add(executor.submit(() -> {
					start.await();
					for (int round = 0; round < rounds; round++) {
						String threadName = reuseThreadName ? replicaThreadName : replicaThreadName + "-" + round;
						String firstCheckpointId = saver.put(config(threadName), checkpoint(null, "first-" + round))
							.checkPointId()
							.orElseThrow();
						String laterCheckpointId = newIdOnUpdate ? null : firstCheckpointId;
						saver.put(config(threadName, firstCheckpointId), checkpoint(laterCheckpointId, "second-" + round));
						saver.release(config(threadName));
					}
					return null;
				}));
			}
			start.countDown();
			// A deadlock the saver cannot absorb surfaces here as an ExecutionException
			// caused by "Unable to insert checkpoint" / "Unable to update checkpoint".
			for (Future<Void> result : results) {
				result.get(120, TimeUnit.SECONDS);
			}
		}
		finally {
			executor.shutdownNow();
		}

		try (Connection connection = DATA_SOURCE.getConnection();
				Statement statement = connection.createStatement();
				ResultSet resultSet = statement
					.executeQuery("SELECT COUNT(*), SUM(is_released = TRUE) FROM GRAPH_THREAD")) {
			assertTrue(resultSet.next());
			assertEquals(replicas * rounds, resultSet.getInt(1), "one thread row per run");
			assertEquals(replicas * rounds, resultSet.getInt(2), "every run released its thread");
		}
	}

	@Test
	public void concurrentReplicasSaveAndReleaseThreadsWithoutDeadlocking() throws Exception {
		// A fresh thread name per run and updates that keep the checkpoint id are what the
		// graph engine does; nothing in this workload may deadlock, so not a single
		// transaction may have to be repeated.
		int retriesBefore = MysqlSaver.DEADLOCK_RETRIES.get();

		runConcurrently(false, false);

		assertEquals(retriesBefore, MysqlSaver.DEADLOCK_RETRIES.get(), "no save may run into a deadlock");
	}

	@Test
	public void concurrentReplicasReusingThreadNamesAndChangingCheckpointIdsStillSucceed() throws Exception {
		// Both re-using a name right after it was released and re-inserting a checkpoint
		// under a new id insert into a unique index whose old entry was just deleted; that
		// races InnoDB's purge, MySQL reports it as a deadlock and the saver repeats the
		// transaction. Every run must still end up released.
		runConcurrently(true, true);
	}

	@Test
	public void initTablesCreatesIndexOnThreadName() throws Exception {
		MysqlSaver.builder().createOption(CreateOption.CREATE_IF_NOT_EXISTS).managedCheckpoints(false).dataSource(DATA_SOURCE).build();

		// Every statement of this saver looks threads up by thread_name; without an index
		// those lookups scan (and lock) the whole table.
		try (Connection connection = DATA_SOURCE.getConnection();
				Statement statement = connection.createStatement();
				ResultSet resultSet = statement
					.executeQuery("SHOW INDEX FROM GRAPH_THREAD WHERE Key_name = 'IDX_GRAPH_THREAD_NAME'")) {
			assertTrue(resultSet.next(), "IDX_GRAPH_THREAD_NAME must exist");
			assertEquals("thread_name", resultSet.getString("Column_name"));
		}
	}

	@Test
	public void updatesKeepTheCheckpointInPlace() throws Exception {
		var saver = MysqlSaver.builder()
			.createOption(CreateOption.CREATE_OR_REPLACE)
			.managedCheckpoints(false)
			.dataSource(DATA_SOURCE)
			.maxCachedThreads(0)
			.build();
		String threadName = "update-in-place-thread";
		String firstId = saver.put(config(threadName), checkpoint(null, "first")).checkPointId().orElseThrow();
		String secondId = saver.put(config(threadName), checkpoint(null, "second")).checkPointId().orElseThrow();
		try (Connection connection = DATA_SOURCE.getConnection();
				PreparedStatement statement = connection
					.prepareStatement("UPDATE GRAPH_CHECKPOINT SET saved_at = '2026-01-01 00:00:00' WHERE checkpoint_id = ?")) {
			statement.setString(1, firstId);
			assertEquals(1, statement.executeUpdate());
		}

		// Same id: the row is updated where it is.
		saver.put(config(threadName, secondId), checkpoint(secondId, "second-updated"));
		assertEquals("second-updated", saver.get(config(threadName)).orElseThrow().getState().get("value"));

		// New id: the row is replaced, but keeps its place in the history and its saved_at.
		Checkpoint replacement = checkpoint(null, "first-updated");
		saver.put(config(threadName, firstId), replacement);
		assertEquals(List.of(secondId, replacement.getId()),
				saver.list(config(threadName)).stream().map(Checkpoint::getId).toList(),
				"the replacement keeps its place in the history");
		assertEquals(secondId, saver.get(config(threadName)).orElseThrow().getId(), "the newer checkpoint is still the latest");
		try (Connection connection = DATA_SOURCE.getConnection();
				PreparedStatement statement = connection.prepareStatement(
						"SELECT saved_at < NOW() - INTERVAL 1 DAY FROM GRAPH_CHECKPOINT WHERE checkpoint_id = ?")) {
			statement.setString(1, replacement.getId());
			try (ResultSet resultSet = statement.executeQuery()) {
				assertTrue(resultSet.next());
				assertTrue(resultSet.getBoolean(1), "saved_at of the replaced checkpoint is carried over");
			}
			statement.setString(1, secondId);
			try (ResultSet resultSet = statement.executeQuery()) {
				assertTrue(resultSet.next());
				assertFalse(resultSet.getBoolean(1), "saved_at of the updated-in-place checkpoint is untouched");
			}
		}
	}

}
