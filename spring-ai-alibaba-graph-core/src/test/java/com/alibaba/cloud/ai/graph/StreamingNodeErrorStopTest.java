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
package com.alibaba.cloud.ai.graph;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.Generation;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.alibaba.cloud.ai.graph.StateGraph.END;
import static com.alibaba.cloud.ai.graph.StateGraph.START;
import static com.alibaba.cloud.ai.graph.action.AsyncNodeActionWithConfig.node_async;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A streaming node that fails must stop the graph (2026-12-07).
 * <p>
 * The error of an embedded stream is delivered as an error response. The node did not finish, so the graph
 * must not treat it as a completed step and move on to the next node. It used to continue with whatever
 * state existed: when a model call kept failing, the graph went back to the tool node, ran the pending
 * tool calls again, failed again, and never stopped.
 * </p>
 *
 * @author wangbolin
 * @date 2026-12-07
 */
class StreamingNodeErrorStopTest {

	private static ChatResponse chunk(String text) {
		return new ChatResponse(List.of(new Generation(new AssistantMessage(text))));
	}

	/** START → 流式节点（它内嵌的流会出错）→ after → END */
	private static CompiledGraph failingStreamingGraph(Flux<?> stream, AtomicInteger afterRuns) throws Exception {
		StateGraph graph = new StateGraph(new KeyStrategyFactoryBuilder().defaultStrategy(KeyStrategy.REPLACE).build())
			.addEdge(START, "stream_node")
			.addNode("stream_node", node_async((state, config) -> Map.of("text", stream)))
			.addEdge("stream_node", "after")
			.addNode("after", node_async((state, config) -> {
				afterRuns.incrementAndGet();
				return Map.of("after", "ran");
			}))
			.addEdge("after", END);
		return graph.compile();
	}

	/** 某个节点产出的分片数（非收尾、非出错的响应里，节点名对得上的输出） */
	private static long outputsOf(String nodeId, List<GraphResponse<NodeOutput>> responses) {
		return responses.stream()
			.filter(r -> !r.isError() && !r.isDone())
			.filter(r -> r.getOutput() != null && r.getOutput().isDone() && !r.getOutput().isCompletedExceptionally())
			.map(r -> (NodeOutput) r.getOutput().join())
			.filter(output -> nodeId.equals(output.node()))
			.count();
	}

	/** 每条响应的摘要：数据 / 收尾 / 出错 */
	private static String describe(List<GraphResponse<NodeOutput>> responses) {
		return responses.stream()
			.map(r -> r.isDone() ? "done" : r.isError() ? "error" : "data")
			.collect(java.util.stream.Collectors.joining(", "));
	}

	@Test
	@DisplayName("流式节点先出了几片再出错：错误响应之后不补收尾信号，也不走下一个节点")
	void stopsAfterAnErrorThatFollowsChunks() throws Exception {
		AtomicInteger afterRuns = new AtomicInteger();
		CompiledGraph app = failingStreamingGraph(
				Flux.concat(Flux.just(chunk("a"), chunk("b")), Flux.error(new RuntimeException("model down"))),
				afterRuns);

		List<GraphResponse<NodeOutput>> responses = app
			.graphResponseStream(Map.of(), RunnableConfig.builder().threadId("stop-after-chunks").build())
			.collectList()
			.block();

		assertTrue(responses.get(responses.size() - 1).isError(), "最后一条应是错误响应: " + responses);
		assertEquals(2, outputsOf("stream_node", responses),
				"出错之前已经产出的分片照常交付: " + describe(responses));
		assertEquals(0, afterRuns.get(), "出错后不再走下一个节点");
		assertTrue(responses.stream().noneMatch(GraphResponse::isDone), "出错的节点没有执行完毕，不补收尾信号");
	}

	@Test
	@DisplayName("流式节点第一片都没出就出错：同样出错即止")
	void stopsWhenTheStreamFailsBeforeAnyChunk() throws Exception {
		AtomicInteger afterRuns = new AtomicInteger();
		CompiledGraph app = failingStreamingGraph(Flux.error(new RuntimeException("model down")), afterRuns);

		List<GraphResponse<NodeOutput>> responses = app
			.graphResponseStream(Map.of(), RunnableConfig.builder().threadId("stop-at-once").build())
			.collectList()
			.block();

		// 起始节点的产出 + 那一条错误响应，之后什么都没有
		assertEquals("data, error", describe(responses));
		assertTrue(responses.get(1).isError());
		assertEquals(0, afterRuns.get(), "出错后不再走下一个节点");
	}

}
