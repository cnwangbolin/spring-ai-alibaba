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
package com.alibaba.cloud.ai.graph.agent.hooks.hip;

import com.alibaba.cloud.ai.graph.CompileConfig;
import com.alibaba.cloud.ai.graph.CompiledGraph;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.KeyStrategy;
import com.alibaba.cloud.ai.graph.KeyStrategyFactoryBuilder;
import com.alibaba.cloud.ai.graph.NodeOutput;
import com.alibaba.cloud.ai.graph.RunnableConfig;
import com.alibaba.cloud.ai.graph.StateGraph;
import com.alibaba.cloud.ai.graph.action.InterruptionMetadata;
import com.alibaba.cloud.ai.graph.agent.hook.hip.HumanInTheLoopHook;
import com.alibaba.cloud.ai.graph.agent.node.AgentToolNode;
import com.alibaba.cloud.ai.graph.checkpoint.Checkpoint;
import com.alibaba.cloud.ai.graph.checkpoint.config.SaverConfig;
import com.alibaba.cloud.ai.graph.checkpoint.savers.MemorySaver;
import com.alibaba.cloud.ai.graph.state.strategy.AppendStrategy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.chat.messages.ToolResponseMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.definition.ToolDefinition;
import org.springframework.ai.tool.execution.DefaultToolExecutionExceptionProcessor;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.alibaba.cloud.ai.graph.StateGraph.END;
import static com.alibaba.cloud.ai.graph.StateGraph.START;
import static com.alibaba.cloud.ai.graph.action.AsyncNodeActionWithConfig.node_async;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Rejection in the human-in-the-loop hook must keep the rejected tool call from being executed.
 * <p>
 * The hook records a rejection as a tool response for the rejected call. The tool node only executes the
 * calls that have no response yet, so the rejected one is skipped while the approved ones in the same
 * assistant message still run. No model is needed: the assistant message with the tool calls is the input,
 * the graph stops at the hook, and the second run resumes with the feedback.
 * </p>
 *
 * @author wangbolin
 * @date 2026-12-07
 */
class HumanInTheLoopRejectionTest {

	private static final String THREAD_ID = "hitl-rejection-test";

	private static ToolCallback countingTool(String name, AtomicInteger executions) {
		return new ToolCallback() {
			@Override
			public ToolDefinition getToolDefinition() {
				return ToolDefinition.builder()
					.name(name)
					.description("counts how often it is executed")
					.inputSchema("{\"type\":\"object\"}")
					.build();
			}

			@Override
			public String call(String toolInput) {
				executions.incrementAndGet();
				return "result of " + name;
			}
		};
	}

	private static InterruptionMetadata.ToolFeedback feedback(String id, String toolName,
			InterruptionMetadata.ToolFeedback.FeedbackResult result) {
		return InterruptionMetadata.ToolFeedback.builder()
			.id(id)
			.name(toolName)
			.arguments("{}")
			.result(result)
			.description(result == InterruptionMetadata.ToolFeedback.FeedbackResult.REJECTED ? "user declined" : null)
			.build();
	}

	private static AssistantMessage assistantWithToolCalls() {
		return AssistantMessage.builder()
			.content("")
			.toolCalls(List.of(new AssistantMessage.ToolCall("call_approved", "function", "approvedTool", "{}"),
					new AssistantMessage.ToolCall("call_rejected", "function", "rejectedTool", "{}")))
			.build();
	}

	@Test
	@DisplayName("续跑时一个批准、一个拒绝：批准的执行一次，被拒绝的不执行，两个调用都带工具结果")
	void rejectedToolCallIsNotExecutedAfterResume() throws Exception {
		AtomicInteger approvedExecutions = new AtomicInteger();
		AtomicInteger rejectedExecutions = new AtomicInteger();
		MemorySaver saver = new MemorySaver();
		StateGraph graph = new StateGraph(new KeyStrategyFactoryBuilder()
			.addStrategy("messages", new AppendStrategy())
			.defaultStrategy(KeyStrategy.REPLACE)
			.build())
			.addNode("HITL", HumanInTheLoopHook.builder()
				.approvalOn("approvedTool", "needs approval")
				.approvalOn("rejectedTool", "needs approval")
				.build())
			.addNode("tools", node_async(AgentToolNode.builder()
				.agentName("rejection-test")
				.toolCallbacks(List.of(countingTool("approvedTool", approvedExecutions),
						countingTool("rejectedTool", rejectedExecutions)))
				.toolExecutionExceptionProcessor(DefaultToolExecutionExceptionProcessor.builder()
					.alwaysThrow(false)
					.build())
				.build()))
			.addEdge(START, "HITL")
			.addEdge("HITL", "tools")
			.addEdge("tools", END);
		CompiledGraph app = graph.compile(CompileConfig.builder()
			.saverConfig(SaverConfig.builder().register(saver).build())
			.build());
		RunnableConfig config = RunnableConfig.builder().threadId(THREAD_ID).build();

		// 第一段：停在审批上，工具都还没执行
		List<GraphResponse<NodeOutput>> firstRun = app
			.graphResponseStream(Map.of("messages", List.of(new UserMessage("hi"), assistantWithToolCalls())), config)
			.collectList()
			.block();
		GraphResponse<NodeOutput> stop = firstRun.get(firstRun.size() - 1);
		assertTrue(stop.isDone(), "第一段应停在审批上");
		InterruptionMetadata interruption = (InterruptionMetadata) stop.resultValue().orElseThrow();
		assertEquals(2, interruption.toolFeedbacks().size(), "两个工具都需要审批");
		assertEquals(0, approvedExecutions.get());
		assertEquals(0, rejectedExecutions.get());

		// 第二段：带审批结果续跑
		InterruptionMetadata decisions = InterruptionMetadata.builder()
			.addToolFeedback(feedback("call_approved", "approvedTool",
					InterruptionMetadata.ToolFeedback.FeedbackResult.APPROVED))
			.addToolFeedback(feedback("call_rejected", "rejectedTool",
					InterruptionMetadata.ToolFeedback.FeedbackResult.REJECTED))
			.build();
		RunnableConfig resumeConfig = RunnableConfig.builder()
			.threadId(THREAD_ID)
			.addMetadata(RunnableConfig.HUMAN_FEEDBACK_METADATA_KEY, decisions)
			.build();
		List<GraphResponse<NodeOutput>> resumed = app.graphResponseStream((Map<String, Object>) null, resumeConfig)
			.collectList()
			.block();

		assertTrue(resumed.stream().noneMatch(GraphResponse::isError), "续跑不应出错: " + resumed);
		assertEquals(1, approvedExecutions.get(), "批准的调用执行一次");
		assertEquals(0, rejectedExecutions.get(), "被拒绝的调用不能执行");

		// 两个调用都带工具结果：批准的是工具的真实结果，拒绝的是回给模型的拒绝说明
		Checkpoint last = saver.get(resumeConfig).orElseThrow(() -> new AssertionError("续跑后应有检查点"));
		List<Message> messages = (List<Message>) last.getState().get("messages");
		ToolResponseMessage toolResponses = (ToolResponseMessage) messages.get(messages.size() - 1);
		Set<String> idsWithResponse = toolResponses.getResponses()
			.stream()
			.map(ToolResponseMessage.ToolResponse::id)
			.collect(Collectors.toSet());
		assertEquals(Set.of("call_approved", "call_rejected"), idsWithResponse);
		ToolResponseMessage.ToolResponse rejectedReceipt = toolResponses.getResponses()
			.stream()
			.filter(r -> "call_rejected".equals(r.id()))
			.findFirst()
			.orElseThrow();
		assertFalse(rejectedReceipt.responseData().contains("result of rejectedTool"),
				"被拒绝的调用拿到的应是拒绝说明，而不是工具的执行结果: " + rejectedReceipt.responseData());
		assertTrue(rejectedReceipt.responseData().contains("user declined"), rejectedReceipt.responseData());
	}

}
