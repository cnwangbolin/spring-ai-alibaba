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
package com.alibaba.cloud.ai.graph.agent.node;

import com.alibaba.cloud.ai.graph.RunnableConfig;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.function.FunctionToolCallback;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Resuming a checkpoint replays the tool calls of the request that was interrupted. A tool the request
 * only had through an advisor or interceptor (loaded on demand) has no stored binding; when the host
 * registers that tool on the agent before resuming (after the user's approval), the call must resolve.
 * A recorded binding still has to match, so a replaced implementation is never picked up.
 */
class RequestToolScopeResumeTest {

	/** Same value as the private marker key of {@link RequestToolScope}. */
	private static final String MARKER = "_REQUEST_TOOL_SCOPE_";

	private static final String AGENT = "apex-agent";

	record Input(String value) {
	}

	private static ToolCallback tool(String name, String description) {
		return FunctionToolCallback.builder(name, (Input input) -> "ok").description(description).inputType(Input.class)
			.build();
	}

	private static String binding(ToolCallback callback) throws Exception {
		Method method = RequestToolScope.class.getDeclaredMethod("binding", ToolCallback.class);
		method.setAccessible(true);
		return (String) method.invoke(null, callback);
	}

	/** A model message with tool calls, stamped the way {@code RequestToolScope.mark} stamps it. */
	private static AssistantMessage marked(Map<String, Object> bindings) {
		Map<String, Object> properties = new java.util.HashMap<>();
		properties.put(MARKER, Map.of("agent", AGENT, "key", "scope-of-the-interrupted-request", "bindings", bindings));
		return AssistantMessage.builder().content("").properties(properties)
				.toolCalls(List.of(new AssistantMessage.ToolCall("call-1", "function", "permission-grant", "{}")))
				.build();
	}

	@Test
	void resolvesToolRegisteredForTheResumeWhenNoBindingWasStored() throws Exception {
		AssistantMessage message = marked(Map.of());
		ToolCallback registeredForResume = tool("permission-grant", "grant access");

		// A fresh run: its context does not hold the scope of the interrupted request any more
		ToolCallback resolved = RequestToolScope.resolve(message, AGENT, "permission-grant",
				RunnableConfig.builder().build(), () -> registeredForResume);

		assertThat(resolved).isSameAs(registeredForResume);
	}

	@Test
	void keepsRejectingAReplacedImplementationOfABoundTool() throws Exception {
		ToolCallback original = tool("permission-grant", "grant access");
		AssistantMessage message = marked(Map.of("permission-grant", binding(original)));

		ToolCallback resolved = RequestToolScope.resolve(message, AGENT, "permission-grant",
				RunnableConfig.builder().build(), () -> tool("permission-grant", "grant access to everything"));

		assertThat(resolved).isNull();
	}

	@Test
	void resolvesTheSameImplementationOfABoundTool() throws Exception {
		ToolCallback original = tool("permission-grant", "grant access");
		AssistantMessage message = marked(Map.of("permission-grant", binding(original)));

		ToolCallback resolved = RequestToolScope.resolve(message, AGENT, "permission-grant",
				RunnableConfig.builder().build(), () -> original);

		assertThat(resolved).isSameAs(original);
	}

	@Test
	void staysUnavailableWhenNothingIsRegisteredForIt() {
		AssistantMessage message = marked(Map.of());

		ToolCallback resolved = RequestToolScope.resolve(message, AGENT, "permission-grant",
				RunnableConfig.builder().build(), () -> null);

		assertThat(resolved).isNull();
	}

}
