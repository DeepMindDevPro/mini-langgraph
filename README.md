# Mini-LangGraph

> 工业可用级别的 LangGraph 核心实现：Pregel 引擎 + Channels + Checkpoint + StateGraph DSL + ReAct Agent。

**零第三方依赖**（仅需 Python ≥ 3.10 标准库）。

## 核心特性

| 特性 | 说明 |
|------|------|
| **BSP 执行模型** | Plan → Execute → Update 三阶段，线程安全 |
| **6 种 Channel** | LastValue / BinaryOperatorAggregate / Topic / EphemeralValue / NamedBarrierValue |
| **TypedDict + Reducer** | `Annotated[T, operator.add]` 自动推导 Channel 语义 |
| **Durable Execution** | 每个 super-step 持久化 Checkpoint，进程崩溃可续跑 |
| **Human-in-the-Loop** | `interrupt()` + `Command(resume=...)` |
| **动态控制流** | `Send` fan-out、`Command(goto, update)` |
| **双持久化 Checkpointer** | `InMemorySaver`（开发） + `SqliteSaver`（生产） |
| **长期记忆 Store** | 命名空间 KV，跨会话持久化 |
| **节点级策略** | RetryPolicy（指数退避）+ TimeoutPolicy |
| **流式输出** | `values` / `updates` / `debug` 多模式 |
| **Prebuilt ReAct** | `create_react_agent` + `ToolNode` |

## 快速开始

```bash
pip install -e .
```

### 示例 1：简单线性图

```python
from typing import TypedDict, Annotated
from operator import add
from mini_langgraph import StateGraph

class State(TypedDict):
    value: int
    history: Annotated[list[int], add]

def double(state):
    return {"value": state["value"] * 2}

def add_ten(state):
    return {"value": state["value"] + 10}

graph = StateGraph(State)
graph.add_node("double", double)
graph.add_node("add_ten", add_ten)
graph.set_entry_point("double")
graph.add_edge("double", "add_ten")
graph.set_finish_point("add_ten")
app = graph.compile()

result = app.invoke({"value": 5, "history": []})
# result == {"value": 20, "history": [10, 20]}
```

### 示例 2：Fan-Out（并行执行）

```python
from mini_langgraph import Send

def splitter(state):
    return [
        Send("node_a", {"x": state["x"] + 1}),
        Send("node_b", {"x": state["x"] * 2}),
    ]
```

### 示例 3：Human-in-the-Loop

```python
from mini_langgraph import interrupt

def approve(state):
    if not state["approved"]:
        interrupt("need_approval")
    return {"result": "done"}

app = graph.compile(checkpointer=InMemorySaver())
config = {"thread_id": "s1"}
try:
    app.invoke({"approved": False}, config=config)
except GraphInterrupt:
    pass
app.invoke(None, config={"thread_id": "s1", "resume": True})
```

### 示例 4：ReAct Agent

```python
from mini_langgraph.prebuilt import create_react_agent

def my_llm(state):
    return {"content": "...", "tool_calls": []}

def calculator(input):
    return str(eval(input["expr"]))

app = create_react_agent(my_llm, [calculator])
result = app.invoke({"messages": [{"role": "user", "content": "2+2?"}]})
```

## 运行测试

```bash
pip install pytest pytest-asyncio
pytest tests/ -v
```