"""All tests for mini-langgraph."""
import sys
sys.path.insert(0, '/Users/gechunfa1/Documents/ai-code/mini-langgraph')

from mini_langgraph.graph import StateGraph
from mini_langgraph.checkpoint import MemorySaver
from mini_langgraph.errors import GraphInterrupt
from mini_langgraph.types import Send
from mini_langgraph.pregel.read import interrupt

tests = []
def test(name, fn):
    try:
        fn()
        print(f"  PASS: {name}")
        tests.append(True)
    except Exception as e:
        print(f"  FAIL: {name}: {e}")
        tests.append(False)

print("=== Conditional Edge Tests ===")

def t_ce1():
    def route(state):
        return 'low' if state.get('x', 0) < 5 else 'high'
    g = StateGraph(dict)
    g.add_node('router', lambda s: {'x': s.get('x', 0) + 1})
    g.add_node('low', lambda s: {'low': True})
    g.add_node('high', lambda s: {'high': True})
    g.add_conditional_edges('router', route)
    g.set_entry_point('router')
    result = g.compile().invoke({'x': 0})
    assert result.get('low') == True

def t_ce2():
    def route(state):
        return 'low' if state.get('x', 0) < 5 else 'high'
    g = StateGraph(dict)
    g.add_node('router', lambda s: {'x': s.get('x', 0) + 1})
    g.add_node('low', lambda s: {'low': True})
    g.add_node('high', lambda s: {'high': True})
    g.add_conditional_edges('router', route)
    g.set_entry_point('router')
    result = g.compile().invoke({'x': 10})
    assert result.get('high') == True

def t_ce3():
    results = []
    def fanout(state):
        return ['b', 'c']
    g = StateGraph(dict)
    g.add_node('a', lambda s: {'x': 1})
    g.add_node('b', lambda s: results.append(('b', s.copy())))
    g.add_node('c', lambda s: results.append(('c', s.copy())))
    g.add_conditional_edges('a', fanout)
    g.set_entry_point('a')
    g.compile().invoke({})
    assert ('b', {'x': 1}) in results
    assert ('c', {'x': 1}) in results

def t_ce4():
    def route(state):
        return None
    g = StateGraph(dict)
    g.add_node('a', lambda s: {'a': 1})
    g.add_node('b', lambda s: {'b': 2})
    g.add_conditional_edges('a', route)
    g.set_entry_point('a')
    result = g.compile().invoke({})
    assert result.get('a') == 1
    assert 'b' not in result

def t_ce5():
    def route(state):
        return 'DEST_LOW'
    g = StateGraph(dict)
    g.add_node('a', lambda s: {'x': 1})
    g.add_node('low', lambda s: {'low': True})
    g.add_conditional_edges('a', route, path_map={'DEST_LOW': 'low'})
    g.set_entry_point('a')
    result = g.compile().invoke({})
    assert result.get('low') == True

def t_ce6():
    def route_b(state):
        return 'd'
    results = []
    g = StateGraph(dict)
    g.add_node('a', lambda s: {'a': 1})
    g.add_node('b', lambda s: {'b': 1})
    g.add_node('c', lambda s: results.append('c'))
    g.add_node('d', lambda s: results.append('d'))
    g.add_edge('a', 'b')
    g.add_edge('b', 'c')
    g.add_conditional_edges('b', route_b)
    g.set_entry_point('a')
    g.compile().invoke({})
    assert 'c' not in results
    assert 'd' in results

test("T-CE1: condition -> low", t_ce1)
test("T-CE2: condition -> high", t_ce2)
test("T-CE3: condition returns list (fan-out)", t_ce3)
test("T-CE4: condition returns None (stop)", t_ce4)
test("T-CE5: condition with path_map", t_ce5)
test("T-CE6: conditional overrides static edge", t_ce6)

print("\n=== Regression: Original 11 Tests ===")

def t1():
    def n(s): return {'n': s.get('x', 0) + 1}
    g = StateGraph(dict); g.add_node('n', n); g.set_entry_point('n')
    result = g.compile().invoke({'x': 0})
    assert result.get('n') == 1

def t2():
    def a(s): return {'a': s.get('x', 0) + 1}
    def b(s): return {'b': s.get('a', 0) + 10}
    g = StateGraph(dict); g.add_node('a', a); g.add_node('b', b); g.add_edge('a', 'b'); g.set_entry_point('a')
    result = g.compile().invoke({'x': 0})
    assert result.get('a') == 1 and result.get('b') == 11

def t3():
    vals = []
    def a(s): vals.append('a'); return {'a': 1}
    def b(s): vals.append('b'); return {'b': 2}
    def c(s): vals.append('c'); return {'c': 3}
    g = StateGraph(dict)
    g.add_node('a', a); g.add_node('b', b); g.add_node('c', c)
    g.add_edge('a', 'b'); g.add_edge('a', 'c'); g.set_entry_point('a')
    g.compile().invoke({})
    assert 'a' in vals and 'b' in vals and 'c' in vals

def t4():
    vals = []
    def a(s): vals.append('a'); return {'a': 1}
    def b(s): vals.append('b'); return {'b': s.get('a', 0) + 10}
    def c(s): vals.append('c'); return {'c': s.get('b', 0) + 100}
    g = StateGraph(dict)
    g.add_node('a', a); g.add_node('b', b); g.add_node('c', c)
    g.add_edge('a', 'b'); g.add_edge('b', 'c'); g.set_entry_point('a')
    g.compile().invoke({})
    assert vals == ['a', 'b', 'c']

def t5():
    def n(s): return {'n': True}
    g = StateGraph(dict); g.add_node('n', n); g.set_entry_point('n')
    graph = g.compile(checkpointer=MemorySaver())
    config = {'configurable': {'thread_id': 't5'}}
    graph.invoke({'x': 1}, config)
    state = graph.get_state(config)
    root = state.state.get('__root__', {})
    assert root.get('n') == True

def t6():
    vals = []
    def a(s): vals.append(1); return {'v': 1}
    def b(s): vals.append(10); return {'v': s.get('v', 0) + 10}
    def c(s): vals.append(100); return {'v': s.get('v', 0) + 100}
    g = StateGraph(dict)
    g.add_node('a', a); g.add_node('b', b); g.add_node('c', c)
    g.add_edge('a', 'b'); g.add_edge('b', 'c'); g.set_entry_point('a')
    result = g.compile().invoke({})
    assert vals == [1, 10, 100] and result.get('v') == 111

def t7():
    logs = []
    def n(s): logs.append(s); interrupt('pause'); return {'n': True}
    g = StateGraph(dict); g.add_node('n', n); g.set_entry_point('n')
    graph = g.compile(checkpointer=MemorySaver())
    config = {'configurable': {'thread_id': 't7'}}
    try:
        graph.invoke({'x': 1}, config); assert False
    except GraphInterrupt as e:
        assert 'pause' in str(e.interrupts[0].value)
    assert len(logs) == 1

def t8():
    def n(s): return {'x': 1}
    g = StateGraph(dict); g.add_node('n', n); g.set_entry_point('n')
    graph = g.compile()
    try:
        graph.invoke({'x': 1}, recursion_limit=0); assert False
    except Exception as e:
        assert 'recursion' in str(e).lower()

def t9():
    vals = []
    def src(s): vals.append(('src', s.get('v'))); return {'v': 1}
    def left(s): vals.append(('L', s.get('v'))); return {'L': s.get('v', 0)*2}
    def right(s): vals.append(('R', s.get('v'))); return {'R': s.get('v', 0)*3}
    def sink(s): vals.append(('sink', s.get('L'), s.get('R')))
    g = StateGraph(dict)
    g.add_node('src', src); g.add_node('left', left); g.add_node('right', right); g.add_node('sink', sink)
    g.add_edge('src', 'left'); g.add_edge('src', 'right'); g.add_edge('left', 'sink'); g.add_edge('right', 'sink')
    g.set_entry_point('src')
    g.compile().invoke({})
    assert vals == [('src', None), ('L', 1), ('R', 1), ('sink', 2, 3)]

def t10():
    def n(s): return {'n': True}
    g = StateGraph(dict); g.add_node('n', n); g.set_entry_point('n')
    graph = g.compile(checkpointer=MemorySaver())
    config = {'configurable': {'thread_id': 't10'}}
    graph.invoke({'x': 1}, config)
    graph.update_state(config, {'y': 2})
    state = graph.get_state(config)
    root = state.state.get('__root__', {})
    assert root.get('y') == 2, f'got {state.state}'

def t11():
    results = []
    def na(s): return [Send('nb', {'a': 'yes'}), Send('nc', {'c': 'yes'})]
    def nb(s): results.append(('b', s.copy())); return {}
    def nc(s): results.append(('c', s.copy())); return {}
    g = StateGraph(dict)
    g.add_node('na', na); g.add_node('nb', nb); g.add_node('nc', nc)
    g.add_edge('na', 'nb'); g.add_edge('na', 'nc'); g.set_entry_point('na')
    g.compile().invoke({})
    assert ('b', {'a': 'yes', 'c': 'yes'}) in results
    assert ('c', {'a': 'yes', 'c': 'yes'}) in results

test("T1 single node reads input", t1)
test("T2 linear chain A->B", t2)
test("T3 branching A->B,C parallel", t3)
test("T4 BSP superstep ordering", t4)
test("T5 checkpointer save/restore", t5)
test("T6 sequential accumulation 1+10+100", t6)
test("T7 interrupt raises GraphInterrupt", t7)
test("T8 recursion limit enforced", t8)
test("T9 diamond src->L/R->sink", t9)
test("T10 update_state persists", t10)
test("T11 Send merges into shared state", t11)

print(f"\n====== SUMMARY: {sum(tests)}/{len(tests)} tests passed ======")
if all(tests):
    print("ALL TESTS PASS!")
else:
    print("SOME TESTS FAILED!")
    sys.exit(1)