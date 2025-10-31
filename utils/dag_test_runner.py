"""Lightweight functional DAG runner for module-defined Airflow DAGs.

Adapts to two common task callable styles:
- Pipeline style: def extract(data, context=...) -> out
- Airflow-style:  def extract(**context) and pull/push via XCom (not emulated here)

For functional tests, prefer pipeline-friendly callables (accepting a positional
data argument). If a callable expects a positional argument, the runner will pass
the previous task's output; for the first task, it will pass test_input.
If a callable only accepts keyword arguments (e.g., **context), the runner will
invoke it with context only.
"""

from importlib import import_module
import inspect
from typing import Any


class DAGTestRunner:
    def __init__(self, dag_module, dag_name):
        self.dag_module = dag_module
        self.dag_name = dag_name

    def _call_task(self, func, data, context):
        sig = inspect.signature(func)
        params = sig.parameters
        # Determine if function accepts a positional data argument
        accepts_data = any(
            p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            and name not in ("self",)
            for name, p in params.items()
        )
        # Determine if function accepts a 'context' kwarg or **kwargs
        accepts_context_kw = ("context" in params) or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
        args = []
        kwargs = {}
        if accepts_data:
            args.append(data)
        if accepts_context_kw:
            kwargs["context"] = context
        return func(*args, **kwargs)

    def run(self, test_input=None, expected_output=None):
        module = import_module(self.dag_module)
        dag = getattr(module, self.dag_name)

        # Prefer topological order if available
        tasks = list(getattr(dag, "topological_sort", lambda: dag.tasks)())
        context = {"test_mode": True, "test_input": test_input}
        data = test_input

        # run each task sequentially, passing outputs
        for task in tasks:
            func = task.python_callable
            data = self._call_task(func, data, context)

        # compare to expected result if provided (with numeric rounding tolerance)
        if expected_output is not None:
            def _normalize_numbers(obj: Any, ndigits: int = 2) -> Any:
                if isinstance(obj, float):
                    return round(obj, ndigits)
                if isinstance(obj, list):
                    return [_normalize_numbers(x, ndigits) for x in obj]
                if isinstance(obj, tuple):
                    return tuple(_normalize_numbers(x, ndigits) for x in obj)
                if isinstance(obj, dict):
                    return {k: _normalize_numbers(v, ndigits) for k, v in obj.items()}
                return obj

            actual_norm = _normalize_numbers(data)
            expected_norm = _normalize_numbers(expected_output)
            if actual_norm == expected_norm:
                print("✅ TEST PASSED")
            else:
                print("❌ TEST FAILED (after rounding)")
                print("Expected:", expected_norm)
                print("Got:", actual_norm)

        return data