"""
Frozen eval suite + CI gate for the DLQ triage agent.

Runs the diagnose step over golden.json and reports diagnosis accuracy (overall +
per label), wall-clock latency and, with the OpenAI backend, token usage. Exits
non-zero if accuracy drops below baseline.json's min_accuracy — gate CI on this.

  python evals/run_evals.py                      # offline heuristic backend
  DIAGNOSE_BACKEND=openai OPENAI_API_KEY=... python evals/run_evals.py
"""
from __future__ import annotations

import json
import sys
import time
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sluice_agent.config import AgentConfig       # noqa: E402
from sluice_agent.diagnose import diagnose          # noqa: E402

HERE = Path(__file__).resolve().parent


def main() -> int:
    golden = json.loads((HERE / "golden.json").read_text(encoding="utf-8"))
    baseline = json.loads((HERE / "baseline.json").read_text(encoding="utf-8"))
    cfg = AgentConfig()
    backend = cfg.resolved_backend()

    correct = 0
    per_label_total: dict[str, int] = defaultdict(int)
    per_label_correct: dict[str, int] = defaultdict(int)
    tokens = 0
    t0 = time.time()

    print(f"backend={backend} cases={len(golden)}\n")
    for case in golden:
        expected = case["expected_root_cause"]
        per_label_total[expected] += 1
        result = diagnose(cfg, case["dlq_event"])
        predicted = result.get("root_cause")
        ok = predicted == expected
        correct += ok
        per_label_correct[expected] += int(ok)
        usage = result.get("_usage") or {}
        tokens += (usage.get("prompt_tokens") or 0) + (usage.get("completion_tokens") or 0)
        flag = "ok " if ok else "MISS"
        print(f"  [{flag}] {case['name']:32s} expected={expected:18s} predicted={predicted}")

    elapsed = time.time() - t0
    accuracy = correct / len(golden) if golden else 0.0

    print("\nper-label accuracy:")
    for label in sorted(per_label_total):
        print(f"  {label:18s} {per_label_correct[label]}/{per_label_total[label]}")

    print(f"\naccuracy        : {accuracy:.3f} ({correct}/{len(golden)})")
    # Tool-call precision is 1.0 by construction: the model never selects tools — the
    # graph performs fixed read-only calls and the policy engine governs writes.
    print("tool_precision  : 1.000 (model does not select tools; policy-governed)")
    print(f"latency         : {elapsed:.2f}s total, {elapsed/len(golden):.3f}s/case")
    if backend == "openai":
        print(f"tokens          : {tokens} total")

    threshold = float(baseline.get("min_accuracy", 0.9))
    if accuracy < threshold:
        print(f"\nFAIL: accuracy {accuracy:.3f} < baseline {threshold:.3f}")
        return 1
    print(f"\nPASS: accuracy {accuracy:.3f} >= baseline {threshold:.3f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
