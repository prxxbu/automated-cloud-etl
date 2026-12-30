"""Check a local ETL metrics snapshot without starting Spark."""
import argparse
import json
from pathlib import Path


def assess(metrics: dict, max_reject_rate: float) -> dict:
    """Validate row reconciliation and evaluate a configurable rejection budget."""
    if not 0 <= max_reject_rate <= 1:
        raise ValueError("max_reject_rate must be between 0 and 1")
    keys = ("input_rows", "clean_rows", "rejected_rows")
    if any(type(metrics.get(k)) is not int or metrics[k] < 0 for k in keys):
        raise ValueError("Expected non-negative integer row counts")
    total, clean, rejected = (metrics[k] for k in keys)
    if total != clean + rejected:
        raise ValueError("Input rows do not reconcile with clean and rejected rows")
    rate = rejected / total if total else 0.0
    return {**{k: metrics[k] for k in keys}, "rejection_rate": rate,
            "max_rejection_rate": max_reject_rate,
            "passed": bool(clean > 0 and rate <= max_reject_rate)}


def read_metrics(directory: Path) -> dict:
    """Read the single-row JSON snapshot emitted by the ETL metrics writer."""
    rows = [json.loads(line) for path in sorted(directory.glob("part-*.json"))
            for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if len(rows) != 1 or not isinstance(rows[0], dict):
        raise ValueError("Expected exactly one metrics record")
    return rows[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--max-reject-rate", type=float, default=0.50)
    args = parser.parse_args()
    try:
        result = assess(read_metrics(args.output / "metrics"), args.max_reject_rate)
    except (ValueError, OSError) as exc:
        parser.exit(2, f"Invalid metrics: {exc}\n")
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
