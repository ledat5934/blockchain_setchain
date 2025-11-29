import json
import pathlib
from typing import Any, List, Tuple, Dict

SCENARIOS: List[Tuple[str, str, str]] = [
    ("Scenario 1", "scenario1.json", "default (4 validators)"),
    ("Scenario 2", "scenario2.json", "8 validators, slower network"),
    ("Scenario 3", "scenario3.json", "12 validators, slowest network"),
]


def read_json(path: pathlib.Path) -> Dict[str, Any]:
    for encoding in ("utf-8", "utf-8-sig", "utf-16"):
        try:
            return json.loads(path.read_text(encoding=encoding))
        except UnicodeDecodeError:
            continue
        except json.JSONDecodeError:
            # try next encoding
            continue
    raise ValueError(f"Unable to parse JSON file {path}")


def load_metrics(path: pathlib.Path) -> List[Dict[str, float]]:
    data = read_json(path)
    rows = []
    for result in data["results"]:
        metrics = result["metrics"]
        rows.append(
            {
                "model": result["model_key"],
                "model_name": result["model_name"],
                "throughput": metrics["throughput"],
                "avg_latency": metrics["avg_latency"],
                "p95_latency": metrics["p95_latency"],
                "total_time": metrics["total_time"],
            }
        )
    return rows


def main() -> None:
    base = pathlib.Path(__file__).parent
    for name, filename, description in SCENARIOS:
        path = base / filename
        if not path.exists():
            print(f"{name} - {description}")
            print(f"  Missing file: {filename}")
            print()
            continue
        rows = load_metrics(path)
        print(f"{name} - {description}")
        for row in rows:
            print(
                "  {model:<9} throughput={thr:.2f} tx/s, "
                "avg={avg:.3f}s, p95={p95:.3f}s, total={total:.2f}s".format(
                    model=row["model"],
                    thr=row["throughput"],
                    avg=row["avg_latency"],
                    p95=row["p95_latency"],
                    total=row["total_time"],
                )
            )
        print()


if __name__ == "__main__":
    main()

