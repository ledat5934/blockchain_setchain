from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, Tuple

from flask import Flask, render_template, request

BASE_DIR = Path(__file__).resolve().parent
DEMO_SCRIPT = BASE_DIR / "demo.py"

app = Flask(__name__, template_folder="templates")

FIELD_SPECS = [
    ("transactions", "Số giao dịch", int, 800),
    ("arrival_rate", "Tốc độ gửi (tx/s)", float, 60.0),
    ("payload_bytes", "Payload (bytes)", int, 512),
    ("block_size", "Block size", int, 60),
    ("epoch_size", "Epoch size", int, 120),
    ("num_nodes", "Số validator", int, 4),
    ("network_latency", "Độ trễ mạng (s)", float, 0.08),
    ("bandwidth_mbps", "Thông lượng mạng (Mbps)", float, 80.0),
    ("consensus_rounds", "Số vòng đồng thuận", int, 1),
    ("commit_timeout", "Commit timeout (s)", float, 0.12),
]

MODEL_CHOICES = [
    ("baseline", "Baseline"),
    ("vanilla", "Setchain Vanilla"),
    ("compress", "Setchain Compresschain"),
    ("hash", "Setchain Hashchain"),
]


def _parse_form(form_data) -> Tuple[Dict[str, Any], Dict[str, str]]:
    parsed: Dict[str, Any] = {}
    errors: Dict[str, str] = {}
    for key, _, caster, default in FIELD_SPECS:
        raw = form_data.get(key, "")
        if raw == "":
            parsed[key] = default
            continue
        try:
            parsed[key] = caster(raw)
        except ValueError:
            errors[key] = f"Giá trị '{raw}' không hợp lệ, dùng mặc định {default}"
            parsed[key] = default
    selected_models = form_data.getlist("models") or [choice[0] for choice in MODEL_CHOICES]
    parsed["models"] = selected_models
    parsed["verbose"] = form_data.get("verbose") == "on"
    return parsed, errors


def _build_command(params: Dict[str, Any]) -> list[str]:
    cmd = [sys.executable, str(DEMO_SCRIPT)]
    for key, _, _, _ in FIELD_SPECS:
        cli_name = key.replace("_", "-")
        cmd.extend([f"--{cli_name}", str(params[key])])
    if params["models"]:
        cmd.append("--models")
        cmd.extend(params["models"])
    if params["verbose"]:
        cmd.append("--verbose")
    cmd.append("--json")
    return cmd


@app.route("/", methods=["GET"])
def index():
    defaults = {key: default for key, _, _, default in FIELD_SPECS}
    default_models = [choice[0] for choice in MODEL_CHOICES]
    context = {
        "fields": FIELD_SPECS,
        "models": MODEL_CHOICES,
        "form_values": defaults,
        "selected_models": default_models,
        "verbose": False,
        "errors": {},
        "command": None,
        "simulation": None,
    }
    return render_template("index.html", **context)


@app.route("/simulate", methods=["POST"])
def simulate():
    params, errors = _parse_form(request.form)
    cmd = _build_command(params)
    simulation = None
    output_text = ""
    try:
        completed = subprocess.run(cmd, capture_output=True, text=True, cwd=BASE_DIR, check=True)
        output_text = completed.stdout
        simulation = json.loads(completed.stdout)
    except subprocess.CalledProcessError as exc:
        output_text = exc.stdout + "\n--- stderr ---\n" + exc.stderr
        errors["command"] = "Lỗi khi chạy mô phỏng, xem log bên dưới."
    except json.JSONDecodeError:
        errors["json"] = "Không thể phân tích kết quả JSON."
    context = {
        "fields": FIELD_SPECS,
        "models": MODEL_CHOICES,
        "form_values": {key: params.get(key) for key, *_ in FIELD_SPECS},
        "selected_models": params["models"],
        "verbose": params["verbose"],
        "errors": errors,
        "command": " ".join(cmd),
        "simulation": simulation,
        "raw_output": output_text,
    }
    return render_template("index.html", **context)


if __name__ == "__main__":
    app.run(debug=True)

