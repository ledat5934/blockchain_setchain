import argparse
import copy
import json
import random
import statistics
from dataclasses import dataclass, asdict
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class TransactionTrace:
    tx_id: int
    arrival_time: float
    payload_bytes: int


@dataclass
class TransactionRecord:
    tx_id: int
    arrival_time: float
    payload_bytes: int
    committed_time: Optional[float] = None
    batch_id: Optional[int] = None


@dataclass
class SimulationResult:
    name: str
    total_txs: int
    batches: int
    total_time: float
    throughput: float
    avg_latency: float
    p95_latency: float
    max_latency: float
    batch_label: str

    def pretty_print(self) -> None:
        print(f"\n=== {self.name} ===")
        print(f"{self.batch_label}s committed : {self.batches}")
        print(f"Total transactions        : {self.total_txs}")
        print(f"Total simulated time (s)  : {self.total_time:,.2f}")
        print(f"Throughput (tx/s)         : {self.throughput:,.2f}")
        print(f"Avg latency (s)           : {self.avg_latency:,.3f}")
        print(f"P95 latency (s)           : {self.p95_latency:,.3f}")
        print(f"Max latency (s)           : {self.max_latency:,.3f}")


@dataclass(frozen=True)
class ConsensusParameters:
    num_nodes: int
    network_latency: float          # seconds
    bandwidth_bytes: float          # bytes / second
    vote_size_bytes: int
    commit_timeout: float
    rounds: int

    def _message_time(self, payload_bytes: float) -> float:
        return self.network_latency + (payload_bytes / self.bandwidth_bytes)

    def _vote_round_time(self) -> float:
        total_vote_bytes = self.vote_size_bytes * self.num_nodes
        return self._message_time(total_vote_bytes)

    def consensus_time(self, proposal_bytes: float) -> float:
        breakdown = self.consensus_breakdown(proposal_bytes)
        return breakdown["consensus_total"]

    def consensus_breakdown(self, proposal_bytes: float) -> Dict[str, float]:
        proposal = self._message_time(proposal_bytes)
        vote = self._vote_round_time()
        per_round = 2 * vote
        consensus_total = proposal + self.rounds * per_round + self.commit_timeout
        return {
            "proposal": proposal,
            "vote": vote,
            "per_round": per_round,
            "consensus_total": consensus_total,
        }


class BatchSimulator:
    """
    Generic batch-based simulator with a simple BFT consensus model.
    Subclasses only override proposal sizes or execution cost.
    """

    def __init__(
        self,
        name: str,
        *,
        model_key: str,
        batch_label: str,
        batch_size: int,
        batch_time: float,
        consensus: ConsensusParameters,
        header_bytes: int,
        per_tx_metadata_bytes: int,
        per_tx_execution_cost: float,
        verbose: bool = False,
    ) -> None:
        self.name = name
        self.model_key = model_key
        self.batch_label = batch_label
        self.batch_size = batch_size
        self.batch_time = batch_time
        self.consensus = consensus
        self.header_bytes = header_bytes
        self.per_tx_metadata_bytes = per_tx_metadata_bytes
        self.per_tx_execution_cost = per_tx_execution_cost
        self.pending: List[TransactionRecord] = []
        self.open_time: Optional[float] = None
        self.next_available_time: float = 0.0
        self.batches_committed = 0
        self.last_observed_time: float = 0.0
        self.verbose = verbose
        self.event_log: List[Dict[str, Any]] = []

    def _proposal_size_bytes(self, batch: List[TransactionRecord]) -> float:
        payload_bytes = sum(tx.payload_bytes for tx in batch)
        metadata_bytes = len(batch) * self.per_tx_metadata_bytes
        return self.header_bytes + payload_bytes + metadata_bytes

    def _execution_cost(self, batch: List[TransactionRecord]) -> float:
        return self.per_tx_execution_cost * len(batch)

    def _record_event(
        self,
        batch_id: int,
        phase: str,
        time_point: float,
        duration: float,
        description: str,
        node_states: Optional[List[Dict[str, Any]]] = None,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.event_log.append(
            {
                "model": self.name,
                "model_key": self.model_key,
                "batch_id": batch_id,
                "phase": phase,
                "time": time_point,
                "duration": duration,
                "description": description,
                "nodes": node_states or [],
                "meta": extra or {},
            }
        )

    def _phase_node_states(self, phase: str) -> List[Dict[str, Any]]:
        states = []
        for node in range(1, self.consensus.num_nodes + 1):
            if phase == "proposal":
                state = "proposer" if node == 1 else "receiving"
            elif phase.startswith("prevote"):
                state = "prevote"
            elif phase.startswith("precommit"):
                state = "precommit"
            elif phase == "commit_wait":
                state = "locked"
            elif phase == "execute":
                state = "applying"
            elif phase == "committed":
                state = "committed"
            else:
                state = "idle"
            states.append({"id": node, "state": state})
        return states

    def _log(self, message: str) -> None:
        if self.verbose:
            print(f"[{self.name}] {message}")

    def _maybe_close(self, now: float, force: bool = False) -> None:
        if not self.pending:
            return
        if not force:
            assert self.open_time is not None
            span = now - self.open_time
            if len(self.pending) < self.batch_size and span < self.batch_time:
                return
        else:
            span = 0.0
        batch = self.pending
        self.pending = []
        batch_id = self.batches_committed + 1
        self._record_event(
            batch_id,
            "close",
            now,
            0.0,
            f"Close {self.batch_label} #{batch_id} with {len(batch)} tx (open span {span:.2f}s)",
            extra={"tx_count": len(batch), "open_span": span},
        )
        self._log(
            f"Closing {self.batch_label} #{batch_id} at t={now:.2f}s "
            f"with {len(batch)} tx (open span {span:.2f}s)"
        )
        self.batches_committed += 1
        start_time = max(self.next_available_time, now)
        proposal_bytes = self._proposal_size_bytes(batch)
        breakdown = self.consensus.consensus_breakdown(proposal_bytes)
        consensus_time = breakdown["consensus_total"]
        execution_time = self._execution_cost(batch)
        processing = consensus_time + execution_time
        commit_time = start_time + processing
        for tx in batch:
            tx.committed_time = commit_time
            tx.batch_id = self.batches_committed
        self.next_available_time = commit_time
        self.open_time = None
        self._log(
            f"Committed {self.batch_label} #{batch_id} at t={commit_time:.2f}s "
            f"(consensus {consensus_time:.3f}s, exec {execution_time:.3f}s, "
            f"proposal {proposal_bytes/1024:.2f} KB)"
        )
        # Record phase events
        phase_time = start_time
        proposal_duration = breakdown["proposal"]
        vote_duration = self.consensus._vote_round_time()
        self._record_event(
            batch_id,
            "proposal",
            phase_time,
            proposal_duration,
            "Leader broadcasts proposal",
            self._phase_node_states("proposal"),
            extra={"tx_count": len(batch)},
        )
        phase_time += proposal_duration
        for round_idx in range(self.consensus.rounds):
            prevote_label = f"prevote_r{round_idx + 1}"
            self._record_event(
                batch_id,
                prevote_label,
                phase_time,
                vote_duration,
                f"Prevote round {round_idx + 1}",
                self._phase_node_states("prevote"),
                extra={"round": round_idx + 1},
            )
            phase_time += vote_duration
            precommit_label = f"precommit_r{round_idx + 1}"
            self._record_event(
                batch_id,
                precommit_label,
                phase_time,
                vote_duration,
                f"Precommit round {round_idx + 1}",
                self._phase_node_states("precommit"),
                extra={"round": round_idx + 1},
            )
            phase_time += vote_duration
        self._record_event(
            batch_id,
            "commit_wait",
            phase_time,
            self.consensus.commit_timeout,
            "Commit wait / timeout",
            self._phase_node_states("commit_wait"),
            extra={"timeout": self.consensus.commit_timeout},
        )
        phase_time += self.consensus.commit_timeout
        self._record_event(
            batch_id,
            "execute",
            phase_time,
            execution_time,
            "Apply batch to application state",
            self._phase_node_states("execute"),
            extra={"tx_count": len(batch)},
        )
        phase_time += execution_time
        self._record_event(
            batch_id,
            "committed",
            phase_time,
            0.0,
            "Batch committed",
            self._phase_node_states("committed"),
            extra={"tx_count": len(batch)},
        )

    def process(self, tx: TransactionRecord) -> None:
        self.last_observed_time = tx.arrival_time
        if not self.pending:
            self.open_time = tx.arrival_time
            self._log(f"Opened new {self.batch_label} at t={tx.arrival_time:.2f}s")
            next_batch_id = self.batches_committed + 1
            self._record_event(
                next_batch_id,
                "open",
                tx.arrival_time,
                0.0,
                f"Open {self.batch_label} #{next_batch_id}",
                extra={"expected_size": self.batch_size},
            )
        self.pending.append(tx)
        self._maybe_close(tx.arrival_time)

    def finalize(self) -> None:
        if self.pending:
            self._maybe_close(self.last_observed_time if self.last_observed_time else 0.0, force=True)

    def collect_metrics(self, txs: List[TransactionRecord]) -> SimulationResult:
        commit_times = [tx.committed_time for tx in txs if tx.committed_time is not None]
        if not commit_times:
            raise RuntimeError("Simulation produced no committed transactions.")
        start = txs[0].arrival_time
        end = max(commit_times)
        latencies = [tx.committed_time - tx.arrival_time for tx in txs if tx.committed_time is not None]
        p95 = statistics.quantiles(latencies, n=100)[94] if len(latencies) >= 100 else max(latencies)
        return SimulationResult(
            name=self.name,
            total_txs=len(txs),
            batches=self.batches_committed,
            total_time=end - start,
            throughput=len(txs) / max(end - start, 1e-9),
            avg_latency=statistics.fmean(latencies),
            p95_latency=p95,
            max_latency=max(latencies),
            batch_label=self.batch_label,
        )


class BaselineBlockchainSimulator(BatchSimulator):
    """Baseline blockchain với log thứ tự toàn phần."""

    def __init__(
        self,
        *,
        block_size: int,
        block_time: float,
        per_tx_order_cost: float,
        consensus: ConsensusParameters,
        header_bytes: int,
        per_tx_metadata_bytes: int,
        verbose: bool,
    ) -> None:
        super().__init__(
            "Baseline Total-Order Chain",
            model_key="baseline",
            batch_label="Block",
            batch_size=block_size,
            batch_time=block_time,
            consensus=consensus,
            header_bytes=header_bytes,
            per_tx_metadata_bytes=per_tx_metadata_bytes,
            per_tx_execution_cost=per_tx_order_cost,
            verbose=verbose,
        )


class VanillaSetchainSimulator(BatchSimulator):
    def __init__(
        self,
        *,
        epoch_size: int,
        epoch_time: float,
        per_tx_assignment: float,
        epoch_finalize_overhead: float,
        consensus: ConsensusParameters,
        header_bytes: int,
        per_tx_metadata_bytes: int,
        verbose: bool,
    ) -> None:
        super().__init__(
            "Setchain Vanilla",
            model_key="vanilla",
            batch_label="Epoch",
            batch_size=epoch_size,
            batch_time=epoch_time,
            consensus=consensus,
            header_bytes=header_bytes,
            per_tx_metadata_bytes=per_tx_metadata_bytes,
            per_tx_execution_cost=per_tx_assignment,
            verbose=verbose,
        )
        self.epoch_finalize_overhead = epoch_finalize_overhead

    def _execution_cost(self, batch: List[TransactionRecord]) -> float:
        return self.epoch_finalize_overhead + super()._execution_cost(batch)


class CompresschainSimulator(BatchSimulator):
    def __init__(
        self,
        *,
        epoch_size: int,
        epoch_time: float,
        compression_ratio: float,
        compression_overhead: float,
        consensus: ConsensusParameters,
        header_bytes: int,
        per_tx_metadata_bytes: int,
        per_tx_execution_cost: float,
        verbose: bool,
    ) -> None:
        super().__init__(
            "Setchain Compresschain",
            model_key="compress",
            batch_label="Epoch",
            batch_size=epoch_size,
            batch_time=epoch_time,
            consensus=consensus,
            header_bytes=header_bytes,
            per_tx_metadata_bytes=per_tx_metadata_bytes,
            per_tx_execution_cost=per_tx_execution_cost,
            verbose=verbose,
        )
        self.compression_ratio = compression_ratio
        self.compression_overhead = compression_overhead

    def _proposal_size_bytes(self, batch: List[TransactionRecord]) -> float:
        payload_bytes = sum(tx.payload_bytes for tx in batch)
        effective_payload = payload_bytes * self.compression_ratio
        metadata_bytes = len(batch) * self.per_tx_metadata_bytes
        return self.header_bytes + metadata_bytes + effective_payload

    def _execution_cost(self, batch: List[TransactionRecord]) -> float:
        return self.compression_overhead + super()._execution_cost(batch)


class HashchainSimulator(BatchSimulator):
    def __init__(
        self,
        *,
        epoch_size: int,
        epoch_time: float,
        hash_overhead: float,
        data_availability_delay: float,
        digest_bytes: int,
        consensus: ConsensusParameters,
        header_bytes: int,
        epoch_metadata_bytes: int,
        per_tx_execution_cost: float,
        verbose: bool,
    ) -> None:
        super().__init__(
            "Setchain Hashchain",
            model_key="hash",
            batch_label="Epoch",
            batch_size=epoch_size,
            batch_time=epoch_time,
            consensus=consensus,
            header_bytes=header_bytes,
            per_tx_metadata_bytes=epoch_metadata_bytes,
            per_tx_execution_cost=per_tx_execution_cost,
            verbose=verbose,
        )
        self.hash_overhead = hash_overhead
        self.data_availability_delay = data_availability_delay
        self.digest_bytes = digest_bytes

    def _proposal_size_bytes(self, batch: List[TransactionRecord]) -> float:
        metadata_bytes = len(batch) * self.per_tx_metadata_bytes
        digest_bytes = len(batch) * self.digest_bytes
        return self.header_bytes + metadata_bytes + digest_bytes

    def _execution_cost(self, batch: List[TransactionRecord]) -> float:
        return self.hash_overhead + self.data_availability_delay + super()._execution_cost(batch)


def generate_trace(num_txs: int, arrival_rate: float, payload_bytes: int, seed: int) -> List[TransactionTrace]:
    random.seed(seed)
    current_time = 0.0
    trace: List[TransactionTrace] = []
    for tx_id in range(1, num_txs + 1):
        inter_arrival = random.expovariate(arrival_rate)
        current_time += inter_arrival
        trace.append(TransactionTrace(tx_id=tx_id, arrival_time=current_time, payload_bytes=payload_bytes))
    return trace


def run_simulation(simulator: BatchSimulator, trace: List[TransactionTrace]) -> Tuple[SimulationResult, List[Dict[str, Any]]]:
    tx_records = [TransactionRecord(tx_id=tx.tx_id, arrival_time=tx.arrival_time, payload_bytes=tx.payload_bytes) for tx in trace]
    for record in tx_records:
        simulator.process(record)
    simulator.finalize()
    return simulator.collect_metrics(tx_records), simulator.event_log


def simulate_models(args: argparse.Namespace) -> Dict[str, Any]:
    trace = generate_trace(
        num_txs=args.transactions,
        arrival_rate=args.arrival_rate,
        payload_bytes=args.payload_bytes,
        seed=args.seed,
    )
    simulators = build_simulators(args)
    records = []
    for simulator in simulators:
        result, events = run_simulation(simulator, trace)
        records.append(
            {
                "model_key": simulator.model_key,
                "model_name": simulator.name,
                "batch_label": simulator.batch_label,
                "result": result,
                "events": events,
            }
        )
    best = max(records, key=lambda item: item["result"].throughput)
    return {
        "args": args,
        "records": records,
        "best": best,
    }


def _build_display_events(entry: Dict[str, Any]) -> List[Dict[str, Any]]:
    if entry["model_key"] == "baseline":
        return entry["events"]
    committed = {ev["batch_id"]: ev for ev in entry["events"] if ev["phase"] == "committed"}
    execute = {ev["batch_id"]: ev for ev in entry["events"] if ev["phase"] == "execute"}
    display = []
    for ev in entry["events"]:
        if ev["phase"] != "close":
            continue
        batch_id = ev["batch_id"]
        combined = copy.deepcopy(ev)
        combined["phase"] = "epoch"
        if batch_id in committed:
            commit_ev = committed[batch_id]
            combined["time"] = commit_ev["time"]
            combined["description"] = commit_ev["description"]
            combined["nodes"] = commit_ev["nodes"]
        meta = dict(ev.get("meta", {}))
        if batch_id in execute:
            meta["execute_duration"] = execute[batch_id]["duration"]
        combined["meta"] = meta
        display.append(combined)
    return display


def summary_to_json(summary: Dict[str, Any]) -> Dict[str, Any]:
    results = []
    for entry in summary["records"]:
        view = "block" if entry["model_key"] == "baseline" else "epoch"
        if view == "block":
            display_events = entry["events"]
        else:
            display_events = _build_display_events(entry)
        results.append(
            {
                "model_key": entry["model_key"],
                "model_name": entry["model_name"],
                "batch_label": entry["batch_label"],
                "view": view,
                "metrics": asdict(entry["result"]),
                "display_events": display_events,
            }
        )
    return {
        "args": vars(summary["args"]),
        "best_model": summary["best"]["model_key"],
        "results": results,
    }


def print_summary(summary: Dict[str, Any]) -> None:
    args = summary["args"]
    print("Baseline vs Setchain (Vanilla / Compresschain / Hashchain)")
    print(
        f"validators: {args.num_nodes} | total transactions: {args.transactions} | "
        f"seed: {args.seed} | models: {', '.join(args.models)}"
    )
    for entry in summary["records"]:
        entry["result"].pretty_print()
    best = summary["best"]
    print(f"\n>>> Highest throughput: {best['model_name']} ({best['result'].throughput:,.2f} tx/s)")


def build_simulators(args: argparse.Namespace) -> List[BatchSimulator]:
    consensus = ConsensusParameters(
        num_nodes=args.num_nodes,
        network_latency=args.network_latency,
        bandwidth_bytes=args.bandwidth_mbps * 1_000_000 / 8.0,
        vote_size_bytes=args.vote_size_bytes,
        commit_timeout=args.commit_timeout,
        rounds=args.consensus_rounds,
    )
    baseline_header = args.block_header_bytes
    baseline_metadata = args.tx_metadata_bytes
    epoch_header = args.epoch_header_bytes
    epoch_metadata = args.epoch_metadata_bytes
    verbose = args.verbose

    builders = {
        "baseline": lambda: BaselineBlockchainSimulator(
            block_size=args.block_size,
            block_time=args.block_time,
            per_tx_order_cost=args.baseline_order_cost,
            consensus=consensus,
            header_bytes=baseline_header,
            per_tx_metadata_bytes=baseline_metadata,
            verbose=verbose,
        ),
        "vanilla": lambda: VanillaSetchainSimulator(
            epoch_size=args.epoch_size,
            epoch_time=args.epoch_time,
            per_tx_assignment=args.vanilla_assignment_cost,
            epoch_finalize_overhead=args.vanilla_finalize_overhead,
            consensus=consensus,
            header_bytes=epoch_header,
            per_tx_metadata_bytes=epoch_metadata,
            verbose=verbose,
        ),
        "compress": lambda: CompresschainSimulator(
            epoch_size=args.epoch_size,
            epoch_time=args.epoch_time,
            compression_ratio=args.compression_ratio,
            compression_overhead=args.compression_overhead,
            consensus=consensus,
            header_bytes=epoch_header,
            per_tx_metadata_bytes=epoch_metadata,
            per_tx_execution_cost=args.compress_execution_cost,
            verbose=verbose,
        ),
        "hash": lambda: HashchainSimulator(
            epoch_size=args.epoch_size,
            epoch_time=args.epoch_time,
            hash_overhead=args.hash_overhead,
            data_availability_delay=args.data_availability_delay,
            digest_bytes=args.hash_digest_bytes,
            consensus=consensus,
            header_bytes=epoch_header,
            epoch_metadata_bytes=epoch_metadata,
            per_tx_execution_cost=args.hash_execution_cost,
            verbose=verbose,
        ),
    }

    simulators: List[BatchSimulator] = []
    for key in args.models:
        builder = builders.get(key)
        if not builder:
            raise ValueError(f"Unknown model key: {key}")
        simulators.append(builder())
    return simulators


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Baseline vs Setchain scalability demo (BFT consensus model).")
    parser.add_argument("--transactions", type=int, default=1200, help="Số lượng giao dịch mô phỏng.")
    parser.add_argument("--arrival-rate", type=float, default=80.0, help="Tốc độ gửi giao dịch trung bình (tx/giây).")
    parser.add_argument("--payload-bytes", type=int, default=512, help="Kích thước payload mỗi giao dịch (byte).")
    parser.add_argument("--seed", type=int, default=42, help="Seed bộ sinh Poisson.")

    parser.add_argument("--block-size", type=int, default=60, help="Số giao dịch tối đa mỗi block baseline.")
    parser.add_argument("--block-time", type=float, default=1.5, help="Khoảng thời gian đóng block baseline (giây).")
    parser.add_argument("--baseline-order-cost", type=float, default=0.002, help="Chi phí xử lý/kiểm tra mỗi giao dịch baseline (giây).")

    parser.add_argument("--epoch-size", type=int, default=120, help="Số giao dịch mục tiêu mỗi epoch Setchain.")
    parser.add_argument("--epoch-time", type=float, default=2.0, help="Khoảng thời gian đóng epoch (giây).")
    parser.add_argument("--vanilla-assignment-cost", type=float, default=0.0015, help="Chi phí gán giao dịch trong Vanilla Setchain (giây).")
    parser.add_argument("--vanilla-finalize-overhead", type=float, default=0.05, help="Chi phí cố định khi chốt epoch (Vanilla).")

    parser.add_argument("--compression-ratio", type=float, default=0.35, help="Tỷ lệ dữ liệu còn lại sau nén (Compresschain).")
    parser.add_argument("--compression-overhead", type=float, default=0.02, help="Chi phí cố định cho nén mỗi epoch (giây).")
    parser.add_argument("--compress-execution-cost", type=float, default=0.001, help="Chi phí xử lý mỗi giao dịch sau nén (giây).")

    parser.add_argument("--hash-overhead", type=float, default=0.01, help="Chi phí hashing mỗi epoch (Hashchain).")
    parser.add_argument("--data-availability-delay", type=float, default=0.015, help="Độ trễ truy cập kho dữ liệu ngoài (Hashchain).")
    parser.add_argument("--hash-execution-cost", type=float, default=0.0006, help="Chi phí xử lý mỗi giao dịch Hashchain (giây).")
    parser.add_argument("--hash-digest-bytes", type=int, default=32, help="Số byte digest ghi trên ledger (Hashchain).")

    parser.add_argument("--block-header-bytes", type=int, default=120, help="Kích thước header block baseline (byte).")
    parser.add_argument("--epoch-header-bytes", type=int, default=96, help="Kích thước header epoch Setchain (byte).")
    parser.add_argument("--tx-metadata-bytes", type=int, default=32, help="Metadata mỗi giao dịch trong block baseline (byte).")
    parser.add_argument("--epoch-metadata-bytes", type=int, default=16, help="Metadata mỗi phần tử epoch (byte).")

    parser.add_argument("--num-nodes", type=int, default=4, help="Số validator BFT.")
    parser.add_argument("--network-latency", type=float, default=0.08, help="Độ trễ mạng cơ bản cho mỗi broadcast (giây).")
    parser.add_argument("--bandwidth-mbps", type=float, default=80.0, help="Thông lượng mạng logic (Mbps).")
    parser.add_argument("--vote-size-bytes", type=int, default=96, help="Kích thước thông điệp prevote/precommit (byte).")
    parser.add_argument("--commit-timeout", type=float, default=0.12, help="Thời gian chờ commit (giây).")
    parser.add_argument("--consensus-rounds", type=int, default=1, help="Số vòng đồng thuận (proposal+prevote+precommit).")
    parser.add_argument(
        "--models",
        nargs="+",
        choices=["baseline", "vanilla", "compress", "hash"],
        default=["baseline", "vanilla", "compress", "hash"],
        help="Chọn các mô hình cần mô phỏng.",
    )
    parser.add_argument("--verbose", action="store_true", help="Bật log chi tiết quá trình đóng block/epoch.")
    parser.add_argument("--json", action="store_true", help="Xuất kết quả dạng JSON đầy đủ.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    summary = simulate_models(args)
    if args.json:
        payload = summary_to_json(summary)
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print_summary(summary)


if __name__ == "__main__":
    main()

