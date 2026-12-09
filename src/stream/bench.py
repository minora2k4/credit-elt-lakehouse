"""Đo độ trễ đầu-cuối của B3: bắn tải đều vào Kafka, theo dõi MIS, độ trễ = lúc số giao dịch hiện trên gold − lúc gửi.

Chạy trong container scheduler khi ``cc_stream`` đang bật: ``python -m src.stream.bench --tps 50 --minutes 10 --label NAME``,
kết quả ghi vào ``docs/benchmark/NAME.json``. Giao dịch thứ i coi là hiện khi lần ``publish_ops`` đầu tiên có ≥ i giao dịch mới.
"""

import argparse
import json
import os
import threading
import time
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from src.stream.produce import LoadStats, run_load

MIS_URL: str = os.environ.get("MIS_URL", "http://mis:8000")
POLL_SECONDS: float = 0.5
HTTP_TIMEOUT_SECONDS: float = 30.0
RESULT_DIR: Path = Path(__file__).resolve().parents[2] / "docs" / "benchmark"
STREAM_DAG_ID: str = "cc_stream"
DBT_TASK_ID: str = "dbt_gold"


@dataclass
class Publish:
    """Một lần gold được ghi xong: thời điểm ghi xong, lúc bộ đo thấy và số mới trên MIS (đã trừ số ban đầu)."""

    at: float
    seen_at: float
    transactions: int
    customers: int
    cards: int


def get_json(path: str) -> dict:
    """Gọi một API của MIS.

    Args:
        path: Đường dẫn, ví dụ ``/api/version``.

    Returns:
        JSON trả về.
    """
    with urllib.request.urlopen(MIS_URL + path, timeout=HTTP_TIMEOUT_SECONDS) as response:
        return json.load(response)


def read_counts() -> tuple[int, int, int]:
    """Số giao dịch (cả khoảng ngày), số khách và số thẻ mà dashboard đang hiển thị.

    Returns:
        (giao dịch, khách, thẻ).
    """
    body = get_json("/api/kpi?period=daily&limit=1")
    return int(body["totals"]["txn_cnt"]), int(body["credit"]["customer_cnt"]), int(body["credit"]["card_cnt"])


def percentile(pairs: list[tuple[float, int]], share: float) -> float | None:
    """Phân vị có trọng số.

    Args:
        pairs: Danh sách (giá trị, số lần), đã sắp theo giá trị.
        share: Phân vị, 0–1.

    Returns:
        Giá trị tại phân vị, hoặc None khi rỗng.
    """
    total = sum(weight for _, weight in pairs)
    if total == 0:
        return None
    target = share * total
    running = 0
    for value, weight in pairs:
        running += weight
        if running >= target:
            return value
    return pairs[-1][0]


def latency_stats(sent: list[tuple[float, int]], publishes: list[tuple[float, int]]) -> dict:
    """Độ trễ gửi → hiện trên gold của từng giao dịch, gộp theo đoạn.

    Args:
        sent: (lúc broker xác nhận, số giao dịch đã gửi cộng dồn), tăng dần.
        publishes: (lúc gold ghi xong, số giao dịch mới thấy trên MIS), tăng dần theo thời gian.

    Returns:
        ``events``, ``visible`` và độ trễ (giây) ``mean``, ``p50``, ``p95``, ``p99``, ``max``; None khi chưa giao dịch nào hiện.
    """
    pairs: list[tuple[float, int]] = []
    previous = 0
    index = 0
    for sent_at, count in sent:
        first = previous + 1  # giao dịch đầu tiên của đoạn gửi cùng lúc
        while first <= count:
            while index < len(publishes) and (publishes[index][1] < first or publishes[index][0] < sent_at):
                index += 1
            if index == len(publishes):
                break
            last = min(count, publishes[index][1])
            pairs.append((publishes[index][0] - sent_at, last - first + 1))
            first = last + 1
        previous = count
    pairs.sort()
    visible = sum(weight for _, weight in pairs)
    result = {"events": sent[-1][1] if sent else 0, "visible": visible}
    if not visible:
        return {**result, "mean": None, "p50": None, "p95": None, "p99": None, "max": None}
    mean = sum(value * weight for value, weight in pairs) / visible
    return {**result, "mean": mean, "p50": percentile(pairs, 0.5), "p95": percentile(pairs, 0.95),
            "p99": percentile(pairs, 0.99), "max": pairs[-1][0]}


def stage_timings(start: datetime, end: datetime) -> dict:
    """Thời gian chạy của các lượt ``cc_stream`` và từng task trong khoảng đo (đọc metadata Airflow).

    Args:
        start: Lúc bắt đầu đo (UTC).
        end: Lúc kết thúc đo (UTC).

    Returns:
        ``runs``, ``runs_with_dbt``, thời gian trung bình / lớn nhất của lượt có dbt và trung bình từng task (giây).
    """
    from airflow.models import DagRun, TaskInstance
    from airflow.utils.session import create_session

    with create_session() as session:
        runs = session.query(DagRun.run_id, DagRun.start_date, DagRun.end_date).filter(
            DagRun.dag_id == STREAM_DAG_ID, DagRun.start_date >= start, DagRun.start_date <= end, DagRun.end_date.isnot(None)
        ).all()
        tasks = session.query(TaskInstance.run_id, TaskInstance.task_id, TaskInstance.state, TaskInstance.start_date, TaskInstance.end_date).filter(
            TaskInstance.dag_id == STREAM_DAG_ID, TaskInstance.run_id.in_([run.run_id for run in runs])
        ).all()
    dbt_runs = {task.run_id for task in tasks if task.task_id == DBT_TASK_ID and task.state == "success"}
    durations = [(run.end_date - run.start_date).total_seconds() for run in runs if run.run_id in dbt_runs]
    per_task: dict[str, list[float]] = {}
    for task in tasks:
        if task.run_id in dbt_runs and task.start_date and task.end_date:
            per_task.setdefault(task.task_id, []).append((task.end_date - task.start_date).total_seconds())
    order = sorted(per_task, key=lambda name: min(t.start_date for t in tasks if t.task_id == name and t.start_date))
    return {
        "runs": len(runs),
        "runs_with_dbt": len(dbt_runs),
        "run_mean": sum(durations) / len(durations) if durations else None,
        "run_max": max(durations) if durations else None,
        "tasks": {name: sum(per_task[name]) / len(per_task[name]) for name in order},
    }


class Watcher(threading.Thread):
    """Hỏi ``/api/version`` của MIS liên tục; mỗi lần gold được ghi xong thì đọc số đếm trên dashboard."""

    def __init__(self, baseline: tuple[int, int, int]) -> None:
        """Khởi tạo.

        Args:
            baseline: Số (giao dịch, khách, thẻ) trước khi bắn tải.
        """
        super().__init__(daemon=True)
        self.baseline = baseline
        self.publishes: list[Publish] = []
        self.stopped = threading.Event()
        self.version = get_json("/api/version")["version"]

    def run(self) -> None:
        """Vòng hỏi tới khi ``stopped`` được bật."""
        while not self.stopped.is_set():
            try:
                version = get_json("/api/version")["version"]
                if version != self.version:
                    counts = read_counts()  # 503 khi lượt sau đã bắt đầu ghi: thử lại ở lần hỏi sau
                    self.version = version
                    self.publishes.append(Publish(version, time.time(), *(now - before for now, before in zip(counts, self.baseline))))
            except Exception:  # MIS bận hoặc đang khởi động lại: hỏi lại sau
                pass
            self.stopped.wait(POLL_SECONDS)


def summarize(args: argparse.Namespace, stats: LoadStats, publishes: list[Publish], stages: dict) -> dict:
    """Gộp kết quả một lần đo.

    Args:
        args: Tham số dòng lệnh.
        stats: Kết quả của bộ sinh tải.
        publishes: Các lần gold ghi xong.
        stages: Kết quả ``stage_timings``.

    Returns:
        Kết quả dạng dict (ghi được ra JSON).
    """
    latency = latency_stats(stats.sent, [(item.at, item.transactions) for item in publishes])
    gaps = [later.at - earlier.at for earlier, later in zip(publishes, publishes[1:])]
    last = publishes[-1] if publishes else None
    return {
        "label": args.label,
        "started_at": datetime.fromtimestamp(stats.started_at, timezone.utc).isoformat(),
        "tps": args.tps,
        "minutes": args.minutes,
        "latency_seconds": latency,
        "publishes": len(publishes),
        "publish_gap_mean": sum(gaps) / len(gaps) if gaps else None,
        "transactions_per_publish": latency["visible"] / len(publishes) if publishes else None,
        "sent": {"transactions": stats.transactions, "users": stats.users, "cards": stats.users + stats.cards},
        "seen_on_mis": {"transactions": last.transactions, "customers": last.customers, "cards": last.cards} if last else None,
        "stages": stages,
        "timeline": [asdict(item) for item in publishes],
    }


def print_report(result: dict) -> None:
    """In kết quả gọn để so sánh giữa các lần đo.

    Args:
        result: Kết quả của ``summarize``.
    """
    def seconds(value: float | None) -> str:
        return "–" if value is None else f"{value:,.1f}s"

    latency = result["latency_seconds"]
    print(f"\n=== {result['label']}: {result['tps']:g} giao dịch/giây trong {result['minutes']:g} phút ===")
    print(f"Độ trễ gửi → gold: TB {seconds(latency['mean'])} · p50 {seconds(latency['p50'])} · p95 {seconds(latency['p95'])} · "
          f"p99 {seconds(latency['p99'])} · max {seconds(latency['max'])}")
    print(f"Đã gửi {result['sent']['transactions']:,} giao dịch, {result['sent']['users']} user mới, {result['sent']['cards']} thẻ mới; "
          f"MIS thấy {result['seen_on_mis']}")
    print(f"{result['publishes']} lần gold ghi xong, cách nhau TB {seconds(result['publish_gap_mean'])}, "
          f"TB {result['transactions_per_publish'] or 0:,.0f} giao dịch mỗi lần")
    stages = result["stages"]
    if stages:
        print(f"{stages['runs']} lượt cc_stream ({stages['runs_with_dbt']} lượt có dbt): TB {seconds(stages['run_mean'])}, max {seconds(stages['run_max'])}")
        for name, value in stages["tasks"].items():
            print(f"  {value:6.1f}s  {name}")


def main() -> None:
    """Chạy từ dòng lệnh: ``python -m src.stream.bench --tps 50 --minutes 10 --label baseline``."""
    parser = argparse.ArgumentParser(description="Đo độ trễ Kafka → gold → MIS của luồng stream")
    parser.add_argument("--tps", type=float, default=50, help="số giao dịch mỗi giây")
    parser.add_argument("--minutes", type=float, default=10, help="thời gian bắn tải (phút)")
    parser.add_argument("--drain-minutes", type=float, default=6, help="chờ tối đa sau khi ngừng bắn để mọi giao dịch hiện trên MIS")
    parser.add_argument("--label", default=datetime.now().strftime("bench-%Y%m%d-%H%M"))
    args = parser.parse_args()

    if get_json("/api/version").get("updating"):
        print("Gold đang được dựng lại, đợi lượt hiện tại xong…")
        while get_json("/api/version").get("updating"):
            time.sleep(2)
    baseline = read_counts()
    watcher = Watcher(baseline)
    watcher.start()
    stats = run_load(args.tps, args.minutes)
    deadline = time.time() + args.drain_minutes * 60
    while time.time() < deadline and (not watcher.publishes or watcher.publishes[-1].transactions < stats.transactions):
        time.sleep(1)
    watcher.stopped.set()
    watcher.join()
    try:
        stages = stage_timings(datetime.fromtimestamp(stats.started_at, timezone.utc), datetime.now(timezone.utc))
    except Exception as error:  # không đọc được metadata Airflow: vẫn in độ trễ
        print(f"Không đọc được thời gian task: {error}")
        stages = {}
    result = summarize(args, stats, watcher.publishes, stages)
    print_report(result)
    RESULT_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULT_DIR / f"{args.label}.json"
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"Đã ghi {path}")


if __name__ == "__main__":
    main()
