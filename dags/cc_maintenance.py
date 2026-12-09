"""cc_maintenance: ngày 1 hằng tháng gom file nhỏ và dọn file cũ của các bảng Delta trong lake, xoá log Airflow cũ hơn 30 ngày."""

import time
from datetime import datetime, timedelta
from pathlib import Path

from airflow.configuration import conf
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

ELT_DAG_ID: str = "cc_elt"
STREAM_DAG_ID: str = "cc_stream"
STREAM_WAIT_SECONDS: int = 900
STREAM_POLL_SECONDS: int = 10
ACTIVE_STATES: list[str] = ["queued", "running"]
LOG_RETENTION_DAYS: int = 30


@dag(
    dag_id="cc_maintenance",
    schedule="0 3 1 * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["maintenance", "lakehouse"],
)
def cc_maintenance() -> None:
    """Delta trên RustFS không có khoá ghi: khi cc_elt đang chạy thì bỏ qua phần lake, chỉ dọn log; lượt cc_stream đang chạy thì chờ xong.

    cc_stream chạy mỗi 30 giây nhưng tự bỏ qua khi thấy cc_maintenance đang chạy, nên chỉ cần chờ lượt hiện tại.
    """

    @task
    def delta_compact() -> None:
        ti = get_current_context()["ti"]
        if ti.get_dr_count(dag_id=ELT_DAG_ID, states=ACTIVE_STATES) > 0:
            raise AirflowSkipException(f"{ELT_DAG_ID} đang chạy, bỏ qua bảo trì lake lần này")
        deadline = time.monotonic() + STREAM_WAIT_SECONDS
        while ti.get_dr_count(dag_id=STREAM_DAG_ID, states=ACTIVE_STATES) > 0:
            if time.monotonic() > deadline:
                raise AirflowSkipException(f"{STREAM_DAG_ID} vẫn chạy sau {STREAM_WAIT_SECONDS} giây, bỏ qua bảo trì lake lần này")
            time.sleep(STREAM_POLL_SECONDS)
        from src.elt.load import storage

        storage.compact_tables()

    @task
    def delta_vacuum() -> None:
        from src.elt.load import storage

        storage.vacuum_tables()

    @task(trigger_rule="all_done")
    def cleanup_logs() -> None:
        # all_done: log vẫn được dọn khi phần lake bị bỏ qua hoặc lỗi
        from src.elt.load import storage

        storage.delete_old_files(Path(conf.get("logging", "base_log_folder")), LOG_RETENTION_DAYS)

    delta_compact() >> delta_vacuum() >> cleanup_logs()


cc_maintenance()
