"""cc_stream: luồng B3, mỗi phút nạp sự kiện thay đổi từ Kafka vào bronze (``*_changes``), rồi dựng lại silver, gold để MIS cập nhật gần thời gian thực."""

import os
from collections.abc import Callable
from datetime import datetime, timedelta
from functools import wraps

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

LAKE_WRITER_DAG_IDS: list[str] = ["cc_elt", "cc_maintenance"]  # DAG cũng ghi lake: đang chạy thì lượt này bỏ qua
ACTIVE_STATES: list[str] = ["queued", "running"]
DEFAULT_ARGS: dict = {"retries": 1, "retry_delay": timedelta(seconds=30)}

# Giống cc_elt: dbt chạy trong venv riêng, khoá S3 truyền qua biến môi trường của task, pool 1 chỗ cho warehouse.duckdb
DBT_PROJECT_DIR: str = "/opt/project/src/elt/transform"
DBT_EXECUTABLE: str = os.environ.get("DBT_EXECUTABLE", "/opt/airflow/dbt_venv/bin/dbt")
DBT_POOL: str = "duckdb_warehouse"
DBT_ENV: dict[str, str] = {
    "S3_KEY_ID": "{{ conn.rustfs_lake.login }}",
    "S3_SECRET": "{{ conn.rustfs_lake.password }}",
    "S3_ENDPOINT": "{{ conn.rustfs_lake.extra_dejson.endpoint_url | replace('http://', '') }}",
    "S3_REGION": "{{ conn.rustfs_lake.extra_dejson.region_name }}",
    "WAREHOUSE_PATH": "{{ var.value.warehouse_path }}",
}
DBT_RESULTS_FILE: str = f"{DBT_PROJECT_DIR}/target/dbt/run_results.json"
DBT_COMMAND: str = f"cd {DBT_PROJECT_DIR} && {DBT_EXECUTABLE} {{command}} --profiles-dir {DBT_PROJECT_DIR} --select tag:{{tag}}"


def fail_fast_on_dq(function: Callable) -> Callable:
    """Rule kiểm tra chất lượng mức error không đạt thì task dừng ngay, không chạy lại (retry).

    Args:
        function: Hàm của task.

    Returns:
        Hàm đã bọc.
    """

    @wraps(function)
    def wrapper(*args: object, **kwargs: object) -> object:
        from src.elt.load.quality import DQError

        try:
            return function(*args, **kwargs)
        except DQError as error:
            raise AirflowFailException(str(error)) from error

    return wrapper


def current_batch_id() -> str:
    """Mã lần chạy (batch id) = run_id mà Airflow đặt cho lần chạy DAG.

    Returns:
        run_id.
    """
    return get_current_context()["run_id"]


def dbt_task(task_id: str, command: str, tag: str, retries: int) -> BashOperator:
    """Một lệnh dbt cho cả tầng (một tiến trình dbt thay vì mỗi model một task như cc_elt, để lượt chạy ngắn).

    Args:
        task_id: Tên task.
        command: ``run`` hoặc ``test``.
        tag: Tag dbt chọn model (``silver`` hoặc ``gold``).
        retries: Số lần chạy lại (MIS đang đọc đúng lúc dbt mở warehouse để ghi thì dbt lỗi khoá file, chạy lại là qua).

    Returns:
        Task dbt.
    """
    return BashOperator(
        task_id=task_id,
        bash_command=DBT_COMMAND.format(command=command, tag=tag),
        env=DBT_ENV,
        append_env=True,
        pool=DBT_POOL,
        retries=retries,
        retry_delay=timedelta(seconds=10),
    )


@dag(
    dag_id="cc_stream",
    schedule=timedelta(minutes=1),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args=DEFAULT_ARGS,
    tags=["b3", "stream", "lakehouse"],
)
def cc_stream() -> None:
    """Không có sự kiện mới thì dừng sau bước nạp; có thì đối soát Kafka → bronze, dựng silver (fct incremental), test, dựng gold, chép ops cho MIS."""

    @task.short_circuit
    def check_lake_idle() -> bool:
        # Delta trên RustFS không có khoá ghi: cc_elt hoặc cc_maintenance đang chạy thì bỏ qua lượt này (các task sau bị skipped)
        ti = get_current_context()["ti"]
        busy = [dag_id for dag_id in LAKE_WRITER_DAG_IDS if ti.get_dr_count(dag_id=dag_id, states=ACTIVE_STATES) > 0]
        print(f"DAG đang ghi lake: {busy or 'không'}")
        return not busy

    @task
    def ensure_topics_and_tables() -> None:
        from src.stream import broker, consume

        broker.ensure_topics()
        consume.ensure_change_tables()

    @task
    @fail_fast_on_dq
    def ingest_user_events() -> dict:
        from src.stream import consume

        return consume.ingest_events("users", current_batch_id())

    @task
    @fail_fast_on_dq
    def ingest_card_events() -> dict:
        from src.stream import consume

        return consume.ingest_events("cards", current_batch_id())

    @task
    @fail_fast_on_dq
    def ingest_txn_events() -> dict:
        from src.stream import consume

        return consume.ingest_events("transactions", current_batch_id())

    @task.short_circuit
    def has_new_events() -> bool:
        # So mốc nạp của *_changes với silver: cũng bắt được lượt trước đã nạp xong nhưng dbt lỗi
        from src.stream import consume

        return consume.has_pending_changes()

    @task
    @fail_fast_on_dq
    def dq_stream() -> None:
        from src.stream import consume

        consume.dq_stream(current_batch_id())

    @task(trigger_rule="all_done")
    @fail_fast_on_dq
    def check_silver() -> None:
        from src.elt.transform import check_silver as silver_checks

        silver_checks.run(current_batch_id())

    @task(trigger_rule="all_done", pool=DBT_POOL)
    @fail_fast_on_dq
    def check_gold() -> None:
        from src.elt.transform import check_gold as gold_checks

        gold_checks.run(current_batch_id())

    @task(trigger_rule="all_done", pool=DBT_POOL)
    def publish_ops() -> None:
        from src.elt.transform import check_gold as gold_checks

        gold_checks.publish_ops()

    clear_dbt_results = BashOperator(task_id="clear_dbt_results", bash_command=f"rm -f {DBT_RESULTS_FILE}")
    dbt_silver = dbt_task("dbt_silver", "run", "silver", retries=2)
    dbt_test = dbt_task("dbt_test", "test", "silver", retries=0)
    dbt_gold = dbt_task("dbt_gold", "run", "gold", retries=2)

    # Thứ tự nạp users → cards → transactions: thẻ mới thấy user mới, giao dịch mới thấy thẻ mới. Các task ghi lake chạy lần lượt
    (
        check_lake_idle()
        >> ensure_topics_and_tables()
        >> ingest_user_events()
        >> ingest_card_events()
        >> ingest_txn_events()
        >> has_new_events()
        >> dq_stream()
        >> clear_dbt_results
        >> dbt_silver
        >> dbt_test
        >> check_silver()
        >> dbt_gold
        >> check_gold()
        >> publish_ops()
    )


cc_stream()
