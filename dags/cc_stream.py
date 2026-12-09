"""cc_stream: luồng B3, mỗi 30 giây nạp sự kiện Kafka vào bronze (``*_changes``), rồi dựng silver, gold (incremental) để MIS cập nhật gần thời gian thực."""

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
# biến stream: test silver chỉ xét giao dịch chưa lên gold; mọi lệnh truyền cùng biến để dbt không phải parse lại project
DBT_COMMAND: str = f"cd {DBT_PROJECT_DIR} && {DBT_EXECUTABLE} {{command}} --profiles-dir {DBT_PROJECT_DIR} --vars '{{{{stream: true}}}}'"
# xoá kết quả cũ trước khi build để check_silver không đọc nhầm kết quả của lượt trước
DBT_SILVER_COMMAND: str = f"rm -f {DBT_RESULTS_FILE} && " + DBT_COMMAND.format(command="build --select tag:silver --exclude-resource-type seed")
DBT_GOLD_COMMAND: str = DBT_COMMAND.format(command="run --select tag:gold")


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


def dbt_task(task_id: str, command: str) -> BashOperator:
    """Một lệnh dbt cho cả tầng (một tiến trình thay vì mỗi model một task như cc_elt, để lượt chạy ngắn).

    Args:
        task_id: Tên task.
        command: Lệnh shell chạy dbt.

    Returns:
        Task dbt; chạy lại 2 lần khi trùng lúc MIS đang mở warehouse (lỗi khoá file).
    """
    return BashOperator(
        task_id=task_id,
        bash_command=command,
        env=DBT_ENV,
        append_env=True,
        pool=DBT_POOL,
        retries=2,
        retry_delay=timedelta(seconds=5),
    )


@dag(
    dag_id="cc_stream",
    schedule=timedelta(seconds=30),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args=DEFAULT_ARGS,
    tags=["b3", "stream", "lakehouse"],
)
def cc_stream() -> None:
    """Không có sự kiện mới thì dừng sau bước nạp; có thì dựng silver kèm test, đối soát, dựng gold (incremental), chép ops cho MIS, gom file nhỏ."""

    @task.short_circuit
    def check_lake_idle() -> bool:
        # Delta trên RustFS không có khoá ghi: cc_elt hoặc cc_maintenance đang chạy thì bỏ qua lượt này (các task sau bị skipped)
        ti = get_current_context()["ti"]
        busy = [dag_id for dag_id in LAKE_WRITER_DAG_IDS if ti.get_dr_count(dag_id=dag_id, states=ACTIVE_STATES) > 0]
        print(f"DAG đang ghi lake: {busy or 'không'}")
        return not busy

    @task.short_circuit
    @fail_fast_on_dq
    def ingest_events() -> bool:
        # một tiến trình nạp users → cards → transactions rồi đối soát KR1; không có thay đổi mới thì các task sau bị skipped
        from src.stream import consume

        return consume.run_batch(current_batch_id())

    @task(trigger_rule="all_done")
    @fail_fast_on_dq
    def check_silver() -> None:
        from src.elt.transform import check_silver as silver_checks

        silver_checks.run(current_batch_id(), stream=True)

    @task(trigger_rule="all_done", pool=DBT_POOL)
    @fail_fast_on_dq
    def check_gold() -> None:
        from src.elt.transform import check_gold as gold_checks

        gold_checks.run(current_batch_id())

    @task(trigger_rule="all_done", pool=DBT_POOL)
    def publish_ops() -> None:
        from src.elt.transform import check_gold as gold_checks

        gold_checks.publish_ops()

    @task
    def compact_small_files() -> None:
        # sau publish_ops nên không làm chậm dashboard; mỗi lượt thêm một file nhỏ vào mỗi bảng, đủ 100 file nhỏ thì gom
        from src.elt.load import storage
        from src.elt.load.config import STREAM_TABLES

        print(f"Đã gom: {storage.compact_small_files(STREAM_TABLES) or 'chưa bảng nào đủ file nhỏ'}")

    dbt_silver = dbt_task("dbt_silver", DBT_SILVER_COMMAND)
    dbt_gold = dbt_task("dbt_gold", DBT_GOLD_COMMAND)

    # các task ghi lake, warehouse chạy lần lượt
    check_lake_idle() >> ingest_events() >> dbt_silver >> check_silver() >> dbt_gold >> check_gold() >> publish_ops() >> compact_small_files()


cc_stream()
