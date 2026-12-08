"""cc_elt: luồng ELT chính (nguồn → bronze → silver → gold), chạy tay 1 lần. Gồm B1 (ingest 3 nguồn → bronze), silver và gold (dbt → warehouse.duckdb)."""

import os
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from functools import wraps

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, LoadMode, TestBehavior

DEFAULT_ARGS: dict = {"retries": 2, "retry_delay": timedelta(minutes=5)}
STREAM_DAG_ID: str = "cc_stream"
ACTIVE_STATES: list[str] = ["queued", "running"]
STREAM_WAIT_SECONDS: int = 900
STREAM_POLL_SECONDS: int = 10

DBT_PROJECT_DIR: str = "/opt/project/src/elt/transform"
DBT_EXECUTABLE: str = os.environ.get("DBT_EXECUTABLE", "/opt/airflow/dbt_venv/bin/dbt")
DBT_POOL: str = "duckdb_warehouse"  # pool 1 chỗ: DuckDB chỉ cho một tiến trình ghi warehouse.duckdb
# Khoá S3 lấy từ Airflow Connection rustfs_lake và Variable warehouse_path, truyền cho dbt qua biến môi trường của task
DBT_ENV: dict[str, str] = {
    "S3_KEY_ID": "{{ conn.rustfs_lake.login }}",
    "S3_SECRET": "{{ conn.rustfs_lake.password }}",
    "S3_ENDPOINT": "{{ conn.rustfs_lake.extra_dejson.endpoint_url | replace('http://', '') }}",
    "S3_REGION": "{{ conn.rustfs_lake.extra_dejson.region_name }}",
    "WAREHOUSE_PATH": "{{ var.value.warehouse_path }}",
}
DBT_RESULTS_FILE: str = f"{DBT_PROJECT_DIR}/target/dbt/run_results.json"
DBT_TEST_COMMAND: str = f"cd {DBT_PROJECT_DIR} && {DBT_EXECUTABLE} test --profiles-dir {DBT_PROJECT_DIR} --select"


def build_dbt_group(group_id: str, tag: str) -> DbtTaskGroup:
    """Nhóm task Cosmos, mỗi model hoặc seed có tag này là một task (test chạy riêng một lần sau cùng).

    Chạy ``--full-refresh``: bronze vừa nạp lại toàn bộ nên model incremental (``fct_transactions``) cũng dựng lại từ đầu.

    Args:
        group_id: Tên nhóm task trong DAG.
        tag: Tag dbt chọn model (``silver`` hoặc ``gold``).

    Returns:
        Nhóm task dbt.
    """
    return DbtTaskGroup(
        group_id=group_id,
        project_config=ProjectConfig(DBT_PROJECT_DIR),
        profile_config=ProfileConfig(
            profile_name="bank", target_name="silver", profiles_yml_filepath=f"{DBT_PROJECT_DIR}/profiles.yml"
        ),
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE, invocation_mode=InvocationMode.SUBPROCESS),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            invocation_mode=InvocationMode.SUBPROCESS,
            test_behavior=TestBehavior.NONE,
            dbt_executable_path=DBT_EXECUTABLE,
            select=[f"tag:{tag}"],
        ),
        operator_args={"env": DBT_ENV, "pool": DBT_POOL, "install_deps": False, "full_refresh": True},
    )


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


@dag(
    dag_id="cc_elt",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["b1", "silver", "gold", "lakehouse"],
)
def cc_elt() -> None:
    """Ingest nguyên dạng 3 nguồn vào bronze, dựng silver rồi gold bằng dbt; mỗi tầng kiểm tra chất lượng trước khi sang tầng sau."""

    @task
    def check_prerequisites() -> None:
        # Chờ lượt cc_stream đang chạy xong (lượt mới của cc_stream tự bỏ qua khi thấy cc_elt đang chạy): hai DAG cùng ghi lake/ops
        from src.elt.load import bronze
        from src.stream import consume

        ti = get_current_context()["ti"]
        deadline = time.monotonic() + STREAM_WAIT_SECONDS
        while ti.get_dr_count(dag_id=STREAM_DAG_ID, states=ACTIVE_STATES) > 0:
            if time.monotonic() > deadline:
                raise RuntimeError(f"{STREAM_DAG_ID} vẫn chạy sau {STREAM_WAIT_SECONDS} giây")
            print(f"Chờ {STREAM_DAG_ID} chạy xong...")
            time.sleep(STREAM_POLL_SECONDS)
        bronze.check_prerequisites()
        consume.ensure_change_tables()  # dbt đọc cả *_changes (B3) nên bảng phải có, kể cả khi chưa có sự kiện nào

    @task
    @fail_fast_on_dq
    def ingest_users() -> dict:
        from src.elt.load import bronze

        return bronze.load_users(current_batch_id())

    @task
    @fail_fast_on_dq
    def ingest_cards() -> dict:
        from src.elt.load import bronze

        return bronze.load_cards(current_batch_id())

    @task
    @fail_fast_on_dq
    def ingest_transactions() -> dict:
        from src.elt.load import bronze

        return bronze.load_transactions(current_batch_id())

    @task
    @fail_fast_on_dq
    def reconcile_source() -> None:
        from src.elt.load import bronze

        bronze.reconcile_source(current_batch_id())

    @task
    @fail_fast_on_dq
    def dq_bronze() -> None:
        from src.elt.load import bronze

        bronze.dq_bronze(current_batch_id())

    @task(trigger_rule="all_done")
    @fail_fast_on_dq
    def check_silver() -> None:
        # all_done: vẫn ghi kết quả vào lake/ops khi dbt lỗi; task tự báo lỗi nếu còn rule mức error không đạt
        from src.elt.transform import check_silver as silver_checks

        silver_checks.run(current_batch_id())

    @task(trigger_rule="all_done", pool=DBT_POOL)
    @fail_fast_on_dq
    def check_gold() -> None:
        # all_done: vẫn ghi kết quả vào lake/ops khi một model gold lỗi (GR2 báo thiếu bảng); task tự báo lỗi nếu còn rule mức error không đạt
        from src.elt.transform import check_gold as gold_checks

        gold_checks.run(current_batch_id())

    @task(trigger_rule="all_done", pool=DBT_POOL)
    def publish_ops() -> None:
        # Chạy sau cùng, kể cả khi check_gold báo lỗi, để MIS thấy cả rule không đạt
        from src.elt.transform import check_gold as gold_checks

        gold_checks.publish_ops()

    # Xoá kết quả test cũ: nếu dbt không chạy tới bước test thì check_silver báo thiếu thay vì đọc nhầm kết quả lần trước
    clear_dbt_results = BashOperator(task_id="clear_dbt_results", bash_command=f"rm -f {DBT_RESULTS_FILE}")

    # Mỗi model là một task Cosmos; test chạy một lần sau cùng để có một file run_results.json đủ cho check_silver
    dbt_silver = build_dbt_group("dbt_silver", "silver")
    dbt_gold = build_dbt_group("dbt_gold", "gold")

    dbt_test = BashOperator(
        task_id="dbt_test", bash_command=f"{DBT_TEST_COMMAND} tag:silver", env=DBT_ENV, append_env=True, pool=DBT_POOL, retries=0
    )

    # Delta trên RustFS không có khoá ghi (lock), hai task cùng ghi sẽ làm hỏng bảng: các task ghi lake (kể cả lake/ops) chạy lần lượt
    (
        check_prerequisites()
        >> ingest_users()
        >> ingest_cards()
        >> ingest_transactions()
        >> reconcile_source()
        >> dq_bronze()
        >> clear_dbt_results
        >> dbt_silver
        >> dbt_test
        >> check_silver()
        >> dbt_gold
        >> check_gold()
        >> publish_ops()
    )


cc_elt()
