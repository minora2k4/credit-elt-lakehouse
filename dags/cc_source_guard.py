"""cc_source_guard: mỗi Thứ Hai so MD5 của 3 file nguồn với lần nạp thành công gần nhất; không đổi thì dừng, đổi thì kích hoạt cc_elt."""

from datetime import datetime

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task


@dag(
    dag_id="cc_source_guard",
    schedule="0 1 * * 1",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["b1", "lakehouse"],
)
def cc_source_guard() -> None:
    """Chỉ đọc file nguồn và lake/ops, không ghi gì: nguồn không đổi thì task sau bị bỏ qua (skipped)."""

    @task.short_circuit
    def check_source_changed() -> bool:
        # short_circuit: trả về False thì Airflow bỏ qua trigger_cc_elt
        from src.elt.load import bronze

        changed = bronze.find_changed_sources()
        print(f"Nguồn đã đổi: {changed}")
        return len(changed) > 0

    trigger_cc_elt = TriggerDagRunOperator(task_id="trigger_cc_elt", trigger_dag_id="cc_elt")

    check_source_changed() >> trigger_cc_elt


cc_source_guard()
