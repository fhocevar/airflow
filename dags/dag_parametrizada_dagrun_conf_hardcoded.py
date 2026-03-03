from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


# ✅ Defaults HARDCODED (PoC)
DEFAULT_CONF = {
    "origem": "/tmp/origem.txt",
    "destino": "/tmp/destino.txt",
    "modo": "copy",
    "min_linhas": 1,
}


def processar_com_conf(**context):
    """
    PoC:
    - Se vier dag_run.conf, usa.
    - Se NÃO vier, usa DEFAULT_CONF hardcoded.
    - Sempre loga o conf efetivo e salva um JSON em /opt/airflow/include/saida.
    """
    dag_run = context.get("dag_run")
    conf_recebido = (dag_run.conf or {}) if dag_run else {}

    # ✅ merge: conf_recebido sobrescreve defaults
    conf_efetivo = {**DEFAULT_CONF, **conf_recebido}

    origem = conf_efetivo["origem"]
    destino = conf_efetivo["destino"]
    modo = conf_efetivo["modo"]
    min_linhas = int(conf_efetivo["min_linhas"])

    # ✅ LOG CLARO (pra provar no ticket)
    print("====================================================")
    print("[POC] dag_run.conf RECEBIDO:", json.dumps(conf_recebido, ensure_ascii=False))
    print("[POC] conf EFETIVO (defaults + override):", json.dumps(conf_efetivo, ensure_ascii=False))
    print("====================================================")

    # Exemplo de “resultado” (auditoria)
    result = {
        "run_id": context["run_id"],
        "ds": context["ds"],
        "conf_recebido": conf_recebido,
        "conf_efetivo": conf_efetivo,
        "status": "OK",
        "acoes": {
            "origem": origem,
            "destino": destino,
            "modo": modo,
            "min_linhas": min_linhas,
        },
    }

    out_dir = "/opt/airflow/include/saida"
    os.makedirs(out_dir, exist_ok=True)

    safe_run_id = str(context["run_id"]).replace(":", "_").replace("/", "_")
    out_path = f"{out_dir}/parametrizada_{context['ds_nodash']}_{safe_run_id}.json"

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    print(f"[POC] Arquivo gerado em: {out_path}")

    # XCom retorno
    return {"output_path": out_path, "conf_efetivo": conf_efetivo}


with DAG(
    dag_id="poc_parametrizada_via_dagrun_conf",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["POC", "PARAMS", "DAGRUNCONF"],
) as dag:

    executar = PythonOperator(
        task_id="executar_com_conf",
        python_callable=processar_com_conf,
    )
