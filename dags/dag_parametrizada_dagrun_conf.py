# Arquivo: dags/dag_parametrizada_dagrun_conf.py
# PoC mínima de DAG parametrizada via dag_run.conf:
# - lê parâmetros passados no "Trigger DAG w/ config" (UI) ou via API
# - usa defaults se não vier nada
# - executa ação visível (log) e gera um arquivo de saída

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def processar_com_conf(**context):
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}

    # Parâmetros esperados no dag_run.conf (exemplos):
    # {
    #   "origem": "/tmp/origem.txt",
    #   "destino": "/tmp/destino.txt",
    #   "modo": "copy",
    #   "min_linhas": 1
    # }
    origem = conf.get("origem", "/tmp/origem.txt")
    destino = conf.get("destino", "/tmp/destino.txt")
    modo = conf.get("modo", "copy")
    min_linhas = int(conf.get("min_linhas", 0))

    # Exemplo simples: só registra e materializa um “resultado” (auditoria)
    result = {
        "run_id": context["run_id"],
        "ds": context["ds"],
        "params_recebidos": {
            "origem": origem,
            "destino": destino,
            "modo": modo,
            "min_linhas": min_linhas,
        },
        "status": "OK",
    }

    out_dir = "/opt/airflow/include/saida"
    os.makedirs(out_dir, exist_ok=True)
    out_path = f"{out_dir}/parametrizada_{context['ds_nodash']}_{context['run_id'].replace(':','_')}.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    # aparece no log do task
    print("DAG parametrizada executada com conf:", json.dumps(conf, ensure_ascii=False))

    # XCom retorno
    return {"output_path": out_path, "conf": conf}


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
