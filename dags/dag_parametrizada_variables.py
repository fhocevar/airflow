from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator


def executar_com_variables(**context):
    """
    PoC corporativa:
    - Lê parâmetros de Airflow Variables
    - Não depende de UI, CLI ou dag_run.conf
    - Loga e persiste auditoria
    """

    # 🔹 Lê Variable (JSON)
    conf = Variable.get(
        "poc_parametrizada_default_conf",
        default_var={},
        deserialize_json=True,
    )

    print("====================================================")
    print("[POC] Configuração lida via Airflow Variable:")
    print(json.dumps(conf, ensure_ascii=False, indent=2))
    print("====================================================")

    origem = conf.get("origem")
    destino = conf.get("destino")
    modo = conf.get("modo", "copy")
    min_linhas = int(conf.get("min_linhas", 0))

    # Simulação de execução
    result = {
        "run_id": context["run_id"],
        "execution_date": context["ds"],
        "configuracao": conf,
        "acao": {
            "origem": origem,
            "destino": destino,
            "modo": modo,
            "min_linhas": min_linhas,
        },
        "status": "SUCESSO",
    }

    out_dir = "/opt/airflow/include/saida"
    os.makedirs(out_dir, exist_ok=True)

    safe_run_id = context["run_id"].replace(":", "_")
    out_path = f"{out_dir}/poc_variables_{context['ds_nodash']}_{safe_run_id}.json"

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    print(f"[POC] Arquivo de auditoria gerado em: {out_path}")

    return result


with DAG(
    dag_id="poc_parametrizada_via_variables",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["POC", "VARIABLES", "PARAMETROS", "GOVERNANCA"],
) as dag:

    executar = PythonOperator(
        task_id="executar_com_variables",
        python_callable=executar_com_variables,
    )
