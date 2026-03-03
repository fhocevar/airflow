# Arquivo: dags/dag_rest_dados_como_servico.py
# PoC mínima "dados como serviço":
# - chama uma URL REST (GET) que retorna JSON
# - grava o resultado em /opt/airflow/include/saida/
# - também retorna o JSON via XCom (para outras tasks consumirem)

from __future__ import annotations

import json
import os
import requests
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable


def chamar_servico_e_salvar(**context):
    # Ajuste via Airflow Variables (Admin -> Variables)
    # REST_BASE_URL, REST_ENDPOINT, REST_TOKEN (opcional)
    base_url = Variable.get("REST_BASE_URL", default_var="https://httpbin.org")
    endpoint = Variable.get("REST_ENDPOINT", default_var="/json")
    token = Variable.get("REST_TOKEN", default_var="")

    url = f"{base_url.rstrip('/')}{endpoint}"
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    # Exemplo: parâmetros via querystring (opcional)
    params = {
        "run_id": context["run_id"],
        "ds": context["ds"],
    }

    resp = requests.get(url, headers=headers, params=params, timeout=30)
    resp.raise_for_status()

    # tenta json; se não for json, salva texto
    try:
        payload = resp.json()
        conteudo_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        extensao = "json"
    except Exception:
        payload = {"raw": resp.text}
        conteudo_bytes = resp.text.encode("utf-8")
        extensao = "txt"

    out_dir = "/opt/airflow/include/saida"
    os.makedirs(out_dir, exist_ok=True)
    out_path = f"{out_dir}/rest_result_{context['ds_nodash']}_{context['run_id'].replace(':','_')}.{extensao}"

    with open(out_path, "wb") as f:
        f.write(conteudo_bytes)

    # XCom: outras tasks podem usar esse retorno
    return {"url": url, "status_code": resp.status_code, "output_path": out_path, "data": payload}


with DAG(
    dag_id="poc_rest_dados_como_servico",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["POC", "REST", "DATA-AS-A-SERVICE"],
) as dag:

    consumir_rest = PythonOperator(
        task_id="consumir_servico_rest",
        python_callable=chamar_servico_e_salvar,
    )
