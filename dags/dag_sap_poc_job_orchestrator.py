# Arquivo: dags/dag_sap_poc_job_orchestrator.py
# POC SAP no Airflow (mock + padrão real)
#
# Objetivo:
# - Disparar um "job SAP" via HTTP (padrão real = middleware SAP)
# - Fazer polling até concluir (sensor)
# - Modo MOCK para validar fluxo sem SAP (retorna job_id fake e conclui rápido)
#
# Padrão real recomendado:
# Airflow -> API Middleware (DEV) -> SAP (RFC/BAPI/Job) -> retorna job_id
# Airflow -> API Middleware -> consulta status job_id até COMPLETED/FAILED

from __future__ import annotations

import json
import random
import time
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

try:
    # provider HTTP (recomendado)
    from airflow.providers.http.hooks.http import HttpHook
except Exception as e:
    HttpHook = None  # type: ignore


# =========================
# CONFIG PADRÃO (GOVERNANÇA)
# =========================
# Use Airflow Connection:
#   Conn Id: sap_middleware_dev
#   Host: http://host.docker.internal:8090  (exemplo)
#   (Opcional) Login/Password se tiver Basic Auth
#
# Se preferir, pode parametrizar por Variable também.
DEFAULT_CONF = {
    "mock": True,  # True = não chama SAP, simula; False = chama middleware real
    "sap_conn_id": "sap_middleware_dev",
    "endpoint_execute": "/sap/jobs/execute",
    "endpoint_status": "/sap/jobs/status",  # ficará /sap/jobs/status/{job_id}
    "job_name": "Z_JOB_EXTRACAO",
    "variant": "DEV",
    "params": {
        "DATA_INICIAL": "2025-01-01",
        "DATA_FINAL": "2025-01-31",
    },
    # polling
    "poll_interval_seconds": 15,
    "timeout_seconds": 10 * 60,  # 10 minutos
}


def _get_conf(context) -> Dict[str, Any]:
    dag_run = context.get("dag_run")
    conf_recebido = (dag_run.conf or {}) if dag_run else {}
    conf = {**DEFAULT_CONF, **conf_recebido}

    # merge profundo simples para params
    if "params" in conf_recebido and isinstance(conf_recebido["params"], dict):
        merged_params = dict(DEFAULT_CONF.get("params", {}))
        merged_params.update(conf_recebido["params"])
        conf["params"] = merged_params

    return conf


def _http_json(
    conn_id: str,
    method: str,
    endpoint: str,
    json_body: Optional[dict] = None,
    headers: Optional[dict] = None,
    timeout: int = 30,
) -> Dict[str, Any]:
    """
    Executa HTTP via HttpHook e retorna JSON dict.
    """
    if HttpHook is None:
        raise AirflowFailException(
            "Provider HTTP não disponível. Instale 'apache-airflow-providers-http' no ambiente do Airflow."
        )

    hook = HttpHook(method=method, http_conn_id=conn_id)
    resp = hook.run(
        endpoint=endpoint,
        json=json_body,
        headers=headers or {"Content-Type": "application/json"},
        extra_options={"timeout": timeout},
    )

    # Se status não for 2xx, falha
    if not (200 <= resp.status_code < 300):
        raise AirflowFailException(f"HTTP {resp.status_code} ao chamar {endpoint}: {resp.text}")

    # Tenta parsear JSON
    try:
        return resp.json()
    except Exception:
        raise AirflowFailException(f"Resposta não-JSON em {endpoint}: {resp.text[:500]}")


def start_sap_job(**context):
    conf = _get_conf(context)

    print("=== [SAP-POC] conf efetivo ===")
    print(json.dumps(conf, ensure_ascii=False, indent=2))

    mock = bool(conf["mock"])
    job_name = conf["job_name"]
    variant = conf["variant"]
    params = conf["params"]

    # MOCK: simula um job_id
    if mock:
        job_id = f"MOCK-{int(time.time())}-{random.randint(1000,9999)}"
        print(f"[SAP-POC][MOCK] job STARTED job_id={job_id}")
        # guarda num “estado” simples via XCom
        return {"job_id": job_id, "status": "STARTED", "mock": True}

    # REAL: chama middleware
    payload = {
        "job_name": job_name,
        "variant": variant,
        "parameters": params,
    }

    sap_conn_id = conf["sap_conn_id"]
    endpoint_execute = conf["endpoint_execute"]

    print(f"[SAP-POC][REAL] POST {sap_conn_id}{endpoint_execute} payload={payload}")

    data = _http_json(
        conn_id=sap_conn_id,
        method="POST",
        endpoint=endpoint_execute,
        json_body=payload,
        timeout=30,
    )

    # Esperado do middleware (padrão):
    # {"job_id":"12345","status":"STARTED"}  (ou semelhante)
    job_id = data.get("job_id") or data.get("jobId")
    status = data.get("status", "STARTED")
    if not job_id:
        raise AirflowFailException(f"Middleware não retornou job_id: {data}")

    print(f"[SAP-POC][REAL] job STARTED job_id={job_id} status={status}")
    return {"job_id": job_id, "status": status, "mock": False}


def _mock_status(job_id: str) -> Dict[str, Any]:
    # Simula que o job completa depois de algumas checagens
    # Usa o timestamp embutido no job_id mock para decidir.
    # (Simples e suficiente para PoC)
    return {"job_id": job_id, "status": "COMPLETED", "message": "mock completed"}


def check_sap_job_done(**context) -> bool:
    conf = _get_conf(context)

    ti = context["ti"]
    start_info = ti.xcom_pull(task_ids="start_sap_job") or {}
    job_id = start_info.get("job_id")
    mock = bool(start_info.get("mock", conf.get("mock", True)))

    if not job_id:
        raise AirflowFailException("Não encontrei job_id no XCom de start_sap_job.")

    # MOCK
    if mock:
        data = _mock_status(job_id)
        print(f"[SAP-POC][MOCK] status job_id={job_id} => {data}")
        return data["status"] in ("COMPLETED", "FAILED")

    # REAL
    sap_conn_id = conf["sap_conn_id"]
    endpoint_status = conf["endpoint_status"].rstrip("/")
    endpoint = f"{endpoint_status}/{job_id}"

    print(f"[SAP-POC][REAL] GET {sap_conn_id}{endpoint}")

    data = _http_json(
        conn_id=sap_conn_id,
        method="GET",
        endpoint=endpoint,
        json_body=None,
        timeout=30,
    )

    # Esperado:
    # {"job_id":"12345","status":"RUNNING"} ou COMPLETED/FAILED
    status = (data.get("status") or "").upper().strip()
    print(f"[SAP-POC][REAL] status job_id={job_id} => {data}")

    if status in ("FAILED", "ERROR"):
        raise AirflowFailException(f"Job SAP falhou: job_id={job_id} detalhes={data}")

    return status in ("COMPLETED", "SUCCESS", "FINISHED")


def finalize(**context):
    ti = context["ti"]
    start_info = ti.xcom_pull(task_ids="start_sap_job") or {}
    print("[SAP-POC] Finalização OK.")
    print(json.dumps(start_info, ensure_ascii=False, indent=2))


with DAG(
    dag_id="poc_sap_jobs_orchestrator",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["POC", "SAP", "PARAMS", "BESTPRACTICES"],
) as dag:
    start = PythonOperator(
        task_id="start_sap_job",
        python_callable=start_sap_job,
    )

    wait_done = PythonSensor(
        task_id="wait_sap_job_done",
        python_callable=check_sap_job_done,
        poke_interval=DEFAULT_CONF["poll_interval_seconds"],
        timeout=DEFAULT_CONF["timeout_seconds"],
        mode="poke",
    )

    done = PythonOperator(
        task_id="finalize",
        python_callable=finalize,
    )

    start >> wait_done >> done
