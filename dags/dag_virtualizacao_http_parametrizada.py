# Arquivo: dags/dag_virtualizacao_http_parametrizada.py
# PoC - Virtualização via URL + passagem de parâmetros
#
# O que prova para o Jira 1822:
# - Transformação/consulta chamada via URL (HTTP)
# - Retorno pode ser JSON ou XML (conforme endpoint/Content-Type)
# - Sem materializar dados de origem: apenas consome e registra o resultado
# - Persistência controlada: salva o payload como artefato de execução
# - Passagem de parâmetros: dag_run.conf + defaults; logs e auditoria
#
# Observação sobre "criptografado":
# - Em trânsito: HTTPS/TLS já fornece criptografia de transporte (quando usar https://)
# - Em repouso (arquivo): aqui há opção de armazenar o payload em base64 (demonstração).
#   Se vocês exigirem criptografia real, posso te mandar versão com Fernet/AES (depende de lib).

from __future__ import annotations

import base64
import json
import os
import ssl
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


# ✅ Defaults governáveis (PoC)
DEFAULT_CONF = {
    # URL da “transformação”/serviço virtualizado
    # Use um endpoint interno da sua rede ou um mock (ex.: httpbin).
    "url": "http://host.docker.internal:8089/json",

    # Método HTTP
    "method": "GET",  # GET | POST

    # Formato esperado (influencia extensão do arquivo e Accept)
    "formato": "json",  # json | xml

    # Query params (opcional)
    "query": {},

    # Body (opcional) para POST
    "body": None,

    # Headers adicionais (opcional)
    "headers": {},

    # Timeout da chamada
    "timeout_seconds": 30,

    # ✅ “criptografado” em repouso (demonstração): base64
    # true => salva payload_base64 em vez de payload puro
    "armazenar_base64": False,

    # Pasta de saída (artefatos)
    "out_dir": "/opt/airflow/include/saida",
}


def _http_call(url: str, method: str, headers: dict, query: dict, body, timeout_seconds: int):
    # Monta URL com query params
    parsed = urllib.parse.urlparse(url)
    q = dict(urllib.parse.parse_qsl(parsed.query))
    if query:
        q.update(query)
    new_query = urllib.parse.urlencode(q, doseq=True)
    final_url = urllib.parse.urlunparse(parsed._replace(query=new_query))

    data = None
    if body is not None:
        # Se body for dict/list, manda JSON por padrão
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            headers.setdefault("Content-Type", "application/json; charset=utf-8")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            # bytes
            data = body

    req = urllib.request.Request(final_url, data=data, method=method.upper())
    for k, v in (headers or {}).items():
        req.add_header(str(k), str(v))

    # Se for https, valida por padrão via SSLContext
    ctx = None
    if final_url.lower().startswith("https://"):
        ctx = ssl.create_default_context()

    with urllib.request.urlopen(req, timeout=timeout_seconds, context=ctx) as resp:
        status = resp.status
        resp_headers = dict(resp.headers.items())
        raw = resp.read()
        charset = resp.headers.get_content_charset() or "utf-8"
        try:
            text = raw.decode(charset, errors="replace")
        except Exception:
            text = raw.decode("utf-8", errors="replace")

    return {
        "final_url": final_url,
        "status": status,
        "headers": resp_headers,
        "raw_bytes_len": len(raw),
        "text": text,
    }


def executar_virtualizacao_http(**context):
    dag_run = context.get("dag_run")
    conf_recebido = (dag_run.conf or {}) if dag_run else {}

    # ✅ merge: conf_recebido sobrescreve defaults
    conf = {**DEFAULT_CONF, **conf_recebido}

    url = conf["url"]
    method = str(conf.get("method", "GET")).upper()
    formato = str(conf.get("formato", "json")).lower()

    # Monta headers com Accept padrão
    headers = dict(conf.get("headers") or {})
    if formato == "xml":
        headers.setdefault("Accept", "application/xml, text/xml;q=0.9, */*;q=0.8")
    else:
        headers.setdefault("Accept", "application/json, */*;q=0.8")

    query = conf.get("query") or {}
    body = conf.get("body")
    timeout_seconds = int(conf.get("timeout_seconds", 30))
    armazenar_base64 = bool(conf.get("armazenar_base64", False))
    out_dir = conf.get("out_dir") or "/opt/airflow/include/saida"

    print("====================================================")
    print("[POC-VIRT] dag_run.conf RECEBIDO:", json.dumps(conf_recebido, ensure_ascii=False))
    print("[POC-VIRT] conf EFETIVO:", json.dumps(conf, ensure_ascii=False))
    print("====================================================")

    resp = _http_call(
        url=url,
        method=method,
        headers=headers,
        query=query,
        body=body,
        timeout_seconds=timeout_seconds,
    )

    # ✅ monta artefatos
    os.makedirs(out_dir, exist_ok=True)

    safe_run_id = str(context["run_id"]).replace(":", "_").replace("/", "_")
    ext = "xml" if formato == "xml" else "json"

    # Salva “payload” (conteúdo retornado)
    payload_path = f"{out_dir}/virtualizacao_payload_{context['ds_nodash']}_{safe_run_id}.{ext}"

    if armazenar_base64:
        # Demonstração: base64 em repouso (não é criptografia forte)
        b64 = base64.b64encode(resp["text"].encode("utf-8")).decode("ascii")
        with open(payload_path, "w", encoding="utf-8") as f:
            f.write(b64)
    else:
        with open(payload_path, "w", encoding="utf-8") as f:
            f.write(resp["text"])

    # Salva auditoria completa (metadados)
    audit = {
        "run_id": context["run_id"],
        "ds": context["ds"],
        "conf_recebido": conf_recebido,
        "conf_efetivo": conf,
        "http": {
            "final_url": resp["final_url"],
            "status": resp["status"],
            "resp_headers": resp["headers"],
            "raw_bytes_len": resp["raw_bytes_len"],
        },
        "armazenamento": {
            "payload_path": payload_path,
            "payload_em_base64": armazenar_base64,
            "formato": formato,
        },
        "status": "OK" if 200 <= int(resp["status"]) < 300 else "HTTP_ERROR",
    }

    audit_path = f"{out_dir}/virtualizacao_audit_{context['ds_nodash']}_{safe_run_id}.json"
    with open(audit_path, "w", encoding="utf-8") as f:
        json.dump(audit, f, ensure_ascii=False, indent=2)

    print(f"[POC-VIRT] HTTP status: {resp['status']} | URL final: {resp['final_url']}")
    print(f"[POC-VIRT] Payload salvo em: {payload_path}")
    print(f"[POC-VIRT] Audit salvo em: {audit_path}")

    # XCom retorno (útil pra encadear tasks)
    return {"payload_path": payload_path, "audit_path": audit_path, "http_status": resp["status"], "final_url": resp["final_url"]}


with DAG(
    dag_id="poc_virtualizacao_http_parametrizada",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["POC", "VIRTUALIZACAO", "HTTP", "PARAMS"],
) as dag:

    chamar_servico_virtual = PythonOperator(
        task_id="chamar_servico_virtual",
        python_callable=executar_virtualizacao_http,
    )
