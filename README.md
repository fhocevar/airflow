# 🚀 Projeto Airflow – Integrações, Transferências e Sensores Customizados

Este projeto demonstra o uso do Apache Airflow com DAGs personalizadas para:

- Transferência de arquivos via SCP
- Validação de arquivos/diretórios (local e remoto)
- Reutilização de operadores e sensores
- Padronização com VS Code e boas práticas Python

---

## 📁 Estrutura do Projeto

```
.
├── dags/
│   ├── dag_scp_com_sensor.py
│   └── dag_verificar_multiplos_arquivos.py
│
├── plugins/
│   ├── operadores/
│   │   └── operador_custom_sap.py
│   └── sensores/
│       ├── sensor_arquivo_existe.py
│       ├── sensor_multiplos_arquivos.py
│       └── sensor_glob_ou_diretorio.py
│
├── .vscode/
│   └── settings.json
```

---

## ⚙️ Configuração do Ambiente

1. **Crie e ative o ambiente virtual:**

```bash
python -m venv .venv
source .venv/bin/activate    # Ou .venv\Scripts\activate no Windows
```

2. **Instale dependências principais:**

```bash
pip install apache-airflow==2.8.0 --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.8.0/constraints-3.9.txt
```

> Adicione também pacotes de lint e formatação:

```bash
pip install black flake8 isort
```

3. **Inicialize o Airflow (caso novo setup):**

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
airflow db init
airflow users create \
  --username admin \
  --password admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com
```

4. **Execute o Airflow:**

```bash
airflow scheduler
airflow webserver --port 8080
```

---

## 🧠 Operadores e Sensores Customizados

### 🔹 OperadorSCP

Copia arquivos via SCP entre hosts remotos ou locais:

```python
OperadorSCP(
    task_id="copiar_arquivo",
    origem="usuario@host:/origem/arquivo.txt",
    destino="/destino/arquivo.txt"
)
```

### 🔹 ArquivoExisteSensor

Valida a presença de um único arquivo (local ou remoto via SSH).

### 🔹 MultiplosArquivosSensor

Verifica se todos os arquivos da lista existem.

### 🔹 ArquivosOuDiretoriosSensor

Permite verificar:

- Presença de diretórios
- Quantidade mínima de arquivos via padrão glob
- Arquivos em máquina local ou remota (via SSH)

---

## 💻 Configuração recomendada do VS Code

### .vscode/settings.json

```json
{
  "python.analysis.extraPaths": ["plugins"],
  "python.formatting.provider": "black",
  "editor.formatOnSave": true,
  "python.sortImports.args": ["--profile", "black"],
  "python.linting.enabled": true,
  "python.linting.flake8Enabled": true,
  "python.analysis.typeCheckingMode": "basic",
  "python.defaultInterpreterPath": ".venv/bin/python"
}
```

> Essa configuração evita erros de importação como "Import 'plugins...' could not be resolved" e garante formatação e análise estática adequadas.

---

## ✅ Comandos úteis

```bash
airflow dags list
airflow dags trigger dag_scp_com_sensor
airflow dags trigger dag_verificar_multiplos_arquivos
```

---

## 📌 Requisitos

- Python 3.9 (recomendado para compatibilidade com Airflow 2.8)
- Acesso SSH funcional (para SCP e sensores remotos)
- Instalação local do Airflow configurada corretamente

---

## 📬 Suporte

Para dúvidas sobre integração com SAP, consulte:  
**Guilherme Carlesso**

Para dúvidas técnicas sobre Airflow ou DAGs, fale com:  
**Fernando Hocevar**
