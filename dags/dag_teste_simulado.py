from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    "scp_com_validacao",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    transferir = OperadorSCP(
        task_id="copiar_scp",
        origem="usuario@192.168.0.10:/origem/arquivo.txt",
        destino="/tmp/arquivo.txt",
    )

    verificar = ArquivoExisteSensor(
        task_id="verificar_destino",
        caminho_arquivo="/tmp/arquivo.txt",
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    transferir >> verificar
from airflow import DAG
from datetime import datetime

from operadores.operador_custom_sap import OperadorSCP

with DAG(
    "transferencia_scp_remota",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    copiar = OperadorSCP(
        task_id="copiar_arquivo_remoto",
        origem="usuario@192.168.0.10:/caminho/origem/arquivo.txt",
        destino="/caminho/destino/arquivo.txt",
    )
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_simulado import OperadorSimulado
from sensores.sensor_arquivo_existe import ArquivoExisteSensor

with DAG(
    dag_id="dag_teste_simulado",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=1)},
) as dag:

    criar_arquivo = OperadorSimulado(
        task_id="criar_arquivo_fake",
        destino="/tmp/arquivo_simulado.txt",
    )

    verificar_arquivo = ArquivoExisteSensor(
        task_id="verificar_arquivo_simulado",
        caminho_arquivo="/tmp/arquivo_simulado.txt",
        poke_interval=5,
        timeout=60,
    )

    criar_arquivo >> verificar_arquivo
from airflow import DAG
from datetime import datetime, timedelta

from operadores.operador_custom_sap import OperadorSCP
from sensores.sensor_multiplos_arquivos import MultiplosArquivosSensor

with DAG(
    "verificacao_multiplos_arquivos",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:

    copiar_1 = OperadorSCP(
        task_id="copiar_arquivo_1",
        origem="usuario@192.168.0.10:/origem/arq1.csv",
        destino="/tmp/arq1.csv",
    )

    copiar_2 = OperadorSCP(
        task_id="copiar_arquivo_2",
        origem="usuario@192.168.0.10:/origem/arq2.csv",
        destino="/tmp/arq2.csv",
    )

    verificar_todos = MultiplosArquivosSensor(
        task_id="verificar_todos_os_arquivos",
        caminhos=["/tmp/arq1.csv", "/tmp/arq2.csv"],
        remoto=False,
        poke_interval=10,
        timeout=60,
    )

    [copiar_1, copiar_2] >> verificar_todos
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("exemplo_copia_arquivos", start_date=datetime(2024, 1, 1), schedule_interval="@once", catchup=False) as dag:
    copiar_arquivos = BashOperator(
        task_id="copiar_arquivos",
        bash_command="cp /tmp/origem.txt /tmp/destino.txt"
    )
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from include.transformacoes import extracao, transformacao, carga

with DAG("etl_exemplo_parametrizado", start_date=datetime(2024, 1, 1), schedule_interval="@daily", catchup=False) as dag:

    extrair = PythonOperator(task_id="extrair", python_callable=extracao.executar)
    transformar = PythonOperator(task_id="transformar", python_callable=transformacao.executar)
    carregar = PythonOperator(task_id="carregar", python_callable=carga.executar)

    extrair >> transformar >> carregar
