from airflow.models import BaseOperator
import subprocess

class OperadorSimulado(BaseOperator):
    def __init__(self, destino: str, **kwargs):
        super().__init__(**kwargs)
        self.destino = destino

    def execute(self, context):
        comando = f'echo "conteúdo de teste" > {self.destino}'
        self.log.info(f"[OperadorSimulado] Criando arquivo simulado: {comando}")
        subprocess.run(comando, shell=True, check=True)
