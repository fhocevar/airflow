from airflow.models import BaseOperator
import subprocess

class OperadorSCP(BaseOperator):
    def __init__(self, origem: str, destino: str, **kwargs):
        super().__init__(**kwargs)
        self.origem = origem
        self.destino = destino

    def execute(self, context):
        comando = f"scp {self.origem} {self.destino}"
        self.log.info(f"[OperadorSCP] Iniciando comando: {comando}")

        try:
            resultado = subprocess.run(
                comando,
                shell=True,
                check=True,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            self.log.info(f"[OperadorSCP] Arquivo transferido com sucesso.")
            self.log.debug(f"[stdout]: {resultado.stdout}")
            if resultado.stderr:
                self.log.debug(f"[stderr]: {resultado.stderr}")

        except subprocess.CalledProcessError as e:
            self.log.error(f"[OperadorSCP] Falha ao executar SCP: {e}")
            self.log.error(f"[stderr]: {e.stderr}")
            raise RuntimeError(f"Ocorreu um erro ao copiar arquivo via SCP:\n{e.stderr}")
