from airflow.sensors.base import BaseSensorOperator
from airflow.exceptions import AirflowException
import os
import subprocess

class ArquivoExisteSensor(BaseSensorOperator):
    def __init__(self, caminho_arquivo: str, remoto=False, ssh_host=None, **kwargs):
        super().__init__(**kwargs)
        self.caminho_arquivo = caminho_arquivo
        self.remoto = remoto
        self.ssh_host = ssh_host

    def poke(self, context):
        if self.remoto:
            if not self.ssh_host:
                raise AirflowException("ssh_host deve ser informado para verificação remota.")
            comando = f"ssh {self.ssh_host} 'test -f {self.caminho_arquivo}'"
            self.log.info(f"Verificando arquivo remoto via SSH: {comando}")
            resultado = subprocess.run(comando, shell=True)
            return resultado.returncode == 0
        else:
            self.log.info(f"Verificando arquivo local: {self.caminho_arquivo}")
            return os.path.isfile(self.caminho_arquivo)
