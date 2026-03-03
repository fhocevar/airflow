from airflow.sensors.base import BaseSensorOperator
from airflow.exceptions import AirflowException
import os
import subprocess
import glob

class ArquivosOuDiretoriosSensor(BaseSensorOperator):
    def __init__(self, caminho: str, remoto=False, ssh_host=None, tipo="arquivo", padrao=None, minimo=1, **kwargs):
        """
        :param caminho: Caminho base (pasta para glob ou verificação de diretório)
        :param remoto: Verifica via SSH se True
        :param ssh_host: Host SSH remoto (ex: user@192.168.0.10)
        :param tipo: "arquivo", "diretorio", ou "glob"
        :param padrao: Padrão glob, como "*.csv" (usado se tipo="glob")
        :param minimo: Quantidade mínima de arquivos encontrados (usado em glob)
        """
        super().__init__(**kwargs)
        self.caminho = caminho
        self.remoto = remoto
        self.ssh_host = ssh_host
        self.tipo = tipo
        self.padrao = padrao
        self.minimo = minimo

    def poke(self, context):
        if self.remoto:
            if not self.ssh_host:
                raise AirflowException("ssh_host deve ser informado para uso remoto.")
            if self.tipo == "diretorio":
                comando = f"ssh {self.ssh_host} 'test -d {self.caminho}'"
            elif self.tipo == "arquivo":
                comando = f"ssh {self.ssh_host} 'test -f {self.caminho}'"
            elif self.tipo == "glob":
                comando = f"ssh {self.ssh_host} 'ls {self.caminho}/{self.padrao} 2>/dev/null | wc -l'"
                resultado = subprocess.run(comando, shell=True, stdout=subprocess.PIPE, text=True)
                quantidade = int(resultado.stdout.strip())
                self.log.info(f"Encontrados {quantidade} arquivos no padrão '{self.padrao}' via SSH.")
                return quantidade >= self.minimo
            else:
                raise AirflowException("Tipo não suportado.")
            resultado = subprocess.run(comando, shell=True)
            return resultado.returncode == 0
        else:
            if self.tipo == "diretorio":
                existe = os.path.isdir(self.caminho)
            elif self.tipo == "arquivo":
                existe = os.path.isfile(self.caminho)
            elif self.tipo == "glob":
                arquivos = glob.glob(os.path.join(self.caminho, self.padrao or "*"))
                self.log.info(f"Encontrados {len(arquivos)} arquivos localmente no padrão '{self.padrao}'.")
                return len(arquivos) >= self.minimo
            else:
                raise AirflowException("Tipo não suportado.")
            return existe
