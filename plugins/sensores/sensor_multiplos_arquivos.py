from __future__ import annotations

from typing import List, Optional
import os

from airflow.sensors.base import BaseSensorOperator


class MultiplosArquivosSensor(BaseSensorOperator):
    """
    Verifica se todos os caminhos informados existem.
    - remoto=False: verifica localmente no filesystem do worker
    - remoto=True: (placeholder) você pode estender para SSH/SFTP se quiser
    """

    def __init__(
        self,
        caminhos: List[str],
        remoto: bool = False,
        ssh_host: Optional[str] = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.caminhos = caminhos
        self.remoto = remoto
        self.ssh_host = ssh_host

    def poke(self, context):
        if self.remoto:
            # Mantido como "não implementado" por enquanto.
            # Se você quiser, depois eu adapto com SSHHook/SFTPHook.
            raise NotImplementedError("Validação remota não implementada neste sensor.")

        faltando = [c for c in self.caminhos if not os.path.exists(c)]

        if faltando:
            self.log.info("Aguardando arquivos. Faltando: %s", faltando)
            return False

        self.log.info("Todos os arquivos encontrados: %s", self.caminhos)
        return True
