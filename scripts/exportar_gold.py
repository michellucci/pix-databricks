"""Exporta a Gold pelo SQL Warehouse sem dependências externas."""
import csv
import io
import json
import os
import re
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

COLUNAS = [
    "competencia", "estado", "qtd_pix_enviados_pf", "qtd_pix_enviados_pj",
    "valor_pix_enviados_pf", "valor_pix_enviados_pj",
]
SQL = """
SELECT date_format(competencia, 'yyyy-MM') AS competencia, estado,
       qtd_pix_enviados_pf, qtd_pix_enviados_pj,
       valor_pix_enviados_pf, valor_pix_enviados_pj
FROM workspace.gold.pix_estado_mes
ORDER BY competencia, estado
"""


class Databricks:
    def __init__(self):
        self.host = os.environ["DATABRICKS_HOST"].strip().rstrip("/")
        self.token = os.environ["DATABRICKS_TOKEN"].strip()
        if not self.host.startswith("https://") or not self.token:
            raise ValueError("Confira os Secrets do Databricks.")

    def api(self, caminho, dados=None):
        # Os links de paginação usados aqui devem permanecer na API do workspace.
        if not caminho.startswith("/api/"):
            raise ValueError("Caminho de API inesperado.")
        request = Request(
            self.host + caminho,
            data=json.dumps(dados).encode() if dados is not None else None,
            headers={"Authorization": f"Bearer {self.token}",
                     "Content-Type": "application/json"},
        )
        for tentativa in range(4):
            try:
                with urlopen(request, timeout=60) as response:
                    return json.load(response)
            except HTTPError as erro:
                if erro.code not in (429, 500, 502, 503, 504):
                    raise RuntimeError(f"Databricks: HTTP {erro.code}.") from None
            except (URLError, TimeoutError, ConnectionError):
                pass
            if tentativa == 3:
                raise RuntimeError("Databricks indisponível após quatro tentativas.")
            time.sleep(5 * (2 ** tentativa))


def aguardar_gold(cliente, inicio):
    """Aguarda uma execução bem-sucedida iniciada após o começo da coleta."""
    if not inicio:
        print("Exportação manual da Gold atual.", flush=True)
        return
    inicio_ms = int(datetime.fromisoformat(inicio.replace("Z", "+00:00")).timestamp() * 1000)
    jobs = cliente.api("/api/2.2/jobs/list?" + urlencode({"name": "job_pix_raw_to_bronze"}))
    encontrados = jobs.get("jobs", [])
    if len(encontrados) != 1 or jobs.get("has_more"):
        raise ValueError("Esperado um único job chamado job_pix_raw_to_bronze.")
    job_id = encontrados[0]["job_id"]
    prazo = time.monotonic() + 30 * 60
    tarefas = {"task_pix_raw_to_bronze", "task_pix_bronze_to_silver", "task_pix_silver_to_gold"}
    while time.monotonic() < prazo:
        resposta = cliente.api("/api/2.2/jobs/runs/list?" + urlencode({
            "job_id": job_id, "start_time_from": inicio_ms, "limit": 25,
        }))
        runs = resposta.get("runs", [])
        if runs:
            run = cliente.api("/api/2.2/jobs/runs/get?" + urlencode({"run_id": runs[0]["run_id"]}))
            estado = run["state"]
            print(f"Job {job_id}, execução {run['run_id']}: {estado.get('life_cycle_state')}", flush=True)
            if estado.get("life_cycle_state") in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
                concluidas = {t["task_key"] for t in run.get("tasks", [])
                             if t.get("state", {}).get("result_state") == "SUCCESS"}
                if estado.get("result_state") != "SUCCESS" or not tarefas <= concluidas:
                    raise RuntimeError("O processamento Bronze → Silver → Gold não terminou com sucesso.")
                return
        else:
            print("Aguardando o gatilho de chegada de arquivos iniciar o job...", flush=True)
        time.sleep(20)
    raise TimeoutError("A Gold não foi confirmada em 30 minutos; publicação cancelada.")


def consultar_gold(cliente, warehouse):
    if not warehouse:
        raise ValueError("Configure a variável DATABRICKS_WAREHOUSE_ID no GitHub.")
    resposta = cliente.api("/api/2.0/sql/statements", {
        "warehouse_id": warehouse, "statement": SQL,
        "disposition": "INLINE", "format": "JSON_ARRAY",
        "wait_timeout": "10s", "on_wait_timeout": "CONTINUE",
    })
    statement_id = resposta["statement_id"]
    prazo = time.monotonic() + 5 * 60
    while resposta["status"]["state"] in {"PENDING", "RUNNING"}:
        if time.monotonic() >= prazo:
            cliente.api(f"/api/2.0/sql/statements/{statement_id}/cancel", {})
            raise TimeoutError("A consulta SQL excedeu cinco minutos.")
        time.sleep(5)
        resposta = cliente.api(f"/api/2.0/sql/statements/{statement_id}")
    if resposta["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"Consulta SQL terminou em {resposta['status']['state']}.")
    manifest = resposta["manifest"]
    if manifest.get("truncated"):
        raise ValueError("Resultado SQL truncado; CSV não será alterado.")
    if [c["name"] for c in manifest["schema"]["columns"]] != COLUNAS:
        raise ValueError("Colunas SQL diferentes do contrato do painel.")
    resultado = resposta.get("result", {})
    linhas = list(resultado.get("data_array", []))
    while resultado.get("next_chunk_internal_link"):
        resultado = cliente.api(resultado["next_chunk_internal_link"])
        linhas.extend(resultado.get("data_array", []))
    if len(linhas) != manifest["total_row_count"]:
        raise ValueError("Resultado SQL incompleto.")
    return linhas


def gerar_csv(linhas, destino):
    if not linhas:
        raise ValueError("A Gold está vazia.")
    chaves = set()
    for linha in linhas:
        if len(linha) != len(COLUNAS):
            raise ValueError("Quantidade de colunas inválida.")
        mes, estado, *metricas = linha
        if not isinstance(mes, str) or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", mes):
            raise ValueError("Competência inválida.")
        if not isinstance(estado, str) or not estado.strip():
            raise ValueError("Estado vazio.")
        if (mes, estado) in chaves:
            raise ValueError("Estado e competência duplicados.")
        chaves.add((mes, estado))
        for i, valor in enumerate(metricas):
            try:
                numero = Decimal(str(valor))
            except InvalidOperation:
                raise ValueError("Métrica inválida.") from None
            if not numero.is_finite() or numero < 0 or (i < 2 and numero != numero.to_integral_value()):
                raise ValueError("Métrica negativa, não finita ou quantidade fracionária.")
    if destino.exists():
        with destino.open(encoding="utf-8-sig", newline="") as arquivo:
            anteriores = {(r["competencia"], r["estado"]) for r in csv.DictReader(arquivo)}
        if not anteriores <= chaves:
            raise ValueError("A exportação removeria dados já publicados; revise a Gold.")
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(COLUNAS)
    writer.writerows(sorted(linhas, key=lambda r: (r[0], r[1])))
    temporario = destino.with_suffix(".csv.tmp")
    temporario.write_text(buffer.getvalue(), encoding="utf-8", newline="")
    temporario.replace(destino)
    print(f"CSV validado: {len(linhas)} linhas, até {max(r[0] for r in linhas)}.", flush=True)


def main():
    cliente = Databricks()
    aguardar_gold(cliente, os.environ.get("COLETA_INICIADA_EM", ""))
    linhas = consultar_gold(cliente, os.environ.get("DATABRICKS_WAREHOUSE_ID", "").strip())
    gerar_csv(linhas, Path("docs/pix_estado_mes.csv"))


if __name__ == "__main__":
    main()
