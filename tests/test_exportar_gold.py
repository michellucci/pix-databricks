import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("exportar", Path(__file__).parents[1] / "scripts/exportar_gold.py")
exportar = importlib.util.module_from_spec(spec)
spec.loader.exec_module(exportar)


class ExportacaoTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.destino = Path(self.temp.name) / "pix.csv"
        self.linha = ["2026-12", "Acre", "10", "2", "123.45", "50.00"]

    def test_csv_compativel_com_painel(self):
        exportar.gerar_csv([self.linha], self.destino)
        texto = self.destino.read_text()
        self.assertEqual(texto.splitlines()[0], ",".join(exportar.COLUNAS))
        self.assertIn("2026-12,Acre,10,2,123.45,50.00", texto)

    def test_dados_invalidos_preservam_csv(self):
        exportar.gerar_csv([self.linha], self.destino)
        original = self.destino.read_bytes()
        invalidos = [[], [self.linha, self.linha]]
        for valor in [None, "NaN", "Infinity", "-1", "1.5"]:
            linha = self.linha.copy()
            linha[2] = valor
            invalidos.append([linha])
        invalidos.append([["2026-13", *self.linha[1:]]])
        for linhas in invalidos:
            with self.subTest(linhas=linhas), self.assertRaises(ValueError):
                exportar.gerar_csv(linhas, self.destino)
            self.assertEqual(original, self.destino.read_bytes())

    def test_impede_perda_de_historico(self):
        exportar.gerar_csv([self.linha], self.destino)
        with self.assertRaises(ValueError):
            exportar.gerar_csv([["2026-11", *self.linha[1:]]], self.destino)

    def resposta(self, linhas, total=1):
        return {"statement_id": "123", "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": [{"name": c} for c in exportar.COLUNAS]},
                             "total_row_count": total},
                "result": {"data_array": linhas}}

    def test_consulta_aguarda_e_pagina(self):
        resposta = self.resposta([], total=1)
        resposta["result"]["next_chunk_internal_link"] = "/api/2.0/sql/statements/123/result/chunks/1"
        cliente = Mock()
        cliente.api.side_effect = [
            {"statement_id": "123", "status": {"state": "PENDING"}},
            resposta, {"data_array": [self.linha]},
        ]
        with patch.object(exportar.time, "sleep"):
            self.assertEqual(exportar.consultar_gold(cliente, "warehouse"), [self.linha])

    def test_rejeita_resultado_truncado_ou_incompleto(self):
        for truncado in [False, True]:
            resposta = self.resposta([])
            resposta["manifest"]["truncated"] = truncado
            with self.subTest(truncado=truncado), self.assertRaises(ValueError):
                exportar.consultar_gold(Mock(api=Mock(return_value=resposta)), "warehouse")

    def test_falha_sql(self):
        resposta = {"statement_id": "123", "status": {"state": "FAILED"}}
        with self.assertRaises(RuntimeError):
            exportar.consultar_gold(Mock(api=Mock(return_value=resposta)), "warehouse")

    def test_aguarda_todas_as_camadas(self):
        cliente = Mock()
        cliente.api.side_effect = [
            {"jobs": [{"job_id": 1}]}, {"runs": []},
            {"runs": [{"run_id": 2}]},
            {"run_id": 2, "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"},
             "tasks": [{"task_key": k, "state": {"result_state": "SUCCESS"}}
                       for k in ["task_pix_raw_to_bronze", "task_pix_bronze_to_silver", "task_pix_silver_to_gold"]]},
        ]
        with patch.object(exportar.time, "sleep"):
            exportar.aguardar_gold(cliente, "2026-12-04T01:00:00Z")
        self.assertIn("start_time_from=", cliente.api.call_args_list[1].args[0])

    def test_falha_job_impede_exportacao(self):
        cliente = Mock()
        cliente.api.side_effect = [
            {"jobs": [{"job_id": 1}]}, {"runs": [{"run_id": 2}]},
            {"run_id": 2, "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED"}},
        ]
        with self.assertRaises(RuntimeError):
            exportar.aguardar_gold(cliente, "2026-12-04T01:00:00Z")


if __name__ == "__main__":
    unittest.main()
