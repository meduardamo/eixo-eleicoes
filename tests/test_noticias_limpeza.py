import unittest
from datetime import datetime
from unittest.mock import MagicMock

from outros.noticias_eleicoes_scraper import BRT, faixas_antigas, limpar_antigas

AGORA = datetime(2026, 12, 1, 6, 15, tzinfo=BRT)  # corte: 16/11/2026 00:00


def _aba(datas):
    aba = MagicMock(id=7)
    aba.row_values.return_value = ["titulo", "data"]
    aba.col_values.return_value = ["data"] + datas
    return aba


class TestLimpeza(unittest.TestCase):
    def test_faixas_de_baixo_para_cima_e_data_ruim_fica(self):
        corte = datetime(2026, 11, 16, tzinfo=BRT)
        datas = ["30/11/2026 10:00", "15/11/2026 23:59", "1/11/2026 08:00",
                 "", "sem data", "16/11/2026 00:00", "02/11/2026 09:00"]
        self.assertEqual(faixas_antigas(datas, corte), [(8, 8), (3, 4)])

    def test_apaga_as_linhas_certas(self):
        aba = _aba(["30/11/2026 10:00", "29/11/2026 10:00", "10/11/2026 10:00"])
        self.assertEqual(limpar_antigas(aba, AGORA), 1)
        ped = aba.spreadsheet.batch_update.call_args[0][0]["requests"]
        faixa = ped[0]["deleteDimension"]["range"]
        self.assertEqual((faixa["sheetId"], faixa["startIndex"], faixa["endIndex"]), (7, 3, 4))

    def test_freio_quando_seria_mais_da_metade(self):
        aba = _aba(["30/11/2026 10:00", "01/11/2026 10:00", "02/11/2026 10:00"])
        self.assertEqual(limpar_antigas(aba, AGORA), 0)
        aba.spreadsheet.batch_update.assert_not_called()

    def test_nada_antigo(self):
        aba = _aba(["30/11/2026 10:00"])
        self.assertEqual(limpar_antigas(aba, AGORA), 0)
        aba.spreadsheet.batch_update.assert_not_called()


if __name__ == "__main__":
    unittest.main()
