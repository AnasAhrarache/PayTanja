"""Tests de la construction des alertes d'un micro-batch (règles sans état + indicateurs)."""
from datetime import datetime

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("pyspark")
from streaming.app import construire_alertes  # noqa: E402

COLS = ["tx_id", "carte_id", "montant", "ville", "commercant_id", "ts", "nb_1min", "rafale",
        "voyage", "voyage_ville_precedente", "voyage_distance_km", "voyage_ecart_s"]


def lot():
    t = datetime(2026, 12, 1, 10, 0, 0)
    return pd.DataFrame([
        ("t1", "C1", 50.0, "Tanger", "M001", t, 1, False, False, None, None, None),
        ("t2", "C1", 1500.0, "Tanger", "M001", t, 2, False, False, None, None, None),    # 15x la moyenne
        ("t3", "C2", 900.0, "Rabat", "M013", t, 6, True, False, None, None, None),       # 1,8x
        ("t4", "C3", 99999.0, "Agadir", "M002", t, 1, False, True, "Tanger", 689.0, 60.0),  # carte sans moyenne
    ], columns=COLS)


def test_quatre_regles():
    moy = {"C1": 100.0, "C2": 500.0}
    res = {(a["tx_id"], a["regle"]) for a in construire_alertes(lot(), moy, {"M013": "test"})}
    assert res == {("t2", "montant_anormal"), ("t3", "rafale"), ("t3", "commercant_risque"),
                   ("t4", "voyage_impossible")}


def test_seuil_strict_de_10_fois():
    l = lot()
    l.loc[1, "montant"] = 1000.0          # exactement 10x : « supérieur à » -> pas d'alerte
    res = construire_alertes(l, {"C1": 100.0}, {})
    assert not any(a["regle"] == "montant_anormal" for a in res)


def test_demarrage_a_froid_sans_gold():
    res = {(a["tx_id"], a["regle"]) for a in construire_alertes(lot(), None, {"M013": "x"})}
    assert ("t2", "montant_anormal") not in res and ("t3", "rafale") in res


def test_champs_obligatoires_de_l_alerte():
    a = construire_alertes(lot(), {"C1": 100.0}, {})[0]
    assert {"tx_id", "regle", "score", "carte_id", "ts"} <= set(a) and a["score"] == 1.0
