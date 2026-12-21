"""Tests de la construction des alertes d'un micro-batch (règles sans état + indicateurs)."""
from datetime import datetime

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("pyspark")
from streaming.app import construire_alertes  # noqa: E402

COLS = ["tx_id", "carte_id", "montant", "ville", "commercant_id", "ts", "nb_1min", "rafale",
        "voyage", "voyage_ville_precedente", "voyage_distance_km", "voyage_ecart_s",
        "nb_1min_prec", "duree_6tx_s"]


def lot():
    t = datetime(2026, 12, 1, 10, 0, 0)
    return pd.DataFrame([
        ("t1", "C1", 50.0, "Tanger", "M001", t, 1, False, False, None, None, None, 0, 0.0),
        ("t2", "C1", 1500.0, "Tanger", "M001", t, 2, False, False, None, None, None, 1, 20.0),    # 15x la moyenne
        ("t3", "C2", 900.0, "Rabat", "M013", t, 6, True, False, None, None, None, 5, 10.0),       # 1,8x
        ("t4", "C3", 99999.0, "Agadir", "M002", t, 1, False, True, "Tanger", 689.0, 60.0, 0, 0.0),  # carte sans moyenne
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
    assert {"tx_id", "regle", "score", "carte_id", "ts"} <= set(a) and 0 < a["score"] <= 1


def test_scores_gradues():
    res = {(a["tx_id"], a["regle"]): a["score"] for a in construire_alertes(lot(), {"C1": 100.0}, {"M013": "x"})}
    assert res[("t2", "montant_anormal")] == pytest.approx(1 - 0.5 / 1.5, abs=1e-3)      # 15x pour un seuil de 10x
    assert res[("t3", "rafale")] == pytest.approx(1 - 0.5 / (36 / 5), abs=1e-3)          # 6 en 10 s = 36/min
    assert res[("t4", "voyage_impossible")] > 0.98                                       # 689 km en 1 min
    assert res[("t3", "commercant_risque")] == 1.0                                       # appartenance : binaire


def test_rafale_adaptative_selon_le_seuil_de_la_carte():
    regles = lambda seuils: {(a["tx_id"], a["regle"]) for a in construire_alertes(lot(), None, {}, seuils)}  # noqa: E731
    assert ("t3", "rafale_adaptative") in regles({"C2": 5.0})
    # Carte habituellement très active : la règle de l'énoncé alerte, pas la variante
    assert ("t3", "rafale_adaptative") not in regles({"C2": 8.4}) and ("t3", "rafale") in regles({"C2": 8.4})
    assert ("t3", "rafale_adaptative") not in regles(None)                 # Gold pas encore calculé
