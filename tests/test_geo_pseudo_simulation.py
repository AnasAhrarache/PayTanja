"""Tests : haversine, pseudonymisation, générateur."""
from datetime import datetime, timedelta, timezone

import pytest

from commun.geo import haversine_km
from commun.pseudo import pseudonymiser
from commun.referentiel import VILLES, villes_lointaines
from generateur.simulation import Simulateur


def test_haversine_points_identiques():
    assert haversine_km(35.0, -5.0, 35.0, -5.0) == 0


def test_haversine_tanger_agadir():
    # distance de référence à vol d'oiseau ≈ 689 km
    assert haversine_km(*VILLES["Tanger"], *VILLES["Agadir"]) == pytest.approx(689, abs=5)


def test_haversine_symetrique_et_paris_londres():
    d1 = haversine_km(48.8566, 2.3522, 51.5074, -0.1278)
    d2 = haversine_km(51.5074, -0.1278, 48.8566, 2.3522)
    assert d1 == pytest.approx(d2) and d1 == pytest.approx(344, abs=2)


def test_chaque_ville_a_une_ville_lointaine():
    assert all(villes_lointaines(v) for v in VILLES)


def test_pseudonymisation_deterministe_et_dependante_de_la_cle():
    a = pseudonymiser("C0042", b"k" * 32)
    assert a == pseudonymiser("C0042", b"k" * 32)
    assert a != pseudonymiser("C0042", b"z" * 32)
    assert a != pseudonymiser("C0043", b"k" * 32)
    assert a.startswith("P") and len(a) == 17
    assert pseudonymiser("C0042", None) == "C0042"


def test_simulateur_debit_et_champs():
    sim = Simulateur(graine=1, tx_par_seconde=25)
    t = datetime(2026, 12, 1, tzinfo=timezone.utc)
    txs = []
    for i in range(100):                      # 10 s
        sim.tick(t + timedelta(seconds=i / 10), 0.1)
        txs += sim.prochaines(t + timedelta(seconds=i / 10))
    assert len(txs) >= 200
    champs = {"tx_id", "carte_id", "montant", "ville", "lat", "lon", "commercant_id", "ts",
              "fraude_injectee", "type_fraude", "scenario_id"}
    assert all(champs <= set(x) for x in txs)
    assert len({x["tx_id"] for x in txs}) == len(txs)


def test_injection_de_chaque_scenario():
    sim = Simulateur(graine=3, tx_par_seconde=0, taux={})
    t = datetime(2026, 12, 1, tzinfo=timezone.utc)
    for typ in ("montant_anormal", "rafale", "voyage_impossible", "commercant_risque"):
        sim.injecter(typ, t, carte="C0001")
    txs = sim.prochaines(t + timedelta(hours=1))
    par_type = {}
    for x in txs:
        par_type.setdefault(x["type_fraude"], []).append(x)
    assert len(par_type["rafale"]) == 8
    assert len(par_type["montant_anormal"]) == 1
    assert len(par_type["voyage_impossible"]) == 1 and len(par_type[None]) == 1   # aller légitime
    assert par_type["commercant_risque"][0]["commercant_id"] in sim.surveilles
    m = par_type["montant_anormal"][0]["montant"]
    assert m > 10 * sim.profils["C0001"]["moyenne"]
