"""Tests unitaires des règles à état (sans Spark)."""
from commun.referentiel import VILLES
from streaming.regles import (etat_vide, rafale_adaptative, rapport_rafale, rapport_voyage, score,
                              seuil_rafale, traiter_carte)

T0 = 1_800_000_000_000  # ms


def tx(i, dt_s, ville="Tanger"):
    lat, lon = VILLES[ville]
    return {"ts_ms": T0 + int(dt_s * 1000), "tx_id": f"t{i}", "lat": lat, "lon": lon, "ville": ville}


def test_rafale_alerte_sur_la_sixieme_transaction():
    etat, res = traiter_carte(etat_vide(), [tx(i, i * 5) for i in range(8)])
    alertes = [r["tx_id"] for r in res if r["rafale"]]
    assert alertes == ["t5"]                     # une seule alerte, portée par la 6e transaction
    assert [r["nb_1min"] for r in res][:6] == [1, 2, 3, 4, 5, 6]


def test_cinq_transactions_ne_declenchent_pas():
    _, res = traiter_carte(etat_vide(), [tx(i, i * 5) for i in range(5)])
    assert not any(r["rafale"] for r in res)


def test_rafale_a_cheval_sur_une_frontiere_de_minute():
    # 6 transactions entre 00:57 et 01:03 : une fenêtre fixe [00:00, 01:00) n'en verrait que 3
    debut = 57
    _, res = traiter_carte(etat_vide(), [tx(i, debut + i * 1.2) for i in range(6)])
    assert sum(r["rafale"] for r in res) == 1


def test_transactions_espacees_de_plus_d_une_minute():
    _, res = traiter_carte(etat_vide(), [tx(i, i * 15) for i in range(10)])   # 4 par minute
    assert not any(r["rafale"] for r in res)


def test_rafale_incrementale_entre_micro_batchs_et_nouvel_episode():
    etat = etat_vide()
    etat, r1 = traiter_carte(etat, [tx(i, i) for i in range(4)])
    etat, r2 = traiter_carte(etat, [tx(i, i) for i in range(4, 7)])
    assert [r["tx_id"] for r in r2 if r["rafale"]] == ["t5"]
    # 10 minutes plus tard, nouvel épisode -> nouvelle alerte
    etat, r3 = traiter_carte(etat, [tx(100 + i, 600 + i) for i in range(6)])
    assert [r["tx_id"] for r in r3 if r["rafale"]] == ["t105"]


def test_rejeu_d_un_tx_id_deja_vu_est_ignore():
    etat, _ = traiter_carte(etat_vide(), [tx(i, i) for i in range(6)])
    etat, res = traiter_carte(etat, [tx(5, 5)])
    assert res == []


def test_desordre_dans_le_micro_batch():
    lots = [tx(i, i * 3) for i in range(7)]
    _, res = traiter_carte(etat_vide(), list(reversed(lots)))
    assert [r["tx_id"] for r in res if r["rafale"]] == ["t5"]


def test_voyage_impossible_tanger_agadir():
    _, res = traiter_carte(etat_vide(), [tx(1, 0, "Tanger"), tx(2, 600, "Agadir")])
    assert [r["tx_id"] for r in res if r["voyage"]] == ["t2"]
    r = res[1]
    assert r["voyage_ville_precedente"] == "Tanger" and r["voyage_distance_km"] > 600


def test_pas_de_voyage_sous_300_km_ou_apres_30_min():
    _, res = traiter_carte(etat_vide(), [tx(1, 0, "Rabat"), tx(2, 60, "Casablanca")])
    assert not any(r["voyage"] for r in res)            # 85 km
    _, res = traiter_carte(etat_vide(), [tx(1, 0, "Tanger"), tx(2, 31 * 60, "Agadir")])
    assert not any(r["voyage"] for r in res)            # 31 min


def test_voyage_une_seule_alerte_par_episode():
    lots = [tx(1, 0, "Tanger"), tx(2, 60, "Agadir"), tx(3, 120, "Tanger")]
    _, res = traiter_carte(etat_vide(), lots)
    assert [r["tx_id"] for r in res if r["voyage"]] == ["t2"]


def test_purge_de_l_etat():
    etat, _ = traiter_carte(etat_vide(), [tx(i, i) for i in range(3)])
    etat, _ = traiter_carte(etat, [tx(9, 3600)])
    assert [e[1] for e in etat["evts"]] == ["t9"]


# ------------------------------------------------------------------ rafale adaptative et scores
def alertes_adaptatives(lots, seuil):
    etat, sortie = etat_vide(), []
    for lot in lots:
        etat, res = traiter_carte(etat, lot)
        sortie += [r["tx_id"] for r in res if rafale_adaptative(r["nb_1min"], r["nb_1min_prec"], seuil)]
    return sortie


def test_adaptative_identique_a_la_regle_fixe_au_seuil_de_l_enonce():
    # deux épisodes, traités en un ou plusieurs micro-batchs : mêmes alertes que le drapeau d'épisode
    evts = [tx(i, i * 4) for i in range(9)] + [tx(100 + i, 600 + i) for i in range(7)]
    _, res = traiter_carte(etat_vide(), evts)
    attendu = [r["tx_id"] for r in res if r["rafale"]]
    assert attendu == ["t5", "t105"]
    assert alertes_adaptatives([evts], 5) == attendu
    assert alertes_adaptatives([[e] for e in evts], 5) == attendu


def test_adaptative_attend_le_seuil_de_la_carte():
    evts = [tx(i, i * 2) for i in range(12)]
    assert alertes_adaptatives([evts], 8.4) == ["t8"]          # la 9e transaction dépasse 8,4
    assert alertes_adaptatives([evts[:8]], 8.4) == []


def test_seuil_jamais_sous_celui_de_l_enonce():
    assert seuil_rafale(1.0, 0.1) == 5.0
    assert seuil_rafale(4.0, 1.8, k=2.5) == 8.5


def test_score_borne_et_croissant():
    v = [score(x) for x in (0.5, 1, 1.5, 2, 10, 1000)]
    assert v[0] == v[1] == 0.5 and v[3] == 0.75 and v == sorted(v) and v[-1] <= 1


def test_score_rafale_rapide_superieur_a_rafale_lente():
    assert score(rapport_rafale(10, 5)) > 0.9 > 0.65 > score(rapport_rafale(55, 5))
    assert rapport_rafale(0, 5) > 1                            # pas de division par zéro


def test_rapport_voyage_vaut_1_a_la_limite_de_la_regle():
    assert abs(rapport_voyage(300, 1800) - 1) < 1e-9
    assert rapport_voyage(689, 60) > 60


def test_etat_d_une_version_anterieure_accepte():
    ancien = {"evts": [], "rafale_en_cours": False, "voyage_fin_ms": 0}      # checkpoint sans nb_prec
    _, res = traiter_carte(ancien, [tx(1, 0)])
    assert res[0]["nb_1min_prec"] == 0
