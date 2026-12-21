"""Logique des règles à état (rafale, voyage impossible) — fonctions pures.

Appelée par l'opérateur à état `applyInPandasWithState` (une instance d'état par
carte_id) et testée sans Spark dans tests/test_regles.py.

État d'une carte (sérialisé en JSON dans le state store de Spark) :
  evts            : [[ts_ms, tx_id, lat, lon, ville], ...] des 30 dernières minutes (event time)
  rafale_en_cours : True tant que la fenêtre glissante d'1 min contient > 5 transactions
  voyage_fin_ms   : fin de la période de suppression après une alerte « voyage »
  nb_prec         : compte de la fenêtre à la transaction précédente (rafale adaptative)

Choix de fenêtre pour la rafale : fenêtre GLISSANTE ancrée sur chaque transaction,
(t - 60 s, t]. Contrairement à une fenêtre fixe (tumbling) elle ne rate pas une rafale
à cheval sur deux fenêtres ; contrairement à une fenêtre glissante à pas fixe (sliding)
elle ne produit pas plusieurs alertes pour la même rafale : on alerte UNE fois, sur la
transaction qui fait passer le compte à 6 (son tx_id est porté par l'alerte), puis on
se tait jusqu'à ce que la fenêtre redescende à ≤ 5 (fin de l'épisode).
"""
from commun.geo import haversine_km

FENETRE_RAFALE_MS = 60_000
SEUIL_RAFALE = 5                    # « plus de 5 transactions en 1 minute »
FENETRE_VOYAGE_MS = 30 * 60_000     # « en moins de 30 minutes »
DISTANCE_VOYAGE_KM = 300.0          # « villes distantes de plus de 300 km »
VITESSE_MIN_KMH = DISTANCE_VOYAGE_KM / (FENETRE_VOYAGE_MS / 3_600_000)     # 600 km/h
K_ECARTS_TYPES = 2.5                # rafale adaptative : seuil = moyenne + k écarts-types


def etat_vide() -> dict:
    return {"evts": [], "rafale_en_cours": False, "voyage_fin_ms": 0, "nb_prec": 0}


def traiter_carte(etat: dict, nouvelles: list[dict]) -> tuple[dict, list[dict]]:
    """Applique les deux règles aux nouvelles transactions d'une carte.

    nouvelles : dicts avec ts_ms, tx_id, lat, lon, ville.
    Retourne (nouvel état, résultats) ; un résultat par transaction NON déjà vue :
    {tx_id, nb_1min, nb_1min_prec, duree_6tx_s, rafale, voyage, voyage_ville_precedente,
    voyage_distance_km, voyage_ecart_s}.
    nb_1min_prec (compte à la transaction précédente de la carte) et duree_6tx_s (temps écoulé
    entre la 6e transaction la plus récente et celle-ci) servent à la rafale adaptative et aux scores.
    """
    evts = [list(e) for e in etat.get("evts", [])]
    deja_vus = {e[1] for e in evts}
    rafale_en_cours = etat.get("rafale_en_cours", False)
    voyage_fin_ms = etat.get("voyage_fin_ms", 0)
    nb_prec = etat.get("nb_prec", 0)
    resultats = []

    for tx in sorted(nouvelles, key=lambda x: (x["ts_ms"], x["tx_id"])):
        if tx["tx_id"] in deja_vus:          # rejeu / doublon : ignoré (pas de 2e alerte)
            continue
        t = tx["ts_ms"]

        # --- Rafale : nombre de transactions dans (t - 60 s, t], celle-ci comprise
        fenetre = [e[0] for e in evts if t - FENETRE_RAFALE_MS < e[0] <= t]
        nb = 1 + len(fenetre)
        # Durée des SEUIL_RAFALE + 1 = 6 dernières transactions (ou moins si la fenêtre en a moins)
        duree_s = (t - sorted(fenetre)[-SEUIL_RAFALE:][0]) / 1000.0 if fenetre else 0.0
        rafale = False
        if nb > SEUIL_RAFALE:
            if not rafale_en_cours:
                rafale = True
                rafale_en_cours = True
        else:
            rafale_en_cours = False

        # --- Voyage impossible : une transaction à moins de 30 min et à plus de 300 km
        voyage, ville_prec, dist_max, ecart_s = False, None, None, None
        for e in evts:
            ecart = abs(t - e[0])
            if ecart < FENETRE_VOYAGE_MS:
                d = haversine_km(tx["lat"], tx["lon"], e[2], e[3])
                if d > DISTANCE_VOYAGE_KM and (dist_max is None or d > dist_max):
                    dist_max, ville_prec, ecart_s = d, e[4], ecart / 1000.0
        if dist_max is not None and t >= voyage_fin_ms:
            voyage = True
            voyage_fin_ms = t + FENETRE_VOYAGE_MS   # une alerte par carte et par épisode de 30 min

        evts.append([t, tx["tx_id"], tx["lat"], tx["lon"], tx["ville"]])
        deja_vus.add(tx["tx_id"])
        resultats.append({
            "tx_id": tx["tx_id"], "nb_1min": nb, "nb_1min_prec": nb_prec, "duree_6tx_s": duree_s,
            "rafale": rafale, "voyage": voyage,
            "voyage_ville_precedente": ville_prec if voyage else None,
            "voyage_distance_km": round(dist_max, 1) if voyage else None,
            "voyage_ecart_s": ecart_s if voyage else None,
        })
        nb_prec = nb

    # Purge : on ne garde que les 30 dernières minutes d'event time (borne la taille de l'état)
    if evts:
        t_max = max(e[0] for e in evts)
        evts = [e for e in evts if e[0] > t_max - FENETRE_VOYAGE_MS]
    return {"evts": evts, "rafale_en_cours": rafale_en_cours, "voyage_fin_ms": voyage_fin_ms,
            "nb_prec": nb_prec}, resultats


# ------------------------------------------------------------------ rafale adaptative
def seuil_rafale(moyenne: float, ecart_type: float, k: float = K_ECARTS_TYPES) -> float:
    """Seuil propre à une carte : moyenne + k écarts-types de ses transactions par minute,
    jamais sous le seuil de l'énoncé. Calculé dans Gold (batch/gold_kpi.py)."""
    return max(float(SEUIL_RAFALE), moyenne + k * ecart_type)


def rafale_adaptative(nb: int, nb_prec: int, seuil: float) -> bool:
    """Vrai quand le compte FRANCHIT le seuil : une alerte par épisode, comme la règle fixe.

    Équivalent au drapeau rafale_en_cours, mais sans que l'opérateur à état ait besoin du
    seuil : celui-ci vient de Gold et peut changer pendant que le job tourne.
    """
    return nb > seuil and nb_prec <= seuil


# ------------------------------------------------------------------ scores gradués
def score(rapport: float) -> float:
    """rapport = valeur observée / seuil de la règle (≥ 1 quand la règle se déclenche).

    1 - 0,5 / rapport : 0,50 juste au seuil, 0,75 à deux fois le seuil, tend vers 1. La même
    échelle pour toutes les règles rend les scores comparables entre eux.
    """
    return round(1.0 - 0.5 / max(1.0, rapport), 3)


def rapport_rafale(duree_6tx_s: float, seuil: float) -> float:
    """Cadence des 6 dernières transactions (par minute) rapportée au seuil de la règle.

    À l'instant de l'alerte, le nombre de transactions vaut toujours seuil + 1 : il ne porte
    aucune information. C'est la VITESSE qui distingue 6 paiements en 10 s (36/min) de
    6 paiements étalés sur 55 s (6,5/min).
    """
    return (SEUIL_RAFALE + 1) * 60.0 / max(1.0, duree_6tx_s) / seuil


def rapport_voyage(distance_km: float, ecart_s: float) -> float:
    """Vitesse implicite rapportée à la vitesse minimale de la règle (300 km en 30 min = 600 km/h)."""
    return distance_km / (max(1.0, ecart_s) / 3600.0) / VITESSE_MIN_KMH
