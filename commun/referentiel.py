"""Référentiel PayTanja : villes, commerçants, cartes, liste de surveillance.

Tout est déterministe (graine fixe) pour que le générateur, le bootstrap et les
tests produisent les mêmes profils de cartes.
"""
import csv
import os
import random

from commun.geo import haversine_km

# 6 villes marocaines réelles (coordonnées du centre-ville)
VILLES = {
    "Tanger": (35.7595, -5.8340),
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Fès": (34.0331, -5.0003),
    "Marrakech": (31.6295, -7.9811),
    "Agadir": (30.4278, -9.5981),
}

NB_CARTES = 500
NB_COMMERCANTS = 100
GRAINE = 2026

CARTES = [f"C{i:04d}" for i in range(1, NB_CARTES + 1)]
COMMERCANTS = [f"M{i:03d}" for i in range(1, NB_COMMERCANTS + 1)]

_RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FICHIER_SURVEILLANCE = os.path.join(_RACINE, "referentiel", "commercants_surveilles.csv")


def charger_liste_surveillance(chemin: str = FICHIER_SURVEILLANCE) -> list[str]:
    """Liste de surveillance (fichier statique CSV : commercant_id,motif)."""
    with open(chemin, encoding="utf-8") as f:
        return [ligne["commercant_id"] for ligne in csv.DictReader(f)]


def profils_cartes() -> dict[str, dict]:
    """Profil de chaque carte : ville de résidence et montant moyen habituel.

    Le montant moyen suit une loi log-normale (médiane ~300 MAD) : certaines
    cartes paient des cafés, d'autres des billets d'avion. C'est ce qui rend
    une moyenne *par carte* indispensable (un seuil global serait faux).
    """
    rng = random.Random(GRAINE)
    villes = list(VILLES)
    profils = {}
    for carte in CARTES:
        moyenne = min(3000.0, max(40.0, rng.lognormvariate(5.7, 0.6)))
        profils[carte] = {"ville": rng.choice(villes), "moyenne": round(moyenne, 2)}
    return profils


def villes_lointaines(ville: str, seuil_km: float = 300.0) -> list[str]:
    """Villes à plus de `seuil_km` de `ville` (pour injecter un voyage impossible)."""
    lat, lon = VILLES[ville]
    return [v for v, (la, lo) in VILLES.items() if haversine_km(lat, lon, la, lo) > seuil_km]
