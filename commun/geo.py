"""Calculs géographiques (fonctions pures, testées dans tests/test_geo.py)."""
import math

RAYON_TERRE_KM = 6371.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distance orthodromique (à vol d'oiseau) entre deux points, en kilomètres.

    Formule de haversine : a = sin²(Δφ/2) + cos φ1 · cos φ2 · sin²(Δλ/2),
    d = 2R · asin(√a). Précision ~0,5 % (Terre supposée sphérique), largement
    suffisante pour un seuil de 300 km.
    """
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2) ** 2
    return 2 * RAYON_TERRE_KM * math.asin(math.sqrt(min(1.0, a)))
