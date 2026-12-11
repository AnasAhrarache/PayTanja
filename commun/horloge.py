"""Horloge murale filtrée (robuste aux sauts transitoires de l'horloge de la VM).

Constat sur la machine de développement (Windows + Docker Desktop/WSL2, service
« Temps Windows » arrêté, hôte en avance de 13,175 s sur NTP) : l'horloge murale de la
VM saute de +13,175 s pendant 40 à 100 ms toutes les 1 à 5 s (synchronisation Hyper-V
avec l'hôte, aussitôt corrigée par NTP), et dérive en plus de quelques centaines de ms
par minute. Un générateur qui lit datetime.now() pendant un saut horodate des
transactions 13 s dans le futur, puis se bloque 13 s.

Principe : on suit l'écart e = time.time() - time.monotonic().
  * petite variation (< 1 s) : dérive normale, on l'adopte ;
  * grande variation : on l'ignore tant qu'elle n'a pas duré PERSISTANCE_S secondes
    (un vrai recalage d'horloge persiste, un saut transitoire disparaît).
L'heure renvoyée = écart retenu + time.monotonic() : continue et croissante.
"""
import time
from datetime import datetime, timedelta, timezone

SEUIL_SAUT_S = 1.0
PERSISTANCE_S = 3.0


class HorlogeMonotone:
    def __init__(self):
        echantillons = []
        for _ in range(21):
            echantillons.append(time.time() - time.monotonic())
            time.sleep(0.05)
        echantillons.sort()
        self._ecart = echantillons[len(echantillons) // 2]   # médiane : écarte les sauts
        self._anomalie_depuis = None
        self._dernier = 0.0

    def _mettre_a_jour(self) -> float:
        m = time.monotonic()
        e = time.time() - m
        if abs(e - self._ecart) < SEUIL_SAUT_S:
            self._ecart = e
            self._anomalie_depuis = None
        elif self._anomalie_depuis is None:
            self._anomalie_depuis = m
        elif m - self._anomalie_depuis >= PERSISTANCE_S:
            self._ecart = e                       # recalage réel et durable
            self._anomalie_depuis = None
        t = max(self._ecart + m, self._dernier)   # jamais de retour en arrière
        self._dernier = t
        return t

    def maintenant(self) -> datetime:
        return datetime.fromtimestamp(self._mettre_a_jour(), tz=timezone.utc)

    def dans(self, secondes: float) -> datetime:
        return self.maintenant() + timedelta(seconds=secondes)
