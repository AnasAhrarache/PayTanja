"""Simulation de l'application PayTanja : transactions normales + fraudes injectées.

Logique pure (aucune dépendance à Kafka) : utilisée par producteur.py (temps réel),
par le bootstrap de l'historique (batch) et par les tests.

Chaque transaction contient :
  tx_id, carte_id, montant, ville, lat, lon, commercant_id, ts (event time, ISO 8601 UTC),
  fraude_injectee, type_fraude, scenario_id.
`fraude_injectee`, `type_fraude` et `scenario_id` servent UNIQUEMENT à l'évaluation :
aucune règle de détection ne les lit.
"""
import heapq
import itertools
import random
import uuid
from datetime import datetime, timedelta, timezone

from commun.pseudo import pseudonymiser
from commun.referentiel import (CARTES, COMMERCANTS, VILLES, charger_liste_surveillance,
                                profils_cartes, villes_lointaines)

TYPES_FRAUDE = ("montant_anormal", "rafale", "voyage_impossible", "commercant_risque")

# Poids d'un commerçant surveillé dans le trafic normal (0,02 contre 1 pour les autres) :
# quelques clients légitimes y paient quand même -> faux positifs réalistes pour la règle.
POIDS_COMMERCANT_SURVEILLE = 0.02


def iso_utc(instant: datetime) -> str:
    """Format du cours : ISO 8601 en UTC terminé par 'Z', à la milliseconde."""
    return instant.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Simulateur:
    """Produit des transactions horodatées.

    Les scénarios de fraude s'étalent dans le temps (rafale sur ~20 s, voyage sur
    quelques minutes) : on les planifie dans une file de priorité et `prochaines(t)`
    renvoie tout ce qui doit être émis avant l'instant t.
    """

    def __init__(self, graine: int | None = None, cle_pseudo: bytes | None = None,
                 tx_par_seconde: float = 25.0, taux: dict | None = None,
                 namespace_uuid: uuid.UUID | None = None, delai_voyage_max_s: float = 600.0):
        self.rng = random.Random(graine)
        self.delai_voyage_max_s = delai_voyage_max_s
        self.cle = cle_pseudo
        self.tx_par_seconde = tx_par_seconde
        self.taux = taux or {"montant_anormal": 0.10, "rafale": 0.02,
                             "voyage_impossible": 0.05, "commercant_risque": 0.05}
        self.profils = profils_cartes()
        self.surveilles = charger_liste_surveillance()
        poids = [POIDS_COMMERCANT_SURVEILLE if m in self.surveilles else 1.0 for m in COMMERCANTS]
        self._commercants, self._poids = COMMERCANTS, poids
        self._file: list = []                     # (instant, compteur, tx)
        self._compteur = itertools.count()
        # namespace fixé -> tx_id déterministes (bootstrap relançable sans doublon)
        self._ns = namespace_uuid
        self._seq = itertools.count()
        self.stats = {t: 0 for t in TYPES_FRAUDE}

    # ------------------------------------------------------------------ outils
    def _tx_id(self) -> str:
        if self._ns is None:
            return str(uuid.uuid4())
        return str(uuid.uuid5(self._ns, str(next(self._seq))))

    def _tx(self, carte: str, instant: datetime, montant: float, ville: str,
            commercant: str, type_fraude: str | None = None, scenario: str | None = None,
            fraude: bool | None = None) -> dict:
        lat, lon = VILLES[ville]
        return {
            "tx_id": self._tx_id(),
            "carte_id": pseudonymiser(carte, self.cle),
            "montant": round(max(1.0, montant), 2),
            "ville": ville,
            "lat": lat,
            "lon": lon,
            "commercant_id": commercant,
            "ts": iso_utc(instant),
            "fraude_injectee": bool(type_fraude) if fraude is None else fraude,
            "type_fraude": type_fraude,
            "scenario_id": scenario,
        }

    def _commercant_normal(self) -> str:
        return self.rng.choices(self._commercants, weights=self._poids, k=1)[0]

    def _montant_normal(self, carte: str) -> float:
        # Loi exponentielle autour de la moyenne de la carte (comme le producteur du cours)
        return self.rng.expovariate(1 / self.profils[carte]["moyenne"])

    def _planifier(self, instant: datetime, tx: dict) -> None:
        heapq.heappush(self._file, (instant, next(self._compteur), tx))

    # ------------------------------------------------------------ transactions
    def transaction_normale(self, instant: datetime) -> dict:
        carte = self.rng.choice(CARTES)
        return self._tx(carte, instant, self._montant_normal(carte),
                        self.profils[carte]["ville"], self._commercant_normal())

    def injecter(self, type_fraude: str, instant: datetime, carte: str | None = None) -> str:
        """Planifie un épisode de fraude à partir de `instant`. Retourne son scenario_id."""
        carte = carte or self.rng.choice(CARTES)
        profil = self.profils[carte]
        scen = str(uuid.UUID(int=self.rng.getrandbits(128)))
        self.stats[type_fraude] += 1
        if type_fraude == "montant_anormal":
            # 15 à 40 fois la moyenne habituelle de la carte (seuil de la règle : 10x)
            montant = profil["moyenne"] * self.rng.uniform(15, 40)
            self._planifier(instant, self._tx(carte, instant, montant, profil["ville"],
                                              self._commercant_normal(), type_fraude, scen))
        elif type_fraude == "rafale":
            # 8 paiements en ~20 secondes (règle : plus de 5 en 1 minute)
            t = instant
            for _ in range(8):
                self._planifier(t, self._tx(carte, t, self._montant_normal(carte), profil["ville"],
                                            self._commercant_normal(), type_fraude, scen))
                t += timedelta(seconds=self.rng.uniform(1.0, 3.0))
        elif type_fraude == "voyage_impossible":
            # Un paiement légitime dans la ville de la carte, puis 5 s à 10 min (par défaut) plus tard
            # un paiement dans une ville à plus de 300 km (seul le 2e est frauduleux).
            self._planifier(instant, self._tx(carte, instant, self._montant_normal(carte),
                                              profil["ville"], self._commercant_normal(),
                                              None, scen, fraude=False))
            t2 = instant + timedelta(seconds=self.rng.uniform(5, self.delai_voyage_max_s))
            loin = self.rng.choice(villes_lointaines(profil["ville"]))
            self._planifier(t2, self._tx(carte, t2, self._montant_normal(carte), loin,
                                         self._commercant_normal(), type_fraude, scen))
        elif type_fraude == "commercant_risque":
            self._planifier(instant, self._tx(carte, instant, self._montant_normal(carte),
                                              profil["ville"], self.rng.choice(self.surveilles),
                                              type_fraude, scen))
        else:
            raise ValueError(f"type de fraude inconnu : {type_fraude}")
        return scen

    def tick(self, debut: datetime, duree_s: float) -> None:
        """Planifie le trafic normal et les fraudes aléatoires sur [debut, debut+duree_s)."""
        n = self.tx_par_seconde * duree_s
        nb = int(n) + (1 if self.rng.random() < n - int(n) else 0)
        for _ in range(nb):
            t = debut + timedelta(seconds=self.rng.uniform(0, duree_s))
            self._planifier(t, self.transaction_normale(t))
        for type_fraude, taux in self.taux.items():
            p = taux * duree_s
            while p > 0:
                if self.rng.random() < min(1.0, p):
                    self.injecter(type_fraude, debut + timedelta(seconds=self.rng.uniform(0, duree_s)))
                p -= 1

    def prochaines(self, jusqu_a: datetime) -> list[dict]:
        """Dépile, dans l'ordre chronologique, les transactions dont l'instant est <= jusqu_a."""
        sortie = []
        while self._file and self._file[0][0] <= jusqu_a:
            sortie.append(heapq.heappop(self._file)[2])
        return sortie


def generer_historique(debut: datetime, fin: datetime, tx_par_seconde: float,
                       graine: int, cle: bytes | None, taux: dict | None = None) -> list[dict]:
    """Historique synthétique entre debut et fin (pour le bootstrap / démarrage à froid)."""
    sim = Simulateur(graine=graine, cle_pseudo=cle, tx_par_seconde=tx_par_seconde, taux=taux,
                     namespace_uuid=uuid.uuid5(uuid.NAMESPACE_URL, f"paytanja-historique-{graine}"))
    sortie, t, pas = [], debut, timedelta(minutes=10)
    while t < fin:
        sim.tick(t, pas.total_seconds())
        t += pas
        sortie.extend(sim.prochaines(t))
    sortie.extend(sim.prochaines(fin + timedelta(hours=1)))
    return sortie
