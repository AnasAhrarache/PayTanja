"""Lecture temps réel des topics `transactions` et `alertes` (threads de fond, partagés).

Un seul consommateur pour tout le serveur Streamlit (st.cache_resource), quel que soit le
nombre de pages ouvertes. Au démarrage il relit les 15 dernières minutes de Kafka : les
graphiques sont remplis tout de suite. Les offsets ne sont jamais validés (lecture seule).

Latence = horodatage Kafka de l'alerte - horodatage Kafka de la transaction, la même
définition que evaluation/latence.py.
"""
import json
import os
import threading
import time
import uuid
from collections import Counter, OrderedDict, deque

import streamlit as st
from confluent_kafka import Consumer, TopicPartition

from commun.pseudo import cle_depuis_env, pseudonymiser

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")
FENETRE_S = 15 * 60


class Flux:
    def __init__(self):
        self.verrou = threading.Lock()
        self.tx: OrderedDict[str, tuple] = OrderedDict()       # tx_id -> (t_ms, carte, ville)
        self.alertes: deque[dict] = deque(maxlen=8000)
        self._vues: set = set()                                # (tx_id, regle) : dédoublonne les rejeux
        self.injections: deque[dict] = deque(maxlen=30)
        self.kafka_ok: bool | None = None
        self.erreur = ""
        self.rattrape = False

    # -------------------------------------------------------------- écriture
    def ajouter_tx(self, t: int, v: dict) -> None:
        self.tx[v["tx_id"]] = (t, v["carte_id"], v["ville"])
        while self.tx and next(iter(self.tx.values()))[0] < t - FENETRE_S * 1000:
            self.tx.popitem(last=False)

    def ajouter_alerte(self, t: int, v: dict) -> None:
        cle = (v["tx_id"], v["regle"])
        if cle in self._vues:
            return
        self._vues.add(cle)
        tx = self.tx.get(v["tx_id"])
        a = {**v, "t": t, "latence_ms": t - tx[0] if tx else None}
        try:
            a["infos"] = json.loads(v.get("details") or "{}")
        except (TypeError, ValueError):
            a["infos"] = {}
        self.alertes.append(a)
        while self.alertes and self.alertes[0]["t"] < t - FENETRE_S * 1000:
            vieille = self.alertes.popleft()
            self._vues.discard((vieille["tx_id"], vieille["regle"]))
        for inj in self.injections:
            if inj["alerte"] is None and v["regle"] == inj["type"] and v["tx_id"] in inj["tx_ids"]:
                inj["alerte"] = a

    # -------------------------------------------------------------- lecture
    def copie(self) -> tuple[list, list]:
        with self.verrou:
            return list(self.tx.values()), list(self.alertes)

    def carte_calme(self) -> str | None:
        """Carte (en clair) peu active : évite qu'une rafale déjà signalée masque l'injection."""
        from commun.referentiel import CARTES
        cle = cle_depuis_env()
        limite = time.time() * 1000 - 90_000
        with self.verrou:
            n = Counter(c for t, c, _ in self.tx.values() if t > limite)
            recentes = {a["carte_id"] for a in self.alertes}
        cartes = [(c, pseudonymiser(c, cle)) for c in CARTES]
        return min(cartes, key=lambda c: (n[c[1]] > 2, c[1] in recentes, n[c[1]], uuid.uuid4().int))[0]


def _consommer(etat: Flux) -> None:
    while True:
        c = None
        try:
            c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"dashboard-{uuid.uuid4()}",
                          "auto.offset.reset": "latest", "enable.auto.commit": False,
                          "log_level": 0})
            depuis = int(time.time() * 1000) - FENETRE_S * 1000
            meta = c.list_topics(timeout=5)
            demandes = [TopicPartition(t, p, depuis) for t in ("transactions", "alertes")
                        for p in meta.topics[t].partitions]
            parts = c.offsets_for_times(demandes, timeout=10)
            # Rattrapage : toutes les transactions d'abord, pour calculer la latence des alertes
            fins = {(p.topic, p.partition): c.get_watermark_offsets(p, timeout=5)[1] for p in parts}
            for topic in ("transactions", "alertes"):
                lot = [p for p in parts if p.topic == topic and 0 <= p.offset < fins[(topic, p.partition)]]
                restants = {(topic, p.partition) for p in lot}
                if lot:
                    c.assign(lot)
                lus, limite = [], time.monotonic() + 30
                while restants and time.monotonic() < limite:
                    for m in c.consume(500, 1.0):
                        if m.error():
                            continue
                        lus.append((m.timestamp()[1], m.value()))
                        if m.offset() >= fins[(topic, m.partition())] - 1:
                            restants.discard((topic, m.partition()))
                lus.sort(key=lambda x: x[0])
                with etat.verrou:
                    for t, v in lus:
                        (etat.ajouter_tx if topic == "transactions" else etat.ajouter_alerte)(t, json.loads(v))
            c.assign([TopicPartition(t, p, o) for (t, p), o in fins.items()])
            etat.rattrape = True
            while True:
                msgs = c.consume(200, 0.5)
                with etat.verrou:
                    for m in msgs:
                        if m.error():
                            continue
                        ajout = etat.ajouter_tx if m.topic() == "transactions" else etat.ajouter_alerte
                        ajout(m.timestamp()[1], json.loads(m.value()))
        except Exception as e:                     # Kafka absent, topics pas encore créés...
            etat.erreur = f"{type(e).__name__} : {e}"
            time.sleep(5)
        finally:
            if c is not None:
                c.close()


def _veiller(etat: Flux) -> None:
    """Teste Kafka toutes les 5 s, indépendamment du trafic."""
    c = None
    while True:
        try:
            c = c or Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "dashboard-veille", "log_level": 0})
            c.list_topics(timeout=4)
            etat.kafka_ok, etat.erreur = True, ""
        except Exception as e:
            etat.kafka_ok, etat.erreur = False, str(e)
        time.sleep(5)


@st.cache_resource(show_spinner=False)
def flux() -> Flux:
    etat = Flux()
    threading.Thread(target=_consommer, args=(etat,), daemon=True).start()
    threading.Thread(target=_veiller, args=(etat,), daemon=True).start()
    return etat
