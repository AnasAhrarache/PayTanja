"""Tableau de bord temps réel des alertes PayTanja (Streamlit, bonus).

Un consommateur Kafka tourne dans un thread de fond (un par session de serveur, via
st.cache_resource) et alimente une mémoire tampon. La page se rafraîchit toutes les 2 s
(st.fragment) : alertes par règle, débit, latence (Kafka -> Kafka : horodatage de l'alerte
- horodatage de la transaction, comme evaluation/latence.py), dernières alertes.
"""
import json
import os
import sys
import threading
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")
NOMS = {"montant_anormal": "Montant anormal", "rafale": "Rafale",
        "voyage_impossible": "Voyage impossible", "commercant_risque": "Commerçant à risque"}


class Etat:
    def __init__(self):
        self.verrou = threading.Lock()
        self.alertes = deque(maxlen=500)
        self.par_regle = Counter()
        self.latences = deque(maxlen=2000)            # (instant_ms, regle, latence_ms)
        self.tx_kafka: dict[str, int] = {}
        self.tx_ordre = deque()
        self.nb_tx = 0
        self.debut = time.monotonic()


def consommer(etat: Etat):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"dashboard-{uuid.uuid4()}",
                  "auto.offset.reset": "latest", "enable.auto.commit": False})
    c.subscribe(["transactions", "alertes"])
    while True:
        msg = c.poll(0.5)
        if msg is None or msg.error():
            continue
        t_kafka = msg.timestamp()[1]
        v = json.loads(msg.value())
        with etat.verrou:
            if msg.topic() == "transactions":
                etat.nb_tx += 1
                etat.tx_kafka[v["tx_id"]] = t_kafka
                etat.tx_ordre.append(v["tx_id"])
                if len(etat.tx_ordre) > 20000:
                    etat.tx_kafka.pop(etat.tx_ordre.popleft(), None)
                continue
            etat.par_regle[v["regle"]] += 1
            lat = t_kafka - etat.tx_kafka[v["tx_id"]] if v["tx_id"] in etat.tx_kafka else None
            v["latence_ms"] = lat
            etat.alertes.appendleft(v)
            if lat is not None:
                etat.latences.append((t_kafka, v["regle"], lat))


@st.cache_resource
def demarrer() -> Etat:
    etat = Etat()
    threading.Thread(target=consommer, args=(etat,), daemon=True).start()
    return etat


st.set_page_config(page_title="PayTanja — alertes temps réel", layout="wide")
st.title("PayTanja — alertes de fraude en temps réel")
st.caption("Source : topics Kafka `transactions` et `alertes` (depuis l'ouverture du tableau de bord). "
           "Latence = horodatage Kafka de l'alerte − horodatage Kafka de la transaction.")
etat = demarrer()


@st.fragment(run_every=2)
def vue():
    with etat.verrou:
        alertes = list(etat.alertes)
        par_regle = dict(etat.par_regle)
        lat = list(etat.latences)
        nb_tx = etat.nb_tx
    duree = max(1.0, time.monotonic() - etat.debut)
    lat_v = sorted(x[2] for x in lat)
    p = lambda q: f"{lat_v[int(q * (len(lat_v) - 1))] / 1000:.2f} s" if lat_v else "—"  # noqa: E731

    c = st.columns(5)
    c[0].metric("Transactions reçues", f"{nb_tx}", f"{nb_tx / duree:.1f} tx/s")
    c[1].metric("Alertes", f"{sum(par_regle.values())}")
    c[2].metric("Latence p50", p(0.5))
    c[3].metric("Latence p95", p(0.95))
    c[4].metric("Alertes < 5 s", f"{100 * sum(1 for x in lat_v if x < 5000) / len(lat_v):.1f} %" if lat_v else "—")

    g, d = st.columns(2)
    with g:
        st.subheader("Alertes par règle")
        df = pd.DataFrame([{"règle": NOMS.get(r, r), "alertes": n} for r, n in par_regle.items()])
        if not df.empty:
            st.bar_chart(df.set_index("règle"), horizontal=True)
    with d:
        st.subheader("Latence de détection (s)")
        if lat:
            dl = pd.DataFrame(lat[-300:], columns=["t", "règle", "latence"])
            dl["t"] = pd.to_datetime(dl["t"], unit="ms")
            dl["latence"] = dl["latence"] / 1000
            st.scatter_chart(dl, x="t", y="latence", color="règle")

    st.subheader("Dernières alertes")
    regles = st.multiselect("Filtrer", list(NOMS), default=list(NOMS), format_func=NOMS.get, key="filtre")
    lignes = [{"ts (event time)": a["ts"], "règle": NOMS.get(a["regle"], a["regle"]), "score": a["score"],
               "carte": a["carte_id"], "montant": a.get("montant"), "ville": a.get("ville"),
               "commerçant": a.get("commercant_id"), "détails": a.get("details"),
               "latence (ms)": a.get("latence_ms"), "tx_id": a["tx_id"]}
              for a in alertes if a["regle"] in regles][:50]
    st.dataframe(pd.DataFrame(lignes), use_container_width=True, hide_index=True)
    st.caption(f"Mis à jour {datetime.now(timezone.utc):%H:%M:%S} UTC")


vue()
