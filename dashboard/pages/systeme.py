"""Page 5 : santé technique (Kafka, retard du job de streaming, mémoire)."""
import time
from collections import Counter

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard import sources, style
from dashboard.flux import flux

n = style.nombre
NOMS = {"detection": "Détection", "bronze": "Bronze + Cassandra", "alertes_iceberg": "Alertes Iceberg"}


@st.fragment(run_every=5)
def kafka_et_streaming():
    resultat = sources.essayer("Kafka", sources.topics_kafka)
    df, brokers = resultat if resultat else (pd.DataFrame(), {})
    lignes_req, retards = [], {}
    for r, nom in NOMS.items():
        try:
            num, age = sources.dernier_micro_batch(r)
            off = sources.offsets_valides(r)
            fins = {(x.topic, x.partition): x.fin for x in df.itertuples()} if not df.empty else {}
            retards[r] = {k: max(0, fins[k] - o) for k, o in off.items() if k in fins}
            lignes_req.append([nom, n(num), f"il y a {style.duree(age)}",
                               style.pastille(age < 45, "", "actif" if age < 45 else "arrêté"),
                               n(sum(retards[r].values())) if retards[r] else "—"])
        except Exception as e:
            lignes_req.append([nom, "—", "—", style.pastille(False, "", "inconnu"), style.h(type(e).__name__)])

    if not df.empty:
        rep, isr = sum(len(x) for x in df["repliques"]), sum(len(x) for x in df["isr"])
        alertes = flux().copie()[1]
        style.kpis([
            {"label": "Brokers Kafka", "valeur": f"{len(brokers)} / 3", "detail": ", ".join(sorted(brokers.values()))},
            {"label": "Répliques synchronisées", "valeur": f"{isr} / {rep}", "detail": "ISR complet" if isr == rep else "réplication dégradée"},
            {"label": "Retard de la détection", "valeur": n(sum(retards.get("detection", {}).values())) if retards.get("detection") else "—",
             "detail": "transactions pas encore validées"},
            {"label": "Débit du topic alertes", "valeur": n(sum(a["t"] > time.time() * 1000 - 60_000 for a in alertes), 0, "/ min"),
             "detail": "dernière minute"},
        ])
    g, d = st.columns([1, 1])
    with style.panneau("sys12", g):
        style.titre("Retard par partition", "Détection : messages du topic transactions produits mais pas encore validés par Spark")
        r = retards.get("detection", {})
        if r:
            f = style.figure(270, bargap=.4)
            cles = sorted(r)
            f.add_trace(go.Bar(x=[f"partition {p}" for _, p in cles], y=[r[k] for k in cles], marker_color=style.ACCENT,
                               text=[n(r[k]) for k in cles], textposition="outside", cliponaxis=False,
                               hovertemplate="%{x} : %{y} messages<extra></extra>"))
            f.update_yaxes(rangemode="tozero", range=[0, max(10, 1.2 * max(r.values()))])
            style.tracer(f, "retard")
        else:
            st.info("Retard inconnu : Kafka ou le checkpoint du job n'est pas lisible.")
    with style.panneau("sys13", d):
        style.titre("Débit du topic alertes", "Alertes par minute, 15 dernières minutes")
        m0 = int(time.time() // 60)
        c = Counter(int(a["t"] // 60_000) for a in flux().copie()[1])
        mm = list(range(m0 - 14, m0))
        f = style.figure(270, bargap=.25)
        f.add_trace(go.Bar(x=[style.heure_locale(m * 60_000, "%H:%M") for m in mm], y=[c[m] for m in mm], marker_color=style.ACCENT,
                           hovertemplate="%{x} : %{y} alertes<extra></extra>"))
        f.update_xaxes(type="category", nticks=8)
        style.tracer(f, "debit")
    style.titre("Requêtes de streaming", "Lu dans les checkpoints : Spark y enregistre ses offsets, pas dans Kafka")
    style.table([("Requête", False), ("Dernier micro-batch", True), ("Validé", False), ("État", False), ("Retard (messages)", True)], lignes_req)
    if not df.empty:
        style.titre("Partitions des topics")
        style.table([("Topic", False), ("Partition", True), ("Leader", False), ("Répliques", False), ("ISR", False), ("Messages conservés", True)],
                    [[style.h(x.topic), n(x.partition), style.h(brokers.get(x.leader, x.leader)), ", ".join(map(str, x.repliques)),
                      style.pastille(len(x.isr) == len(x.repliques), "", ", ".join(map(str, sorted(x.isr)))), n(x.fin - x.debut)]
                     for x in df.itertuples()], 520)


kafka_et_streaming()
releve = sources.essayer("Le relevé mémoire", sources.memoire)
if releve and not releve[0].empty:
    df, quand = releve
    with style.panneau("sys14"):
        style.titre(f"Mémoire des conteneurs : {n(df['utilise'].sum() / 1024, 1)} Gio utilisés",
                    f"Relevé docker stats du {style.heure_locale(quand * 1000, '%d/%m/%Y à %H:%M')} ; actualiser avec .\\run.ps1 stats")
        df = df.sort_values("utilise")
        f = style.figure(60 + 36 * len(df), barmode="overlay", bargap=.4)
        f.add_trace(go.Bar(x=df["limite"], y=df["conteneur"], orientation="h", name="Limite", marker_color=style.BORDURE,
                           hovertemplate="%{y} : limite %{x:.0f} Mio<extra></extra>"))
        f.add_trace(go.Bar(x=df["utilise"], y=df["conteneur"], orientation="h", name="Utilisée", marker_color=style.ACCENT,
                           hovertemplate="%{y} : %{x:.0f} Mio<extra></extra>"))
        f.update_xaxes(title="Mio")
        style.tracer(f, "memoire")
