"""Page 2 : tout ce que l'on sait d'une carte (Cassandra, alertes, moyenne Gold, trajet)."""
import json
import math

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from commun.pseudo import cle_depuis_env, pseudonymiser
from commun.referentiel import VILLES
from dashboard import sources, style
from dashboard.flux import flux

FACTEUR = 10            # règle « montant anormal » de l'énoncé

demandee = st.query_params.get("carte", "")
saisie = st.text_input("Carte à examiner", value=demandee, placeholder="C0042 ou pseudonyme P…",
                       help="Un identifiant en clair est pseudonymisé à la volée avec la clé HMAC du fichier .env.").strip()
if not saisie:
    st.info("Saisir une carte (par exemple `C0042`), ou cliquer sur une carte dans le fil d'alertes de la page Temps réel.")
    st.stop()
carte = saisie
if saisie[:1].upper() == "C" and saisie[1:].isdigit():
    try:
        carte = pseudonymiser(saisie.upper(), cle_depuis_env())
        if carte != saisie.upper():
            st.caption(f"{saisie.upper()} correspond au pseudonyme **{carte}**.")
    except Exception as e:
        st.error(f"Clé de pseudonymisation absente : saisir directement le pseudonyme. ({e})")
        st.stop()
if carte != demandee:
    st.query_params["carte"] = carte


@st.fragment(run_every=5)
def vue():
    tx = sources.essayer("Cassandra", sources.dernieres_transactions, carte)
    moyennes = sources.essayer("La table Gold des moyennes", sources.gold_moyennes)
    # .loc sur un index : Series d'une carte, ou rien si la carte n'a pas encore d'historique
    ref = moyennes.loc[carte] if moyennes is not None and carte in moyennes.index else None
    moyenne = float(ref["montant_moyen"]) if ref is not None else None

    # Alertes : archive Iceberg + celles des dernières secondes, pas encore archivées
    archive = sources.essayer("L'archive des alertes", sources.alertes_carte, carte)
    vues, alertes = set(), []
    for a in reversed(flux().copie()[1]):
        if a["carte_id"] == carte:
            vues.add((a["tx_id"], a["regle"]))
            alertes.append((a["t"], a["regle"], a["score"], a["montant"], a["ville"], a["infos"]))
    if archive is not None:
        for a in archive.itertuples():
            if (a.tx_id, a.regle) not in vues:
                try:
                    infos = json.loads(a.details or "{}")
                except ValueError:
                    infos = {}
                alertes.append((a.kafka_ts.timestamp() * 1000, a.regle, a.score, a.montant, a.ville, infos))
    alertes.sort(key=lambda x: -x[0])

    n = style.nombre
    if tx is not None and tx.empty and not alertes:
        st.warning("Aucune transaction pour cette carte sur les 7 derniers jours. Vérifier l'identifiant.")
        return
    cartes = [
        {"label": "Montant habituel (Gold)", "valeur": n(moyenne, 0, "MAD"),
         "detail": f"calculé sur {n(ref['nb_transactions'])} transactions" if ref is not None else "carte sans historique"},
        {"label": f"Seuil d'alerte ({FACTEUR} fois la moyenne)", "valeur": n(moyenne * FACTEUR if moyenne else None, 0, "MAD")},
        {"label": "Alertes connues", "valeur": n(len(alertes)) + ("+" if archive is not None and len(archive) == 50 else ""),
         "detail": "archive Iceberg et temps réel"},
    ]
    if ref is not None and "seuil_rafale" in ref.index:
        cartes.insert(2, {"label": "Seuil de rafale de la carte", "valeur": f"{n(ref['seuil_rafale'], 1)} / min",
                          "detail": f"moyenne {n(ref['nb_1min_moyen'], 1)}, écart-type {n(ref['nb_1min_ecart_type'], 1)}"})
    if tx is not None and not tx.empty:
        cartes.append({"label": "Dernier paiement", "valeur": n(tx["montant"].iloc[0], 0, "MAD"),
                       "detail": f"{tx['ville'].iloc[0]}, {tx['ts'].iloc[0].tz_localize('UTC').tz_convert(style.FUSEAU):%d/%m %H:%M:%S}"})
    style.kpis(cartes)

    if tx is not None and not tx.empty:
        tx["heure"] = tx["ts"].dt.tz_localize("UTC").dt.tz_convert(style.FUSEAU)
        g, d = st.columns([1.5, 1])
        with style.panneau("enq1", g):
            style.titre("Montant des 20 derniers paiements", "Axe logarithmique ; du plus ancien au plus récent")
            t = tx.iloc[::-1]
            f = style.figure(330, bargap=.25)
            anormal = [moyenne is not None and m > FACTEUR * moyenne for m in t["montant"]]
            f.add_trace(go.Bar(x=list(range(len(t))), y=t["montant"], showlegend=False,
                               marker_color=[style.couleur_regle("montant_anormal") if a else style.ACCENT for a in anormal],
                               customdata=[[f"{x:%d/%m %H:%M:%S}", n(m, 2), v] for x, m, v in zip(t["heure"], t["montant"], t["ville"])],
                               hovertemplate="%{customdata[0]}<br>%{customdata[1]} MAD, %{customdata[2]}<extra></extra>"))
            if moyenne:
                for y, nom, trait in ((moyenne, "moyenne", "dot"), (moyenne * FACTEUR, "seuil 10×", "dash")):
                    f.add_shape(type="line", xref="paper", x0=0, x1=1, y0=y, y1=y, line=dict(color=style.TEXTE, width=1.5, dash=trait))
                    # Sur un axe logarithmique, Plotly attend le log10 pour une annotation (pas pour un trait)
                    f.add_annotation(xref="paper", x=0, y=math.log10(y), text=nom, showarrow=False, xanchor="left", yanchor="bottom",
                                     font=dict(color=style.TEXTE))
            f.update_xaxes(tickvals=list(range(0, len(t), 4)), ticktext=[f"{x:%H:%M:%S}" for x in t["heure"].iloc[::4]])
            haut = max([*t["montant"], (moyenne or 0) * FACTEUR, 10])
            f.update_yaxes(type="log", title="MAD", tickvals=[1, 10, 100, 1000, 10000, 100000],
                           ticktext=["1", "10", "100", "1\u202f000", "10\u202f000", "100\u202f000"], range=[0, math.log10(haut) + .25])
            style.tracer(f, "montants")
        with style.panneau("enq2", d):
            trajet = [v for i, v in enumerate(t["ville"]) if i == 0 or v != t["ville"].iloc[i - 1]]
            style.titre("Trajet entre les villes", " → ".join(trajet[-5:]) if len(trajet) > 1 else f"Tous les paiements à {trajet[0]}")
            f = style.carte_maroc(330)
            for a, b in zip(trajet, trajet[1:]):
                if a in VILLES and b in VILLES:
                    xs, ys = style.arc(VILLES[a], VILLES[b])
                    f.add_trace(go.Scatter(x=xs, y=ys, mode="lines", showlegend=False, text=f"{a} → {b}", hoverinfo="text",
                                           line=dict(color=style.couleur_regle("voyage_impossible"), width=2)))
            nb = t["ville"].value_counts()
            for v, (la, lo) in VILLES.items():
                f.add_trace(go.Scatter(x=[lo], y=[la], mode="markers+text", text=[v], showlegend=False,
                                       textposition="top center" if v in ("Tanger", "Fès") else "middle left",
                                       textfont=dict(color=style.TEXTE if v in nb else style.DISCRET),
                                       marker=dict(size=10 + 2 * min(8, nb.get(v, 0)), color=style.ACCENT if v in nb else "#3b4a68"),
                                       hovertemplate=f"{v} : {nb.get(v, 0)} paiements<extra></extra>"))
            style.tracer(f, "trajet")

    g, d = st.columns(2)
    with g:
        style.titre("20 dernières transactions", "Cassandra, une seule partition lue, déjà triée par date décroissante")
        if tx is not None:
            style.table([("Date", False), ("Montant", True), ("Ville", False), ("Commerçant", False), ("Transaction", False)],
                        [[f"{r.heure:%d/%m %H:%M:%S}", n(r.montant, 2, "MAD"), style.h(r.ville), style.h(r.commercant_id),
                          f'<span title="{style.h(r.tx_id)}">{style.h(r.tx_id[:8])}…</span>'] for r in tx.itertuples()] if not tx.empty else [])
    with d:
        style.titre("Alertes de la carte", "Les plus récentes d'abord")
        style.table([("Date", False), ("Règle", False), ("Score", False), ("Montant", True), ("Ville", False)],
                    [[style.heure_locale(t, "%d/%m %H:%M:%S"), style.badge(r), style.barre_score(s), n(m, 2, "MAD"), style.h(v)]
                     for t, r, s, m, v, _ in alertes[:50]], vide="Aucune alerte pour cette carte.")


vue()
