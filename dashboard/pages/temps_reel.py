"""Page 1 : flux d'alertes en direct, carte, latence et injection de fraudes."""
import time
from collections import Counter

import plotly.graph_objects as go
import streamlit as st

from commun.referentiel import CARTES, VILLES
from dashboard import style
from dashboard.flux import FENETRE_S, flux
from dashboard.injection import carte_en_clair, injecter

OBJECTIF_S = 5
etat = flux()


def centile(v: list[float], q: float):
    v = sorted(v)
    return v[int(q * (len(v) - 1))] if v else None


def detail(a: dict) -> str:
    i, n = a["infos"], style.nombre
    if a["regle"] == "montant_anormal":
        return f"{n(i.get('ratio'), 1)} fois la moyenne ({n(i.get('moyenne_carte'), 0)} MAD)"
    if a["regle"].startswith("rafale"):
        seuil = f" (seuil {n(i['seuil'], 1)})" if a["regle"] == "rafale_adaptative" and "seuil" in i else ""
        return f"{i.get('nb_transactions_1min')} paiements en 1 min{seuil}"
    if a["regle"] == "voyage_impossible":
        return f"{i.get('ville_precedente')} → {a['ville']}, {n(i.get('distance_km'), 0)} km en {style.duree(i.get('ecart_s'))}"
    return i.get("motif", "")


# ------------------------------------------------------------------ indicateurs
@st.fragment(run_every=2)
def indicateurs():
    tx, alertes = etat.copie()
    if not tx and not alertes:
        st.info("En attente de transactions. Démarrer le générateur avec `.\\run.ps1 start-streaming`.")
        return
    fin = time.time() * 1000
    # Dernière minute glissante, comparée aux 14 précédentes (courbe : une valeur par minute)
    minute = lambda t: int((fin - t) // 60_000)  # noqa: E731
    n_tx, n_al = Counter(minute(x[0]) for x in tx), Counter(minute(a["t"]) for a in alertes)
    suspectes: dict[int, set] = {}
    lat: dict[int, list] = {}
    for a in alertes:
        suspectes.setdefault(minute(a["t"]), set()).add(a["tx_id"])
        if a["latence_ms"] is not None:
            lat.setdefault(minute(a["t"]), []).append(a["latence_ms"] / 1000)
    # Minutes entièrement couvertes (la première, partielle, fausserait la comparaison)
    couvertes = max(1, min(14, int((fin - min(x[0] for x in tx)) // 60_000))) if tx else 1
    ms = [m for m in range(couvertes - 1, -1, -1) if n_tx[m] or n_al[m]]
    tx_s = [n_tx[m] / 60 for m in ms]
    taux = [len(suspectes.get(m, ())) / n_tx[m] if n_tx[m] else None for m in ms]
    p50, p95 = [centile(lat.get(m, []), .5) for m in ms], [centile(lat.get(m, []), .95) for m in ms]
    sous5 = [sum(x < OBJECTIF_S for x in lat[m]) / len(lat[m]) if m in lat else None for m in ms]
    al = [n_al[m] for m in ms]

    def carte(label, serie, fmt, unite_delta=""):
        passe = [x for x in serie[:-1] if x is not None]
        val = serie[-1] if serie else None
        texte = ""
        if val is not None and passe:
            ecart = val - sum(passe) / len(passe)
            fl = "▲" if ecart > 0 else "▼" if ecart < 0 else "="
            texte = f"{fl} {fmt(abs(ecart))}{unite_delta} / moyenne"
        return {"label": label, "valeur": fmt(val), "detail": texte, "serie": serie}

    n = style.nombre
    style.kpis([
        carte("Transactions par seconde", tx_s, lambda x: n(x, 1)),
        carte("Alertes par minute", al, lambda x: n(x)),
        carte("Latence médiane (p50)", p50, lambda x: n(x, 2, "s")),
        carte("Latence p95", p95, lambda x: n(x, 2, "s")),
        carte("Alertes en moins de 5 s", sous5, lambda x: style.pourcent(x)),
        carte("Transactions en alerte", taux, lambda x: style.pourcent(x)),
    ])


# ------------------------------------------------------------------ injection
def panneau_injection():
    with style.panneau("tem15"):
        style.titre("Injecter une fraude", "La transaction passe par Kafka et Spark comme les autres : "
                                           "la détection n'est pas prévenue.")
        c = st.columns([1.5, 1, 1, 1, 1], vertical_alignment="bottom")
        saisie = c[0].text_input("Carte (vide = carte calme choisie au hasard)", placeholder="C0042", key="carte_injection")
        for col, (regle, court) in zip(c[1:], [("montant_anormal", "Montant anormal"), ("rafale", "Rafale"),
                                               ("voyage_impossible", "Voyage impossible"),
                                               ("commercant_risque", "Commerçant à risque")]):
            if col.button(court, key=f"inj_{regle}", use_container_width=True):
                try:
                    carte = carte_en_clair(saisie) if saisie.strip() else etat.carte_calme()
                    if carte is None:
                        st.error(f"Carte inconnue. Saisir un identifiant de {CARTES[0]} à {CARTES[-1]} ou un pseudonyme.")
                    else:
                        injecter(etat, regle, carte)
                        st.toast(f"{court} injecté sur la carte {carte}", icon=":material/send:")
                except Exception as e:
                    st.error(f"Injection impossible : {e}")
        suivi_injections()


@st.fragment(run_every=1)
def suivi_injections():
    with etat.verrou:
        fiches = list(etat.injections)[-4:][::-1]
    lignes = []
    for f in fiches:
        a = f["alerte"]
        if a and not f["vue"]:
            f["vue"] = True
            if a["latence_ms"] is not None:
                st.toast(f"{style.nom_regle(f['type'])} détecté en {style.nombre(a['latence_ms'] / 1000, 2)} s",
                         icon=":material/check_circle:")
        if f["erreur"]:
            statut = f"Échec : {style.h(f['erreur'])}"
        elif a:
            lat = "" if a["latence_ms"] is None else f" en <b>{style.nombre(a['latence_ms'] / 1000, 2)} s</b>"
            statut = f"Détectée{lat}, score {style.nombre(a['score'], 2)}"
        elif f["fin_envoi"] and time.time() - f["fin_envoi"] > 30:
            statut = "Pas de nouvelle alerte : un épisode était déjà signalé sur cette carte, ou la détection est arrêtée"
        else:
            statut = "Envoi en cours…" if not f["fin_envoi"] else "Envoyée, en attente de l'alerte…"
        lignes.append([style.heure_locale(f["debut"] * 1000), style.badge(f["type"]),
                       f'<a href="enquete?carte={style.h(f["carte"])}" target="_self">{style.h(f["carte"])}</a>', statut])
    if lignes:
        style.table([("Heure", False), ("Fraude injectée", False), ("Carte", False), ("Résultat", False)], lignes, 220)


# ------------------------------------------------------------------ graphiques
@st.fragment(run_every=5)
def graphiques():
    tx, alertes = etat.copie()
    fin = time.time() * 1000
    g, d = st.columns([1.25, 1])
    with style.panneau("tem16", g):
        style.titre("Alertes par minute et par règle", "15 dernières minutes")
        m0 = int(fin // 60_000)
        minutes = list(range(m0 - FENETRE_S // 60 + 1, m0))          # minutes complètes
        n = Counter((int(a["t"] // 60_000), a["regle"]) for a in alertes)
        f = style.figure(400, hovermode="x unified")
        for r, (nom, c) in style.REGLES.items():
            f.add_trace(go.Scatter(x=[style.heure_locale(m * 60_000, "%H:%M") for m in minutes],
                                   y=[n[(m, r)] for m in minutes], name=nom, stackgroup="a",
                                   line=dict(color=c, width=2), fillcolor=style.transparent(c, .4)))
        f.update_yaxes(rangemode="tozero")
        f.update_xaxes(type="category", nticks=8)
        style.tracer(f, "aires")
    with style.panneau("tem17", d):
        style.titre("Activité par ville", "Taille : transactions. Couleur : alertes. Arcs : voyages")
        vt, va = Counter(x[2] for x in tx), Counter(a["ville"] for a in alertes)
        f = style.carte_maroc(400)
        for a in [a for a in alertes if a["regle"] == "voyage_impossible"][-12:]:
            dep = a["infos"].get("ville_precedente")
            if dep in VILLES and a["ville"] in VILLES:
                xs, ys = style.arc(VILLES[dep], VILLES[a["ville"]])
                f.add_trace(go.Scatter(x=xs, y=ys, mode="lines", line=dict(color=style.couleur_regle(a["regle"]), width=2),
                                       opacity=.75, showlegend=False, text=f"{dep} → {a['ville']}", hoverinfo="text"))
        maxi = max(vt.values(), default=1) or 1
        noms = list(VILLES)
        f.add_trace(go.Scatter(
            x=[VILLES[v][1] for v in noms], y=[VILLES[v][0] for v in noms], mode="markers+text", text=noms,
            textposition=["top center" if v in ("Tanger", "Fès") else "middle left" for v in noms],
            textfont=dict(color=style.TEXTE, size=13), showlegend=False,
            customdata=[[style.nombre(vt[v]), style.nombre(va[v])] for v in noms],
            hovertemplate="<b>%{text}</b><br>%{customdata[0]} transactions<br>%{customdata[1]} alertes<extra></extra>",
            marker=dict(size=[14 + 26 * (vt[v] / maxi) ** .5 for v in noms], color=[va[v] for v in noms],
                        colorscale=[[0, "#4b3f8f"], [1, "#d9d2ff"]], line=dict(color=style.SURFACE, width=2), opacity=.95,
                        colorbar=dict(title=dict(text="Alertes", font=dict(color=style.DISCRET)), thickness=8, len=.5,
                                      y=.28, tickfont=dict(color=style.DISCRET), outlinewidth=0))))
        style.tracer(f, "carte")
    with style.panneau("tem18"):
        lat = [a["latence_ms"] / 1000 for a in alertes if a["latence_ms"] is not None]
        sous = (f"{style.nombre(len(lat))} alertes ; {style.pourcent(sum(x < OBJECTIF_S for x in lat) / len(lat))} "
                "sous l'objectif de 5 s" if lat else "En attente d'alertes")
        style.titre("Distribution de la latence de détection", sous)
        f = style.figure(230, bargap=.06)
        # Au-delà de 12 s (rattrapage après une panne), tout est regroupé dans la dernière classe
        f.add_trace(go.Histogram(x=[min(x, 11.9) for x in lat], xbins=dict(start=0, end=12, size=.25), marker_color=style.ACCENT,
                                 hovertemplate="%{x} s<br>%{y} alertes<extra></extra>", showlegend=False))
        f.add_vline(x=OBJECTIF_S, line=dict(color=style.TEXTE, width=2, dash="dash"),
                    annotation=dict(text="objectif 5 s", font=dict(color=style.TEXTE)), annotation_position="top right")
        f.update_xaxes(title="secondes (12 = 12 et plus)", range=[0, 12])
        f.update_yaxes(title="alertes")
        style.tracer(f, "histo")


# ------------------------------------------------------------------ flux d'alertes
@st.fragment(run_every=2)
def fil_alertes():
    with style.panneau("tem19"):
        style.titre("Alertes en direct", "Cliquer sur une carte ouvre son enquête. Fond violet : fraude injectée depuis cette page.")
        c = st.columns([2.2, 1.6, 1.2, .8], vertical_alignment="bottom")
        regles = c[0].multiselect("Règles", list(style.REGLES), format_func=style.nom_regle, placeholder="Toutes", key="f_regles")
        villes = c[1].multiselect("Villes", list(VILLES), placeholder="Toutes", key="f_villes")
        score = c[2].select_slider("Score minimal", [i / 20 for i in range(21)], 0.0, key="f_score",
                                   format_func=lambda x: style.nombre(x, 2))
        if c[3].toggle("Figer", key="figer"):
            alertes = st.session_state.setdefault("alertes_figees", etat.copie()[1])
        else:
            st.session_state.pop("alertes_figees", None)
            alertes = etat.copie()[1]
        with etat.verrou:
            injectees = {t for f in etat.injections for t in f["tx_ids"]}
        n, lignes = style.nombre, []
        for a in reversed(alertes):
            if (regles and a["regle"] not in regles) or (villes and a["ville"] not in villes) or (a["score"] or 0) < score:
                continue
            lignes.append(([
                style.heure_locale(a["t"]), style.badge(a["regle"]), style.barre_score(a["score"]),
                f'<a href="enquete?carte={style.h(a["carte_id"])}" target="_self">{style.h(a["carte_id"])}</a>',
                n(a["montant"], 2, "MAD"), style.h(a["ville"]), style.h(a["commercant_id"]), style.h(detail(a)),
                "—" if a["latence_ms"] is None else n(a["latence_ms"] / 1000, 2, "s"),
            ], "neuf" if a["tx_id"] in injectees else ""))
            if len(lignes) == 60:
                break
        style.table([("Heure", False), ("Règle", False), ("Score", False), ("Carte", False), ("Montant", True),
                     ("Ville", False), ("Commerçant", False), ("Détail", False), ("Latence", True)], lignes, 460,
                    "Aucune alerte ne correspond à ces filtres.")


indicateurs()
panneau_injection()
graphiques()
fil_alertes()
