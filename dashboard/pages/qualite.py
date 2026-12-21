"""Page 4 : précision et rappel des règles, à partir des résultats enregistrés."""
import plotly.graph_objects as go
import streamlit as st

from dashboard import sources, style

n, pct = style.nombre, style.pourcent
C_PRECISION, C_RAPPEL = style.ACCENT, "#cfd6e6"      # neutres : les autres couleurs désignent des règles
ev = sources.essayer("L'évaluation (docs/resultats/evaluation.json)", sources.resultat_json, "evaluation.json")
if ev:
    st.caption(f"Évaluation sur {n(ev['transactions'])} transactions, dont {n(ev['fraudes_injectees_tx'])} frauduleuses "
               "(vérité terrain du générateur, jamais lue par les règles). Recalculer avec **.\\run.ps1 evaluer**.")
    regles = [r for r in style.REGLES if r in ev["regles"]]
    v = ev.get("toutes_regles_adaptative")
    if v:
        t = ev["toutes_regles"]
        style.kpis([
            dict(label="Précision, règles de l'énoncé", valeur=pct(t["precision"]), detail="les quatre règles réunies"),
            dict(label="Précision, rafale adaptative", valeur=pct(v["precision"]), detail="à la place de la rafale fixe"),
            dict(label="Fausses alertes, règles de l'énoncé", valeur=n(t["fp"]), detail=f"rappel par transaction : {pct(t['rappel'])}"),
            dict(label="Fausses alertes, rafale adaptative", valeur=n(v["fp"]), detail=f"rappel par transaction : {pct(v['rappel'])}")])
    g, d = st.columns([1.2, 1])
    with style.panneau("qua7", g):
        style.titre("Précision et rappel par règle", "Rappel par épisode : une rafale de 8 paiements compte une fois")
        f = style.figure(350, barmode="group", bargap=.3, bargroupgap=.06, yaxis_range=[0, 112])
        for nom, cle, c in (("Précision", "precision_stricte", C_PRECISION), ("Rappel", "rappel_episodes", C_RAPPEL)):
            v = [100 * (ev["regles"][r][cle] or 0) for r in regles]
            f.add_trace(go.Bar(x=[style.nom_regle(r) for r in regles], y=v, name=nom, marker_color=c,
                               text=[n(x, 1 if x < 10 else 0, "%") for x in v], textposition="outside",
                               hovertemplate="%{x}<br>" + nom + " : %{text}<extra></extra>"))
        f.update_yaxes(ticksuffix=" %")
        style.tracer(f, "pr")
    with style.panneau("qua8", d):
        choix = st.selectbox("Matrice de confusion", ["toutes_regles"] + regles,
                             format_func=lambda r: "Les quatre règles de l'énoncé" if r == "toutes_regles" else style.nom_regle(r))
        m = ev["toutes_regles"] if choix == "toutes_regles" else ev["regles"][choix]
        z = [[m["vp"], m["fn"]], [m["fp"], m["vn"]]]
        # Couleur = part de la ligne : sinon les vrais négatifs, très nombreux, écrasent tout
        part = [[x / max(1, sum(lg)) for x in lg] for lg in z]
        f = style.figure(285, margin=dict(l=10, r=10, t=10, b=10))
        f.add_trace(go.Heatmap(z=part, x=["Alerte", "Pas d'alerte"], y=["Fraude", "Normale"], zmin=0, zmax=1, showscale=False,
                               xgap=4, ygap=4, colorscale=[[0, "#1f2a40"], [1, "#5b49b5"]],
                               text=[[f"<b>{n(z[i][j])}</b><br>{nom}<br>{pct(part[i][j])}" for j, nom in enumerate(lg)]
                                     for i, lg in enumerate([["vrais positifs", "fraudes manquées"], ["fausses alertes", "vrais négatifs"]])],
                               texttemplate="%{text}", textfont=dict(color=style.TEXTE, size=14), hoverinfo="skip"))
        f.update_yaxes(autorange="reversed")
        style.tracer(f, "matrice")
    st.markdown("**Lire ces chiffres.** La *précision* répond à : quand le système alerte, a-t-il raison ? Une précision basse "
                "fait perdre du temps aux enquêteurs et bloque des clients honnêtes. Le *rappel* répond à : parmi les vraies "
                "fraudes, combien sont signalées ? Un rappel bas laisse passer l'argent volé. Baisser un seuil améliore "
                "le rappel et dégrade la précision. Les bons résultats de « montant anormal » et « voyage impossible » "
                "viennent de fraudes simulées faciles à séparer : ils ne prédisent pas la performance sur de vrais clients.")

    g, d = st.columns(2)
    courbe = ev.get("courbe_score")
    if courbe:
        with style.panneau("qua9", g):
            style.titre("Filtrer les alertes par score", "Précision et rappel par épisode quand on ne garde que les scores au-dessus du seuil")
            f = style.figure(330, hovermode="x unified")
            for r in [r for r in ("rafale", "rafale_adaptative") if r in courbe]:
                pts = [p for p in courbe[r] if p["precision"] is not None]
                for nom, cle, trait in (("précision", "precision", "solid"), ("rappel", "rappel_episodes", "dot")):
                    f.add_trace(go.Scatter(x=[p["seuil"] for p in pts], y=[100 * p[cle] for p in pts], mode="lines+markers",
                                           name=f"{style.nom_regle(r)}, {nom}", line=dict(color=style.couleur_regle(r), dash=trait, width=2)))
            f.update_xaxes(title="score minimal")
            f.update_yaxes(ticksuffix=" %", range=[0, 105])
            style.tracer(f, "score")
    with style.panneau("qua10", (d if courbe else g)):
        style.titre("Sensibilité de la règle rafale à un seuil fixe", "Seuil de l'énoncé : plus de 5 transactions par minute")
        s = ev["sensibilite_rafale"]
        f = style.figure(330, hovermode="x unified")
        for nom, cle, c in (("Précision (transactions)", "precision_tx", C_PRECISION), ("Rappel (épisodes)", "rappel_episodes", C_RAPPEL)):
            f.add_trace(go.Scatter(x=[x["seuil_plus_de"] for x in s], y=[100 * (x[cle] or 0) for x in s], name=nom,
                                   mode="lines+markers", line=dict(color=c, width=2), marker=dict(size=9)))
        f.add_vline(x=5, line=dict(color=style.DISCRET, dash="dash"))
        f.update_xaxes(title="seuil (plus de N transactions par minute)", dtick=1)
        f.update_yaxes(ticksuffix=" %", range=[0, 105])
        style.tracer(f, "sensibilite")

ml = sources.essayer("La comparaison MLlib (docs/resultats/mllib.json)", sources.resultat_json, "mllib.json")
if ml:
    with style.panneau("qua11"):
        style.titre("Règles ou apprentissage automatique ?",
                    f"Forêt aléatoire MLlib, jeu de test chronologique de {n(ml['test'])} transactions ; aire sous la courbe "
                    f"précision-rappel : {n(ml['auc_pr'], 2)}")
        f = style.figure(330)
        pts = sorted(ml["seuils"].items(), key=lambda x: float(x[0]))
        f.add_trace(go.Scatter(x=[100 * m["rappel"] for _, m in pts], y=[100 * m["precision"] for _, m in pts], mode="lines+markers+text",
                               text=[f"seuil {n(float(s), 1)}" for s, _ in pts], textposition="top center", name="Forêt aléatoire",
                               line=dict(color=C_PRECISION, width=2), marker=dict(size=10)))
        f.add_trace(go.Scatter(x=[100 * ml["regles"]["rappel"]], y=[100 * ml["regles"]["precision"]], mode="markers+text", name="Règles",
                               text=["au moins une règle"], textposition="top center", marker=dict(color=C_RAPPEL, size=13, symbol="square")))
        f.update_xaxes(title="rappel", ticksuffix=" %", range=[0, 100])
        f.update_yaxes(title="précision", ticksuffix=" %", range=[0, 100])
        style.tracer(f, "mllib")
