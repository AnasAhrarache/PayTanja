"""Page 3 : indicateurs quotidiens Gold, état du DAG Airflow et du contrôle qualité."""
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard import sources, style

n = style.nombre
ETATS = {"success": ("réussi", True), "failed": ("échoué", False), "upstream_failed": ("bloquée", False),
         "running": ("en cours", None), "queued": ("en attente", None), None: ("non lancée", None)}
TACHES = [("bronze_vers_silver", "Bronze → Silver"), ("controle_qualite", "Contrôle qualité"),
          ("silver_vers_gold", "Silver → Gold")]


def batch():
    g, d = st.columns(2)
    with style.panneau("ind3", g):
        style.titre("Dernière exécution du DAG paytanja_quotidien", "Airflow, chaque nuit à 2 h")
        runs = sources.essayer("L'historique Airflow", sources.executions_airflow)
        if runs:
            r = runs[0]
            nom, ok = ETATS.get(r["state"], (r["state"], None))
            style.bloc('<div class="pt-pastilles" style="margin:.5rem 0">' + style.pastille(
                ok, f"Jour traité : {pd.Timestamp(r['logical_date']):%d/%m/%Y}" if r["logical_date"] else "Exécution", nom)
                + "".join(style.pastille(ETATS.get(r["taches"].get(t), ("?", None))[1], lib, ETATS.get(r["taches"].get(t), ("?", None))[0])
                          for t, lib in TACHES) + "</div>")
            if r["end_date"]:
                fin = pd.Timestamp(r["end_date"], tz="UTC").tz_convert(style.FUSEAU)
                st.caption(f"Terminé le {fin:%d/%m/%Y à %H:%M}. Exécutions conservées par Airflow : {len(runs)}.")
        elif runs is not None:
            st.info("Aucune exécution. Lancer `.\\run.ps1 batch` puis `.\\run.ps1 dag`.")
    with style.panneau("ind4", d):
        style.titre("Dernier contrôle qualité de Silver", "Bloquant : s'il échoue, Gold n'est pas publié")
        try:
            q = sources.controle_qualite()
            style.bloc('<div class="pt-pastilles" style="margin:.5rem 0">' + style.pastille(
                q["ok"], f"Jour {pd.Timestamp(q['jour']):%d/%m/%Y}", "conforme" if q["ok"] else "rejeté")
                + style.pastille(True, "Transactions examinées", n(q["transactions"])) + "</div>")
            st.caption("Contrôles : volume, valeurs nulles, doublons, montants positifs, villes connues, coordonnées."
                       if q["ok"] else "Erreurs : " + " ; ".join(q["erreurs"]))
        except FileNotFoundError:
            st.info("Aucun résultat enregistré : il le sera au prochain passage du DAG.")
        except Exception as e:
            st.warning(f"Résultat illisible : {e}")


batch()
kpi = sources.essayer("La table Gold", sources.gold_kpi)
if kpi is not None and kpi.empty:
    st.info("Gold est vide : exécuter le batch avec `.\\run.ps1 bootstrap`.")
elif kpi is not None:
    colonnes = [r for r in style.REGLES if f"nb_alertes_{r}" in kpi.columns]
    for r in colonnes:
        kpi[f"nb_alertes_{r}"] = kpi[f"nb_alertes_{r}"].fillna(0)
    kpi["alertes"] = kpi[[f"nb_alertes_{r}" for r in colonnes]].sum(axis=1)
    jours = sorted(kpi["jour"].unique(), reverse=True)
    jour = st.columns([1, 4])[0].selectbox("Jour", jours, format_func=lambda j: f"{j:%d/%m/%Y}")
    k = kpi[kpi["jour"] == jour].sort_values("nb_transactions", ascending=False)
    tot, mt, al = k["nb_transactions"].sum(), k["montant_total"].sum(), k["alertes"].sum()
    style.kpis([
        {"label": "Transactions", "valeur": n(tot), "detail": f"dans {len(k)} villes"},
        {"label": "Montant total", "valeur": n(mt / 1e6, 2, "M MAD"), "detail": f"{n(mt / tot, 0)} MAD par transaction"},
        {"label": "Alertes", "valeur": n(al), "detail": f"{n(1000 * al / tot, 1)} pour 1 000 transactions"},
        {"label": "Gold calculé le", "valeur": f"{k['calcule_le'].max().tz_convert(style.FUSEAU):%d/%m %H:%M}"},
    ])
    if not al:
        st.caption("Aucune alerte ce jour-là : c'est un jour de l'historique de démarrage, qui n'est pas passé par la détection.")
    g, d = st.columns(2)
    with style.panneau("ind5", g):
        style.titre("Transactions par ville")
        t = k.iloc[::-1]
        f = style.figure(320, bargap=.35, margin=dict(l=10, r=50, t=10, b=10))
        f.add_trace(go.Bar(x=t["nb_transactions"], y=t["ville"], orientation="h", marker_color=style.ACCENT,
                           text=[n(x) for x in t["nb_transactions"]], textposition="outside", cliponaxis=False,
                           customdata=[n(x, 0) for x in t["montant_total"]],
                           hovertemplate="%{y} : %{text} transactions<br>%{customdata} MAD<extra></extra>"))
        style.tracer(f, "g_tx")
    with style.panneau("ind6", d):
        style.titre("Alertes par ville et par règle")
        f = style.figure(320, barmode="stack", bargap=.35)
        for r in colonnes:
            f.add_trace(go.Bar(x=k["ville"], y=k[f"nb_alertes_{r}"], name=style.nom_regle(r),
                               marker=dict(color=style.couleur_regle(r), line=dict(color=style.SURFACE, width=2))))
        style.tracer(f, "g_al")
    style.titre(f"Détail du {jour:%d/%m/%Y}")
    style.table([("Ville", False), ("Transactions", True), ("Montant total", True)] + [(style.nom_regle(r), True) for r in colonnes],
                [[style.h(r["ville"]), n(r["nb_transactions"]), n(r["montant_total"], 2, "MAD")]
                 + [n(r[f"nb_alertes_{c}"]) for c in colonnes] for _, r in k.iterrows()])
