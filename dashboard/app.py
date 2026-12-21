"""Console de surveillance PayTanja (Streamlit) : point d'entrée, en-tête et navigation.

Les pages sont dans dashboard/pages/. L'en-tête (état des services) est commun à toutes.
  cd dashboard && streamlit run app.py
"""
import os
import sys

import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dashboard import style  # noqa: E402
from dashboard.flux import flux  # noqa: E402
from dashboard.sources import veille  # noqa: E402

SEUIL_STREAMING_S = 45      # sans micro-batch validé depuis plus longtemps, le job est dit arrêté

st.set_page_config(page_title="PayTanja — détection de fraude", page_icon=":material/shield:",
                   layout="wide", initial_sidebar_state="expanded")
style.bloc(style.CSS)

page = st.navigation([
    st.Page("pages/temps_reel.py", title="Temps réel", icon=":material/monitoring:", default=True),
    st.Page("pages/enquete.py", title="Enquête carte", icon=":material/credit_card:", url_path="enquete"),
    st.Page("pages/indicateurs.py", title="Indicateurs", icon=":material/bar_chart:", url_path="indicateurs"),
    st.Page("pages/qualite.py", title="Qualité de détection", icon=":material/target:", url_path="qualite"),
    st.Page("pages/systeme.py", title="Système", icon=":material/dns:", url_path="systeme"),
])


@st.fragment(run_every=3)
def entete():
    f, v = flux(), veille()
    _, alertes = f.copie()
    maintenant = style.datetime.now().timestamp()
    age_alerte = maintenant - alertes[-1]["t"] / 1000 if alertes else None
    # Actif si un micro-batch vient d'être validé (checkpoint) ou si une alerte vient d'arriver
    ages = [a for a in (v.streaming_age, age_alerte) if a is not None]
    actif = bool(ages) and min(ages) < SEUIL_STREAMING_S
    connu = {True: "connecté", False: "indisponible", None: "vérification…"}
    pastilles = [
        style.pastille(f.kafka_ok, "Kafka", connu[f.kafka_ok]),
        style.pastille(actif, "Détection", "active" if actif else "arrêtée"),
        style.pastille(v.cassandra, "Cassandra", connu[v.cassandra]),
        style.pastille(None if age_alerte is None or age_alerte > 60 else True, "Dernière alerte",
                       "aucune" if age_alerte is None else f"il y a {style.duree(age_alerte)}"),
        f'<span class="pt-pastille">{style.heure_locale()} <em>Casablanca</em></span>',
    ]
    style.bloc('<div class="pt-tete"><div class="pt-marque">PayTanja <span>— Centre de détection de fraude</span>'
               f'</div><div class="pt-pastilles">{"".join(pastilles)}</div></div>')
    if f.kafka_ok is False:
        st.error("**Kafka est injoignable.** Les données temps réel sont figées ; nouvelle tentative toutes les 5 s. "
                 "Relancer avec `docker compose --profile kafka up -d`.")
    elif not actif:
        st.warning("**Le job de détection ne valide plus de micro-batch.** Aucune nouvelle alerte n'arrivera tant "
                   "qu'il est arrêté. Relancer avec `.\\run.ps1 start-streaming`.")


entete()
page.run()
