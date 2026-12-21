"""Sources de données du tableau de bord hors flux temps réel.

Chaque fonction lit une source en LECTURE SEULE et lève une exception si elle est
indisponible ; les pages affichent alors un bandeau (voir `essayer`) et le reste continue.

  Gold, alertes   : pyiceberg.StaticTable sur le dernier fichier de métadonnées du catalogue
                    `hadoop` (version-hint.text), sans JVM ni Spark ;
  retard (lag)    : fins de partition Kafka - offsets du dernier micro-batch validé. Spark ne
                    valide pas ses offsets dans Kafka : ils sont dans son checkpoint ;
  Airflow         : base SQLite de l'instance `standalone`, lisible même quand Airflow est arrêté.
"""
import glob
import json
import os
import re
import sqlite3
import threading
import time

import pandas as pd
import streamlit as st

from dashboard.flux import BOOTSTRAP
from dashboard.style import h

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTATS = os.path.join(RACINE, "docs", "resultats")
LAKEHOUSE = os.environ.get("LAKEHOUSE", "/home/etudiant/lakehouse")
CHECKPOINTS = os.environ.get("CHECKPOINTS", "/opt/checkpoints")
AIRFLOW_DB = os.environ.get("AIRFLOW_DB", "/opt/airflow/airflow.db")


def essayer(nom: str, fonction, *args):
    """Renvoie le résultat, ou None avec un bandeau si la source est indisponible."""
    try:
        return fonction(*args)
    except Exception as e:
        st.warning(f"**{nom} indisponible.** Le reste de la page continue de fonctionner. "
                   f"Détail : {h(type(e).__name__)} — {h(str(e)[:160])}")
        return None


# ------------------------------------------------------------------ Iceberg
def _table(nom: str):
    from pyiceberg.table import StaticTable
    meta = os.path.join(LAKEHOUSE, "warehouse", *nom.split("."), "metadata")
    with open(os.path.join(meta, "version-hint.text"), encoding="utf-8") as f:
        version = int(f.read().strip())
    # Le job a pu publier une version de plus depuis l'écriture de version-hint.text
    while glob.glob(os.path.join(meta, f"v{version + 1}.*metadata.json")):
        version += 1
    return StaticTable.from_metadata(glob.glob(os.path.join(meta, f"v{version}.*metadata.json"))[0])


@st.cache_data(ttl=30, show_spinner=False)
def gold_kpi() -> pd.DataFrame:
    return _table("gold.kpi_jour_ville").scan().to_pandas()


@st.cache_data(ttl=30, show_spinner=False)
def gold_moyennes() -> pd.DataFrame:
    return _table("gold.moyenne_carte").scan().to_pandas().set_index("carte_id")


@st.cache_data(ttl=30, show_spinner=False)
def alertes_carte(carte: str) -> pd.DataFrame:
    """Alertes archivées d'une carte (table Iceberg dédoublonnée)."""
    from pyiceberg.expressions import EqualTo
    return (_table("bronze.alertes").scan(row_filter=EqualTo("carte_id", carte)).to_pandas()
            .sort_values("ts", ascending=False).head(50))


# ------------------------------------------------------------------ Cassandra
_verrou_cassandra = threading.Lock()


@st.cache_resource(show_spinner=False)
def _porte_session() -> dict:
    return {}


def _session():
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import DCAwareRoundRobinPolicy
    porte = _porte_session()
    with _verrou_cassandra:
        if "session" not in porte:
            profil = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc_tanger"),
                                      request_timeout=4)
            grappe = Cluster([os.environ.get("CASSANDRA_HOTE", "localhost")], protocol_version=5,
                             execution_profiles={EXEC_PROFILE_DEFAULT: profil}, connect_timeout=4)
            try:
                porte["session"] = grappe.connect("paytanja")
            except Exception:
                grappe.shutdown()
                raise
    return porte["session"]


def dernieres_transactions(carte: str) -> pd.DataFrame:
    """La requête de service de l'énoncé : les 20 dernières transactions d'une carte."""
    lignes = _session().execute(
        "SELECT ts, tx_id, montant, ville, commercant_id FROM transactions_par_carte "
        "WHERE carte_id = %s LIMIT 20", (carte,))
    return pd.DataFrame([r._asdict() for r in lignes],
                        columns=["ts", "tx_id", "montant", "ville", "commercant_id"])


# ------------------------------------------------------------------ job de streaming
REQUETES = ("detection", "bronze", "alertes_iceberg")


def _dernier(dossier: str) -> int | None:
    n = [int(f) for f in os.listdir(dossier) if f.isdigit()]
    return max(n) if n else None


def dernier_micro_batch(requete: str) -> tuple[int, float]:
    """(numéro, âge en secondes) du dernier micro-batch validé."""
    d = os.path.join(CHECKPOINTS, requete, "commits")
    n = _dernier(d)
    if n is None:
        raise FileNotFoundError(f"aucun micro-batch validé pour {requete}")
    return n, max(0.0, time.time() - os.path.getmtime(os.path.join(d, str(n))))


def offsets_valides(requete: str) -> dict[tuple[str, int], int]:
    n, _ = dernier_micro_batch(requete)
    with open(os.path.join(CHECKPOINTS, requete, "offsets", str(n)), encoding="utf-8") as f:
        derniere = f.read().strip().splitlines()[-1]
    return {(t, int(p)): o for t, parts in json.loads(derniere).items() for p, o in parts.items()}


# ------------------------------------------------------------------ Kafka (administration)
@st.cache_data(ttl=5, show_spinner=False)
def topics_kafka() -> tuple[pd.DataFrame, dict[int, str]]:
    """Une ligne par partition : leader, répliques, ISR, offset de fin."""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "dashboard-admin", "log_level": 0})
    try:
        meta = c.list_topics(timeout=5)
        lignes = []
        for nom in ("transactions", "alertes", "alertes_flink"):
            if nom not in meta.topics:
                continue
            for p in meta.topics[nom].partitions.values():
                debut, fin = c.get_watermark_offsets(TopicPartition(nom, p.id), timeout=5)
                lignes.append({"topic": nom, "partition": p.id, "leader": p.leader, "repliques": p.replicas,
                               "isr": p.isrs, "debut": debut, "fin": fin})
        return pd.DataFrame(lignes), {b.id: b.host for b in meta.brokers.values()}
    finally:
        c.close()


# ------------------------------------------------------------------ Airflow et contrôle qualité
@st.cache_data(ttl=15, show_spinner=False)
def executions_airflow(dag: str = "paytanja_quotidien", n: int = 5) -> list[dict]:
    if not os.path.exists(AIRFLOW_DB):
        raise FileNotFoundError("Airflow n'a pas encore été démarré (.\\run.ps1 batch)")
    cx = sqlite3.connect(f"file:{AIRFLOW_DB}?mode=ro", uri=True, timeout=3)
    try:
        cx.row_factory = sqlite3.Row
        runs = [dict(r) for r in cx.execute(
            "SELECT run_id, state, logical_date, end_date FROM dag_run WHERE dag_id = ? "
            "ORDER BY created_at DESC LIMIT ?", (dag, n))]
        for r in runs:
            r["taches"] = {t["task_id"]: t["state"] for t in cx.execute(
                "SELECT task_id, state FROM task_instance WHERE dag_id = ? AND run_id = ?", (dag, r["run_id"]))}
        return runs
    finally:
        cx.close()


def controle_qualite() -> dict:
    """Dernier résultat écrit par batch/controle_qualite.py."""
    with open(os.path.join(LAKEHOUSE, "etat", "controle_qualite.json"), encoding="utf-8") as f:
        return json.load(f)


# ------------------------------------------------------------------ résultats enregistrés
def resultat_json(nom: str) -> dict:
    with open(os.path.join(RESULTATS, nom), encoding="utf-8") as f:
        return json.load(f)


def memoire() -> tuple[pd.DataFrame, float]:
    """Dernier relevé `docker stats` (.\\run.ps1 stats). Le socket Docker n'est pas monté
    dans le conteneur : il donnerait au tableau de bord un accès root à la machine."""
    chemin = os.path.join(RESULTATS, "memoire.txt")
    brut = open(chemin, "rb").read()
    texte = brut.decode("utf-16" if brut[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig", errors="replace")
    en_mio = lambda v, u: float(v) * {"GiB": 1024, "MiB": 1, "KiB": 1 / 1024}[u]  # noqa: E731
    lignes = []
    for lg in texte.splitlines():
        m = re.match(r"(\S+)\s+([\d.]+)%\s+([\d.]+)(\w+) / ([\d.]+)(\w+)", lg)
        if m:
            lignes.append({"conteneur": m[1], "cpu": float(m[2]), "utilise": en_mio(m[3], m[4]),
                           "limite": en_mio(m[5], m[6])})
    return pd.DataFrame(lignes), os.path.getmtime(chemin)


# ------------------------------------------------------------------ veille (pastilles d'état)
class Veille:
    cassandra: bool | None = None
    streaming_age: float | None = None


@st.cache_resource(show_spinner=False)
def veille() -> Veille:
    etat = Veille()

    def boucle():
        while True:
            try:
                _session().execute("SELECT release_version FROM system.local", timeout=3)
                etat.cassandra = True
            except Exception:
                etat.cassandra = False
            ages = []
            for r in ("detection", "bronze"):
                try:
                    ages.append(dernier_micro_batch(r)[1])
                except Exception:
                    pass
            etat.streaming_age = min(ages) if ages else None
            time.sleep(4)

    threading.Thread(target=boucle, daemon=True).start()
    return etat
