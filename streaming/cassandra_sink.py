"""Écriture des transactions dans Cassandra depuis foreachBatch (driver Python).

À ~25 tx/s, un micro-batch de 15 s contient ~400 lignes : on les écrit depuis le
driver avec des requêtes préparées exécutées en parallèle (execute_concurrent).
L'écriture est naturellement idempotente : rejouer un micro-batch réécrit les mêmes
clés primaires (carte_id, ts, tx_id) -> upsert, aucun doublon.
"""
import os

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy

_session = None
_insert = None

# Un seul nœud en TP -> LOCAL_ONE ; en production LOCAL_QUORUM (voir README).
NIVEAU = getattr(ConsistencyLevel, os.environ.get("CASSANDRA_CL_ECRITURE", "LOCAL_ONE"))


def session():
    global _session, _insert
    if _session is None:
        profil = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc_tanger"),
                                  consistency_level=NIVEAU, request_timeout=20)
        cluster = Cluster([os.environ.get("CASSANDRA_HOTE", "cassandra-1")],
                          execution_profiles={EXEC_PROFILE_DEFAULT: profil}, protocol_version=5)
        _session = cluster.connect("paytanja")
        _insert = _session.prepare(
            "INSERT INTO transactions_par_carte (carte_id, ts, tx_id, montant, ville, commercant_id) "
            "VALUES (?, ?, ?, ?, ?, ?)")
    return _session, _insert


def ecrire(lignes: list[tuple]) -> int:
    if not lignes:
        return 0
    s, ins = session()
    resultats = execute_concurrent_with_args(s, ins, lignes, concurrency=64, raise_on_first_error=True)
    return sum(1 for ok, _ in resultats if ok)
