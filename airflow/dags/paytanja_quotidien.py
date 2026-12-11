"""DAG quotidien PayTanja : Bronze -> Silver -> contrôle qualité -> Gold.

Repris du DAG `pipeline_ventes_quotidien` du chapitre 8 (Airflow 3, airflow.sdk,
@task.bash) : les tâches lancent des jobs Spark, aucune ne calcule dans Airflow.

Ce qui rend chaque tâche relançable sans doublon :
  * bronze_vers_silver : remplace la partition `jour` de Silver (overwritePartitions) ;
  * controle_qualite   : lecture seule, sort en erreur si un contrôle échoue -> les tâches
                         suivantes passent en upstream_failed : Gold n'est PAS mis à jour ;
  * silver_vers_gold   : remplace la partition `jour` des KPI et toute la table des moyennes.

Tester sans planificateur : airflow dags test paytanja_quotidien 2026-12-11
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task

JOBS = "/opt/paytanja/batch"
SUBMIT = "spark-submit --driver-memory 1g"


@dag(
    schedule="0 2 * * *",                    # chaque nuit à 2 h, pour la veille (ds)
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,                       # deux exécutions ne réécrivent pas Gold en même temps
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["paytanja", "lakehouse"],
)
def paytanja_quotidien():

    @task.bash
    def bronze_vers_silver(ds=None) -> str:
        return f"{SUBMIT} {JOBS}/silver_transactions.py --date {ds}"

    @task.bash(retries=0)   # un contrôle qualité qui échoue ne doit pas être réessayé
    def controle_qualite(ds=None) -> str:
        # Le job Spark sort avec un code non nul si un contrôle échoue : la tâche échoue.
        return f"{SUBMIT} {JOBS}/controle_qualite.py --date {ds}"

    @task.bash
    def silver_vers_gold(ds=None) -> str:
        return f"{SUBMIT} {JOBS}/gold_kpi.py --date {ds}"

    bronze_vers_silver() >> controle_qualite() >> silver_vers_gold()


paytanja_quotidien()
