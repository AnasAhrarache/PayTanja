"""Évaluation des règles : précision, rappel et matrice de confusion (Spark sur Silver).

Vérité terrain : fraude_injectee / type_fraude / scenario_id (jamais lus par les règles).
Silver contient déjà, pour chaque transaction, un booléen d'alerte par règle (jointure
avec lake.bronze.alertes faite par le DAG).

Pour chaque règle r :
  * matrice de confusion au niveau transaction, avec « positif » = transaction injectée
    pour le scénario r (type_fraude = r) et « prédit positif » = alerte r ;
  * précision = alertes r sur une vraie fraude ÷ alertes r. On donne la précision stricte
    (fraude du même scénario) et large (n'importe quelle fraude injectée) ;
  * rappel = épisodes r détectés ÷ épisodes r injectés (un épisode = scenario_id ; une rafale
    de 8 paiements est détectée si l'une de ses transactions déclenche l'alerte « rafale »,
    puisque la règle n'alerte volontairement qu'une fois par épisode). Pour les 3 autres
    scénarios, un épisode = une transaction frauduleuse : rappel épisode = rappel transaction.

  spark-submit evaluation/precision_rappel.py [--depuis 2026-12-11] [--sortie docs/resultats/evaluation.md]
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from commun.tables import BRONZE_ALERTES, REGLES, REGLES_ENONCE, SCENARIO, SILVER_TX  # noqa: E402


SEUILS_SCORE = [0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95]
SEUIL_CONSEILLE = 0.85     # choisi sur les données du 16 décembre, pas sur celles évaluées


def compter(s, alerte, positif) -> dict:
    """Matrice de confusion au niveau transaction."""
    positif = F.coalesce(positif, F.lit(False))
    m = s.agg(F.sum((alerte & positif).cast("long")).alias("vp"), F.sum((alerte & ~positif).cast("long")).alias("fp"),
              F.sum((~alerte & positif).cast("long")).alias("fn"), F.sum((~alerte & ~positif).cast("long")).alias("vn")
              ).collect()[0].asDict()
    m = {k: int(v or 0) for k, v in m.items()}
    m["precision"] = round(m["vp"] / (m["vp"] + m["fp"]), 4) if m["vp"] + m["fp"] else None
    m["rappel"] = round(m["vp"] / (m["vp"] + m["fn"]), 4) if m["vp"] + m["fn"] else None
    return m


def courbe_score(spark, s) -> dict:
    """Précision et rappel (par épisode) de chaque règle quand on ne garde que les alertes dont
    le score atteint un seuil. Seules les alertes déjà reportées dans Silver comptent : mêmes
    alertes que dans les matrices de confusion."""
    alertes = (spark.table(BRONZE_ALERTES).select("tx_id", "regle", "score")
               .join(s.select("tx_id", "type_fraude", "scenario_id", *[f"alerte_{r}" for r in REGLES]), "tx_id").cache())
    injectes = {r["type_fraude"]: r["n"] for r in s.where("type_fraude IS NOT NULL").groupBy("type_fraude")
                .agg(F.countDistinct("scenario_id").alias("n")).collect()}
    courbe = {}
    for r in REGLES:
        vrai = F.col("type_fraude") == SCENARIO[r]
        colonnes = []
        for i, q in enumerate(SEUILS_SCORE):
            garde = F.col("score") >= q
            colonnes += [F.sum(garde.cast("long")).alias(f"n{i}"),
                         F.sum((garde & F.coalesce(vrai, F.lit(False))).cast("long")).alias(f"v{i}"),
                         F.countDistinct(F.when(garde & vrai, F.col("scenario_id"))).alias(f"e{i}")]
        x = alertes.where((F.col("regle") == r) & F.col(f"alerte_{r}")).agg(*colonnes).collect()[0]
        n_ep = injectes.get(SCENARIO[r], 0)
        courbe[r] = [{"seuil": q, "alertes": int(x[f"n{i}"] or 0),
                      "precision": round(x[f"v{i}"] / x[f"n{i}"], 4) if x[f"n{i}"] else None,
                      "rappel_episodes": round(x[f"e{i}"] / n_ep, 4) if n_ep else None}
                     for i, q in enumerate(SEUILS_SCORE)]
    alertes.unpersist()
    return courbe


def evaluer(spark, depuis: str | None, jusqu_a: str | None = None, a_partir_de: str | None = None) -> dict:
    s = spark.table(SILVER_TX)
    if depuis:
        s = s.where(F.col("jour") >= F.lit(depuis).cast("date"))
    if jusqu_a:
        s = s.where(F.col("jour") <= F.lit(jusqu_a).cast("date"))
    if a_partir_de:                        # après la publication des seuils appris, par exemple
        s = s.where(F.col("ts") >= F.lit(a_partir_de).cast("timestamp"))
    # Par défaut on n'évalue que les jours du flux temps réel (à partir d'aujourd'hui) :
    # l'historique de bootstrap n'est pas passé par les règles.
    for r in REGLES:                       # colonne vide sur les jours antérieurs à la règle
        s = s.withColumn(f"alerte_{r}", F.coalesce(F.col(f"alerte_{r}"), F.lit(False)))
    s = s.cache()
    resultats = {"transactions": s.count(), "fraudes_injectees_tx": s.where("fraude_injectee").count(),
                 "regles": {}}
    for r in REGLES:
        a = F.col(f"alerte_{r}")
        pos = F.col("type_fraude") == SCENARIO[r]
        m = s.agg(
            F.sum((a & pos).cast("long")).alias("vp"),
            F.sum((a & ~F.coalesce(pos, F.lit(False))).cast("long")).alias("fp"),
            F.sum((~a & F.coalesce(pos, F.lit(False))).cast("long")).alias("fn"),
            F.sum((~a & ~F.coalesce(pos, F.lit(False))).cast("long")).alias("vn"),
            F.sum((a & F.col("fraude_injectee")).cast("long")).alias("alertes_sur_fraude"),
        ).collect()[0].asDict()
        m = {k: int(v or 0) for k, v in m.items()}
        episodes = (s.where(pos).groupBy("scenario_id").agg(F.max(a.cast("int")).alias("det")))
        ep = episodes.agg(F.count("*").alias("n"), F.sum("det").alias("det")).collect()[0]
        n_alertes = m["vp"] + m["fp"]
        ep_n, ep_det = int(ep["n"] or 0), int(ep["det"] or 0)
        m.update({
            "alertes": n_alertes,
            "precision_stricte": round(m["vp"] / n_alertes, 4) if n_alertes else None,
            "precision_large": round(m["alertes_sur_fraude"] / n_alertes, 4) if n_alertes else None,
            "rappel_transactions": round(m["vp"] / (m["vp"] + m["fn"]), 4) if m["vp"] + m["fn"] else None,
            "episodes_injectes": ep_n, "episodes_detectes": ep_det,
            "rappel_episodes": round(ep_det / ep_n, 4) if ep_n else None,
        })
        resultats["regles"][r] = m

    # Toutes règles confondues : une transaction est « alertée » si au moins une règle l'a signalée
    une = F.greatest(*[F.col(f"alerte_{r}") for r in REGLES_ENONCE])
    resultats["toutes_regles"] = compter(s, une, F.col("fraude_injectee"))

    # Même ensemble de règles, en remplaçant la rafale de l'énoncé par la variante adaptative
    variante = [r for r in REGLES if r != "rafale"]
    resultats["toutes_regles_adaptative"] = compter(
        s, F.greatest(*[F.col(f"alerte_{r}") for r in variante]), F.col("fraude_injectee"))
    resultats["courbe_score"] = courbe_score(spark, s)
    resultats["seuil_score_conseille"] = SEUIL_CONSEILLE

    # Sensibilité de la règle rafale au seuil (analyse critique) : nombre de transactions de la
    # même carte dans la minute précédente, calculé en batch sur Silver.
    from pyspark.sql.window import Window
    w = (Window.partitionBy("carte_id").orderBy(F.col("ts").cast("long"))
         .rangeBetween(-59, 0))
    nb = s.withColumn("nb_1min", F.count("*").over(w))
    sens = []
    for seuil in (5, 6, 8, 10):
        p = nb.where(F.col("nb_1min") > seuil)
        n = p.count()
        vp = p.where(F.col("type_fraude") == "rafale").count()
        ep = (nb.where(F.col("type_fraude") == "rafale").groupBy("scenario_id")
              .agg(F.max((F.col("nb_1min") > seuil).cast("int")).alias("d"))
              .agg(F.avg("d")).collect()[0][0])
        sens.append({"seuil_plus_de": seuil, "tx_au_dessus": n, "dont_rafale_injectee": vp,
                     "precision_tx": round(vp / n, 4) if n else None,
                     "rappel_episodes": round(ep, 4) if ep is not None else None})
    resultats["sensibilite_rafale"] = sens
    s.unpersist()
    return resultats


def en_markdown(res: dict, periode: str) -> str:
    noms = {"montant_anormal": "Montant anormal", "rafale": "Rafale",
            "voyage_impossible": "Voyage impossible", "commercant_risque": "Commerçant à risque", "rafale_adaptative": "Rafale adaptative"}
    l = [f"# Évaluation des règles ({periode})", "",
         f"Transactions évaluées : {res['transactions']} — transactions frauduleuses injectées : "
         f"{res['fraudes_injectees_tx']}", "",
         "| Règle | Alertes | VP | FP | FN | VN | Précision stricte | Précision large | Rappel (tx) | Rappel (épisodes) |",
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    pct = lambda x: "—" if x is None else f"{100 * x:.1f} %"  # noqa: E731
    for r, m in res["regles"].items():
        l.append(f"| {noms[r]} | {m['alertes']} | {m['vp']} | {m['fp']} | {m['fn']} | {m['vn']} | "
                 f"{pct(m['precision_stricte'])} | {pct(m['precision_large'])} | {pct(m['rappel_transactions'])} | "
                 f"{pct(m['rappel_episodes'])} ({m['episodes_detectes']}/{m['episodes_injectes']}) |")
    g = res["toutes_regles"]
    l += ["", "Toutes règles confondues (positif = fraude_injectee) :", "",
          "| | Prédit fraude | Prédit normal |", "|---|---:|---:|",
          f"| **Fraude injectée** | {g['vp']} (VP) | {g['fn']} (FN) |",
          f"| **Normale** | {g['fp']} (FP) | {g['vn']} (VN) |", "",
          f"Précision {pct(g['precision'])}, rappel {pct(g['rappel'])}.", "",
          "Sensibilité de la règle rafale au seuil (calcul batch sur Silver, fenêtre glissante de 60 s) :", "",
          "| Seuil (plus de N tx/min) | Tx au-dessus du seuil | Dont rafales injectées | Précision (tx) | Rappel (épisodes) |",
          "|---:|---:|---:|---:|---:|"]
    for x in res["sensibilite_rafale"]:
        l.append(f"| {x['seuil_plus_de']} | {x['tx_au_dessus']} | {x['dont_rafale_injectee']} | "
                 f"{pct(x['precision_tx'])} | {pct(x['rappel_episodes'])} |")
    v = res["toutes_regles_adaptative"]
    l += ["", "Toutes règles, avec la rafale adaptative à la place de la règle fixe : "
          f"précision {pct(v['precision'])}, rappel {pct(v['rappel'])}.", "",
          "Filtrage des alertes de rafale par score minimal :", "",
          "| Score minimal | Fixe : alertes | Précision | Rappel (épisodes) | Adaptative : alertes | Précision | Rappel (épisodes) |",
          "|---:|---:|---:|---:|---:|---:|---:|"]
    for a, b in zip(res["courbe_score"]["rafale"], res["courbe_score"]["rafale_adaptative"]):
        l.append(f"| {a['seuil']} | {a['alertes']} | {pct(a['precision'])} | {pct(a['rappel_episodes'])} | "
                 f"{b['alertes']} | {pct(b['precision'])} | {pct(b['rappel_episodes'])} |")
    return "\n".join(l) + "\n"


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--depuis", default=None, help="premier jour évalué (défaut : aujourd'hui)")
    ap.add_argument("--jusqu-a", default=None)
    ap.add_argument("--a-partir-de", default=None, help="instant UTC de début, ex. '2026-12-21 16:00:00'")
    ap.add_argument("--sortie", default="docs/resultats/evaluation.md")
    args = ap.parse_args()
    spark = SparkSession.builder.appName("evaluation").getOrCreate()
    depuis = args.depuis or spark.sql("SELECT current_date()").collect()[0][0].isoformat()
    res = evaluer(spark, depuis, args.jusqu_a, args.a_partir_de)
    md = en_markdown(res, f"depuis le {args.a_partir_de + ' UTC' if args.a_partir_de else depuis}")
    print(md)
    os.makedirs(os.path.dirname(args.sortie), exist_ok=True)
    with open(args.sortie, "w", encoding="utf-8") as f:
        f.write(md)
    with open(args.sortie.replace(".md", ".json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    spark.stop()
