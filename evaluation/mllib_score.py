"""Bonus : score de fraude appris avec Spark MLlib sur Silver, comparé aux règles.

Variables explicatives (calculées sans fraude_injectee, comme les règles) :
  ratio_moyenne    montant / moyenne habituelle de la carte (Gold) ;
  nb_1min, nb_20s  nombre de transactions de la carte dans les 60 s / 20 s précédentes ;
  dist_prec_km     distance (haversine) avec la transaction précédente de la carte ;
  vitesse_kmh      distance / écart de temps avec la précédente ;
  commercant_surveille, heure, log_montant.
Étiquette : fraude_injectee. Modèle : forêt aléatoire (RandomForestClassifier), pondération
des fraudes (classes très déséquilibrées). Découpage TEMPOREL : 70 % les plus anciens pour
l'apprentissage, 30 % les plus récents pour le test (pas de fuite du futur vers le passé).
Comparaison, sur le même jeu de test, avec « au moins une règle a alerté ».

  spark-submit evaluation/mllib_score.py [--depuis 2026-12-11]
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import RandomForestClassifier  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from commun.referentiel import charger_liste_surveillance  # noqa: E402
from commun.tables import GOLD_MOYENNE, REGLES_ENONCE, SILVER_TX  # noqa: E402

VARIABLES = ["ratio_moyenne", "nb_1min", "nb_20s", "dist_prec_km", "vitesse_kmh",
             "commercant_surveille", "heure", "log_montant"]


def haversine(lat1, lon1, lat2, lon2):
    r = F.radians
    a = (F.sin((r(lat2) - r(lat1)) / 2) ** 2
         + F.cos(r(lat1)) * F.cos(r(lat2)) * F.sin((r(lon2) - r(lon1)) / 2) ** 2)
    return 2 * 6371.0 * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def preparer(spark, depuis):
    s = spark.table(SILVER_TX).where(F.col("jour") >= F.lit(depuis).cast("date"))
    moy = spark.table(GOLD_MOYENNE).select("carte_id", "montant_moyen")
    t = F.col("ts").cast("double")
    w = Window.partitionBy("carte_id").orderBy(t)
    df = (s.join(F.broadcast(moy), "carte_id", "left")
          .withColumn("ratio_moyenne", F.col("montant") / F.coalesce("montant_moyen", F.col("montant")))
          .withColumn("nb_1min", F.count("*").over(w.rangeBetween(-60, 0)).cast("double"))
          .withColumn("nb_20s", F.count("*").over(w.rangeBetween(-20, 0)).cast("double"))
          .withColumn("lat_p", F.lag("lat").over(w)).withColumn("lon_p", F.lag("lon").over(w))
          .withColumn("ts_p", F.lag(t).over(w))
          .withColumn("dist_prec_km", F.coalesce(haversine("lat_p", "lon_p", "lat", "lon"), F.lit(0.0)))
          .withColumn("ecart_h", F.greatest((t - F.col("ts_p")) / 3600, F.lit(1 / 3600)))
          .withColumn("vitesse_kmh", F.coalesce(F.col("dist_prec_km") / F.col("ecart_h"), F.lit(0.0)))
          .withColumn("commercant_surveille",
                      F.col("commercant_id").isin(charger_liste_surveillance()).cast("double"))
          .withColumn("heure", F.col("heure").cast("double"))
          .withColumn("log_montant", F.log1p("montant"))
          .withColumn("label", F.col("fraude_injectee").cast("double"))
          .withColumn("alerte_regles", F.greatest(*[F.col(f"alerte_{r}") for r in REGLES_ENONCE]).cast("double")))
    return df


def metriques(df, col_pred):
    m = df.agg(F.sum(((F.col(col_pred) == 1) & (F.col("label") == 1)).cast("long")).alias("vp"),
               F.sum(((F.col(col_pred) == 1) & (F.col("label") == 0)).cast("long")).alias("fp"),
               F.sum(((F.col(col_pred) == 0) & (F.col("label") == 1)).cast("long")).alias("fn"),
               F.sum(((F.col(col_pred) == 0) & (F.col("label") == 0)).cast("long")).alias("vn")
               ).collect()[0].asDict()
    m = {k: int(v or 0) for k, v in m.items()}
    m["precision"] = round(m["vp"] / (m["vp"] + m["fp"]), 4) if m["vp"] + m["fp"] else None
    m["rappel"] = round(m["vp"] / (m["vp"] + m["fn"]), 4) if m["vp"] + m["fn"] else None
    p, r = m["precision"] or 0, m["rappel"] or 0
    m["f1"] = round(2 * p * r / (p + r), 4) if p + r else 0.0
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--depuis", default=None)
    ap.add_argument("--sortie", default="docs/resultats/mllib.md")
    args = ap.parse_args()
    spark = SparkSession.builder.appName("mllib-score").getOrCreate()
    depuis = args.depuis or spark.sql("SELECT current_date()").collect()[0][0].isoformat()

    df = preparer(spark, depuis).cache()
    coupure = df.select(F.percentile_approx(F.col("ts").cast("double"), 0.7)).collect()[0][0]
    train = df.where(F.col("ts").cast("double") <= coupure)
    test = df.where(F.col("ts").cast("double") > coupure)
    n_pos, n = train.where("label = 1").count(), train.count()
    poids = (n - n_pos) / max(n_pos, 1)
    train = train.withColumn("poids", F.when(F.col("label") == 1, F.lit(poids)).otherwise(F.lit(1.0)))

    rf = RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="poids",
                                numTrees=60, maxDepth=8, seed=42)
    modele = Pipeline(stages=[VectorAssembler(inputCols=VARIABLES, outputCol="features"), rf]).fit(train)
    pred = (modele.transform(test)
            .withColumn("score", F.udf(lambda v: float(v[1]), "double")("probability")))

    auc_pr = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label",
                                           metricName="areaUnderPR").evaluate(pred)
    auc_roc = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label",
                                            metricName="areaUnderROC").evaluate(pred)
    res = {"depuis": depuis, "train": n, "train_fraudes": n_pos, "test": test.count(),
           "test_fraudes": test.where("label = 1").count(), "auc_pr": round(auc_pr, 4),
           "auc_roc": round(auc_roc, 4), "seuils": {}, "regles": metriques(pred, "alerte_regles"),
           "importance": dict(zip(VARIABLES, [round(x, 4) for x in modele.stages[-1].featureImportances.toArray()]))}
    for seuil in (0.5, 0.7, 0.9):
        res["seuils"][str(seuil)] = metriques(pred.withColumn("p", (F.col("score") >= seuil).cast("double")), "p")
    par_type = (pred.where("label = 1").groupBy("type_fraude")
                .agg(F.avg((F.col("score") >= 0.5).cast("double")).alias("rappel_modele"),
                     F.avg("alerte_regles").alias("rappel_regles"), F.count("*").alias("n"))
                .orderBy("type_fraude").collect())
    res["rappel_par_type"] = {r.type_fraude: {"n": r.n, "modele_0.5": round(r.rappel_modele, 4),
                                              "regles": round(r.rappel_regles, 4)} for r in par_type}

    pct = lambda x: "—" if x is None else f"{100 * x:.1f} %"  # noqa: E731
    l = [f"# Score appris (Spark MLlib, forêt aléatoire) vs règles — depuis le {depuis}", "",
         f"Apprentissage : {res['train']} transactions ({res['train_fraudes']} fraudes), "
         f"test (30 % les plus récentes) : {res['test']} ({res['test_fraudes']} fraudes).", "",
         f"AUC-PR = {res['auc_pr']}, AUC-ROC = {res['auc_roc']}", "",
         "| Détecteur (jeu de test) | VP | FP | FN | Précision | Rappel | F1 |", "|---|---:|---:|---:|---:|---:|---:|"]
    r = res["regles"]
    l.append(f"| Règles (au moins une alerte) | {r['vp']} | {r['fp']} | {r['fn']} | {pct(r['precision'])} | {pct(r['rappel'])} | {r['f1']} |")
    for s_, m in res["seuils"].items():
        l.append(f"| Modèle, score ≥ {s_} | {m['vp']} | {m['fp']} | {m['fn']} | {pct(m['precision'])} | {pct(m['rappel'])} | {m['f1']} |")
    l += ["", "Rappel par scénario (jeu de test) :", "", "| Scénario | Fraudes | Modèle (≥ 0,5) | Règles |", "|---|---:|---:|---:|"]
    for t, v in res["rappel_par_type"].items():
        l.append(f"| {t} | {v['n']} | {pct(v['modele_0.5'])} | {pct(v['regles'])} |")
    l += ["", "Importance des variables :", "", "| Variable | Importance |", "|---|---:|"]
    for k, v in sorted(res["importance"].items(), key=lambda x: -x[1]):
        l.append(f"| {k} | {v} |")
    md = "\n".join(l) + "\n"
    print(md)
    os.makedirs(os.path.dirname(args.sortie), exist_ok=True)
    open(args.sortie, "w", encoding="utf-8").write(md)
    json.dump(res, open(args.sortie.replace(".md", ".json"), "w", encoding="utf-8"), indent=2, ensure_ascii=False)
    spark.stop()


if __name__ == "__main__":
    main()
