"""Génère rapport/valeurs.tex et rapport/evaluation.tex à partir de docs/resultats/.

Les chiffres du rapport ne sont jamais recopiés à la main : ce script relit les
sorties brutes des mesures (JSON, texte) et produit des macros LaTeX.
Usage (depuis la racine du dépôt) : python rapport/generer_valeurs.py
"""
import glob
import json
import os
import re

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(RACINE, "docs", "resultats")
NOMS_REGLES = {"montant_anormal": "Montant anormal", "rafale": "Rafale (énoncé)", "rafale_adaptative": "Rafale adaptative",
               "voyage_impossible": "Voyage impossible", "commercant_risque": "Commerçant à risque"}


def lire_json(*noms):
    for nom in noms:
        chemin = os.path.join(RES, nom)
        if os.path.exists(chemin):
            with open(chemin, encoding="utf-8") as f:
                return json.load(f)
    return None


def nb(x):
    """Entier avec espace fine insécable comme séparateur de milliers."""
    return f"{x:,}".replace(",", "\\,")


def pct(x):
    return "--" if x is None else f"{100 * x:.1f}".replace(".", "{,}") + "\\,\\%"


def macro(nom, valeur):
    return f"\\newcommand{{\\{nom}}}{{{valeur}}}\n"


def valeurs():
    out = ["% Fichier généré par rapport/generer_valeurs.py, ne pas modifier.\n"]

    lat = lire_json("latence_spark.json")
    k = (lat or {}).get("latence_kafka_a_kafka", {})
    for nom, cle in [("LatPcinquante", "p50_ms"), ("LatPquatrevingtquinze", "p95_ms"),
                     ("LatPquatrevingtdixneuf", "p99_ms"), ("LatMax", "max_ms")]:
        out.append(macro(nom, nb(k[cle]) if cle in k else "--"))
    out.append(macro("LatSousCinq", pct(k.get("part_sous_5s"))))
    out.append(macro("LatEchantillon", nb(k.get("n", 0))))

    e = lire_json("evaluation.json") or {}
    if "courbe_score" in e:
        fixe, adap = e["regles"]["rafale"], e["regles"]["rafale_adaptative"]
        t, v, s = e["toutes_regles"], e["toutes_regles_adaptative"], e["seuil_score_conseille"]
        ff, fa = (next(p for p in e["courbe_score"][r] if p["seuil"] == s) for r in ("rafale", "rafale_adaptative"))
        out += [macro("EvalTx", nb(e["transactions"])), macro("ScoreConseille", str(s).replace(".", "{,}")),
                macro("FixePrecision", pct(fixe["precision_stricte"])), macro("FixeRappel", pct(fixe["rappel_episodes"])),
                macro("FixeFP", nb(fixe["fp"])), macro("AdaptFP", nb(adap["fp"])),
                macro("AdaptPrecision", pct(adap["precision_stricte"])), macro("AdaptRappel", pct(adap["rappel_episodes"])),
                macro("FixeFiltreePrecision", pct(ff["precision"])), macro("FixeFiltreeRappel", pct(ff["rappel_episodes"])),
                macro("AdaptFiltreePrecision", pct(fa["precision"])), macro("AdaptFiltreeRappel", pct(fa["rappel_episodes"])),
                macro("EnoncePrecision", pct(t["precision"])), macro("EnonceRappel", pct(t["rappel"])),
                macro("VariantePrecision", pct(v["precision"])), macro("VarianteRappel", pct(v["rappel"]))]

    inj = (lire_json("injection_dashboard.json") or {}).get("latence_s", {})
    out.append(macro("InjectionLatences", ", ".join(f"{k.lower()} {x:.2f}".replace(".", "{,}") + "~s" for k, x in inj.items()) or "--"))
    tests = os.path.join(RES, "tests_pytest.txt")
    m = re.search(r"(\d+) passed", open(tests, encoding="utf-8").read()) if os.path.exists(tests) else None
    out.append(macro("NbTests", m[1] if m else "--"))

    r = lire_json("redemarrage.json") or {}
    attendu = r.get("bronze_tx_distincts", 0) + r.get("tx_kafka_absents_de_bronze", 0)
    out += [macro("RedAttendues", nb(attendu)), macro("RedBronze", nb(r.get("bronze_lignes", 0))),
            macro("RedDoublons", nb(r.get("bronze_doublons", 0))),
            macro("RedManquantes", nb(r.get("tx_kafka_absents_de_bronze", 0))),
            macro("RedAlertesKafka", nb(r.get("kafka_alertes_messages", 0))),
            macro("RedAlertesDistinctes", nb(r.get("kafka_alertes_distinctes", 0))),
            macro("RedAlertesDoublons", nb(r.get("iceberg_alertes_doublons", 0)))]

    # Test du DAG : dernier fichier test_dag_*.txt
    fichiers = sorted(glob.glob(os.path.join(RES, "test_dag_*.txt")), key=os.path.getmtime)
    phrase = "Le test du DAG n'a pas encore été exécuté."
    if fichiers:
        txt = open(fichiers[-1], encoding="utf-8").read()
        ok = [m in txt for m in ("IDEMPOTENCE : OK", "CONTRÔLE BLOQUANT : OK", "RETOUR À L'ÉTAT SAIN : OK")]
        phrase = (f"Résultat (\\code{{docs/resultats/{os.path.basename(fichiers[-1]).replace('_', chr(92) + '_')}}}) : "
                  f"idempotence {'vérifiée' if ok[0] else 'NON vérifiée'}, "
                  f"contrôle bloquant {'vérifié' if ok[1] else 'NON vérifié'}, "
                  f"retour à l'état sain {'vérifié' if ok[2] else 'NON vérifié'}.")
    out.append(macro("DagResultat", phrase))

    s, f = lire_json("latence_rafale_spark.json"), lire_json("latence_rafale_flink.json")
    if s and f and s["latence_kafka_a_kafka"].get("n") and f["latence_kafka_a_kafka"].get("n"):
        ks, kf = s["latence_kafka_a_kafka"], f["latence_kafka_a_kafka"]
        phrase = (f"Mesurées en même temps sur la règle rafale, les latences valent : "
                  f"Spark p50 {nb(ks['p50_ms'])}~ms et p95 {nb(ks['p95_ms'])}~ms ; "
                  f"Flink p50 {nb(kf['p50_ms'])}~ms et p95 {nb(kf['p95_ms'])}~ms. "
                  "Flink traite chaque événement dès son arrivée, sans attendre la fin d'un micro-batch.")
    else:
        phrase = "La comparaison de latence n'a pas encore été exécutée."
    out.append(macro("FlinkResultat", phrase))

    m = lire_json("mllib.json")
    if m:
        s5, rg = m["seuils"].get("0.5", {}), m["regles"]
        phrase = (f"Sur l'échantillon de test ({nb(m['test'])} transactions, dont {nb(m['test_fraudes'])} fraudes), "
                  f"nous obtenons une AUC-PR de {str(m['auc_pr']).replace('.', '{,}')}. "
                  f"Au seuil de 0,5, le modèle a une précision de {pct(s5.get('precision'))} "
                  f"pour un rappel de {pct(s5.get('rappel'))}. "
                  f"Sur les mêmes transactions, l'union des règles donne {pct(rg.get('precision'))} "
                  f"de précision pour {pct(rg.get('rappel'))} de rappel.")
    else:
        phrase = "Le modèle n'a pas encore été évalué."
    out.append(macro("MllibResultat", phrase))

    phrase = "La consommation mémoire n'a pas encore été mesurée."
    chemin = os.path.join(RES, "memoire.txt")
    if os.path.exists(chemin):
        total, lignes = 0.0, []
        for ligne in open(chemin, encoding="utf-8-sig"):
            mo = re.search(r"^(\S+)\s+\S+\s+([\d.]+)(MiB|GiB)\s*/", ligne)
            if mo:
                v = float(mo.group(2)) * (1024 if mo.group(3) == "GiB" else 1)
                total += v
                lignes.append((mo.group(1), v))
        if lignes:
            detail = ", ".join(f"\\code{{{n.replace('_', chr(92) + '_')}}} {v:.0f}~Mo"
                               for n, v in sorted(lignes, key=lambda x: -x[1]))
            phrase = (f"Pendant le streaming, les conteneurs occupent au total {total / 1024:.1f}".replace(".", "{,}")
                      + f"~Go ({detail}).")
    out.append(macro("MemoireResultat", phrase))
    return "".join(out)


def evaluation():
    e = lire_json("evaluation.json", "evaluation_essai.json")
    if not e:
        return "Évaluation non exécutée.\n"
    lignes = ["% Fichier généré par rapport/generer_valeurs.py, ne pas modifier.\n",
              "\\begin{table}[h]\\centering\\small\\setlength{\\tabcolsep}{4pt}\n\\begin{tabular}{lrrrrrrr}\n\\toprule\n",
              "Règle & VP & FP & FN & Préc. stricte & Préc. large & Rappel tx & Rappel épisodes \\\\\n\\midrule\n"]
    for regle, nom in NOMS_REGLES.items():
        r = e["regles"].get(regle)
        if not r:
            continue
        lignes.append(f"{nom} & {nb(r['vp'])} & {nb(r['fp'])} & {nb(r['fn'])} & {pct(r['precision_stricte'])} & "
                      f"{pct(r['precision_large'])} & {pct(r['rappel_transactions'])} & "
                      f"{pct(r['rappel_episodes'])} ({r['episodes_detectes']}/{r['episodes_injectes']}) \\\\\n")
    t = e["toutes_regles"]
    v = e.get("toutes_regles_adaptative")
    lignes.append(f"\\midrule\nQuatre règles de l'énoncé & {nb(t['vp'])} & {nb(t['fp'])} & {nb(t['fn'])} & "
                  f"\\multicolumn{{2}}{{c}}{{{pct(t['precision'])}}} & {pct(t['rappel'])} & -- \\\\\n")
    if v:
        lignes.append(f"Avec la rafale adaptative & {nb(v['vp'])} & {nb(v['fp'])} & {nb(v['fn'])} & "
                      f"\\multicolumn{{2}}{{c}}{{{pct(v['precision'])}}} & {pct(v['rappel'])} & -- \\\\\n")
    lignes.append("\\bottomrule\n\\end{tabular}\n"
                  f"\\caption{{Précision et rappel par règle ({nb(e['transactions'])} transactions, "
                  f"{nb(e['fraudes_injectees_tx'])} frauduleuses)}}\n\\end{{table}}\n\n")

    lignes.append("\\begin{table}[h]\\centering\\small\n\\begin{tabular}{rrrr}\n\\toprule\n"
                  "Seuil (plus de $n$ tx/min) & Tx au-dessus & Précision (tx) & Rappel (épisodes) \\\\\n\\midrule\n")
    for s in e.get("sensibilite_rafale", []):
        lignes.append(f"{s['seuil_plus_de']} & {nb(s['tx_au_dessus'])} & {pct(s['precision_tx'])} & "
                      f"{pct(s['rappel_episodes'])} \\\\\n")
    lignes.append("\\bottomrule\n\\end{tabular}\n\\caption{Sensibilité de la règle rafale au seuil "
                  "(recalcul en batch sur Silver)}\n\\end{table}\n")
    c = e.get("courbe_score")
    if c:
        lignes.append("\n\\begin{table}[h]\\centering\\small\n\\begin{tabular}{r@{\\hspace{2em}}rrr@{\\hspace{2em}}rrr}\n\\toprule\n"
                      " & \\multicolumn{3}{c}{Règle de l'énoncé} & \\multicolumn{3}{c}{Variante adaptative} \\\\\n"
                      "Score minimal & Alertes & Précision & Rappel & Alertes & Précision & Rappel \\\\\n\\midrule\n")
        for a, b in zip(c["rafale"], c["rafale_adaptative"]):
            if a["seuil"] not in (0.5, 0.6, 0.7, 0.8, 0.85, 0.9):
                continue
            cellules = [str(a["seuil"]).replace(".", "{,}")]
            for x in (a, b):
                cellules += [nb(x["alertes"]), pct(x["precision"]), pct(x["rappel_episodes"])]
            lignes.append(" & ".join(cellules) + " \\\\\n")
        lignes.append("\\bottomrule\n\\end{tabular}\n\\caption{Alertes de rafale gardées selon leur score "
                      "(rappel par épisode)}\\label{tab:score}\n\\end{table}\n")
    return "".join(lignes)


if __name__ == "__main__":
    d = os.path.join(RACINE, "rapport")
    open(os.path.join(d, "valeurs.tex"), "w", encoding="utf-8").write(valeurs())
    open(os.path.join(d, "evaluation.tex"), "w", encoding="utf-8").write(evaluation())
    print("valeurs.tex et evaluation.tex régénérés")
