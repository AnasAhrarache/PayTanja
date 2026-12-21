"""Génère les graphiques du rapport (rapport/figures/*.pdf) à partir de docs/resultats/.

Usage (depuis la racine du dépôt, Python avec matplotlib) : python rapport/figures.py
Les figures sont vectorielles (PDF) et relues par rapport.tex.
"""
import json
import os
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(RACINE, "docs", "resultats")
SORTIE = os.path.join(RACINE, "rapport", "figures")

# Palette de référence (ordre catégoriel fixe) et encres de texte
BLEU, ORANGE, VERT_EAU = "#257de0", "#f47230", "#00b894"
TEXTE, TEXTE_2, GRILLE = "#191919", "#666666", "#e6e6e6"
NOMS = {"montant_anormal": "Montant\nanormal", "rafale": "Rafale\n(énoncé)", "rafale_adaptative": "Rafale\nadaptative",
        "voyage_impossible": "Voyage\nimpossible", "commercant_risque": "Commerçant\nà risque"}

plt.rcParams.update({
    "font.family": "serif", "font.size": 9, "axes.edgecolor": GRILLE, "axes.labelcolor": TEXTE_2,
    "xtick.color": TEXTE_2, "ytick.color": TEXTE_2, "text.color": TEXTE, "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": GRILLE, "grid.linewidth": 0.6,
    "axes.axisbelow": True, "legend.frameon": False, "savefig.bbox": "tight",
})


def lire(nom):
    with open(os.path.join(RES, nom), encoding="utf-8") as f:
        return json.load(f)


def fr(x, d=1):
    return f"{x:.{d}f}".replace(".", ",")


def barres_groupees(ax, etiquettes, series, unite="", fmt=lambda v: fmt_def(v)):
    """series : liste de (nom, couleur, valeurs). Écart de 2 px entre barres voisines."""
    n = len(series)
    largeur = 0.8 / n
    for i, (nom, couleur, valeurs) in enumerate(series):
        xs = [k + (i - (n - 1) / 2) * largeur for k in range(len(etiquettes))]
        barres = ax.bar(xs, valeurs, largeur * 0.92, color=couleur, label=nom, zorder=2)
        for b, v in zip(barres, valeurs):
            ax.annotate(fmt(v) + unite, (b.get_x() + b.get_width() / 2, b.get_height()),
                        xytext=(0, 2), textcoords="offset points", ha="center", va="bottom",
                        fontsize=7, color=TEXTE)
    ax.set_xticks(range(len(etiquettes)), etiquettes)
    ax.grid(axis="x", visible=False)


def fmt_def(v):
    return fr(v, 0) if v >= 10 else fr(v, 1)


def enregistrer(fig, nom):
    os.makedirs(SORTIE, exist_ok=True)
    fig.savefig(os.path.join(SORTIE, nom))
    plt.close(fig)
    print("figure", nom)


def precision_rappel():
    e = lire("evaluation.json")["regles"]
    regles = list(NOMS)
    fig, ax = plt.subplots(figsize=(6.2, 2.6))
    barres_groupees(ax, [NOMS[r] for r in regles], [
        ("Précision stricte", BLEU, [100 * e[r]["precision_stricte"] for r in regles]),
        ("Rappel par épisode", ORANGE, [100 * e[r]["rappel_episodes"] for r in regles]),
    ], unite=" %")
    ax.set_ylim(0, 115)
    ax.set_ylabel("%")
    ax.legend(loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.12))
    enregistrer(fig, "precision_rappel.pdf")


def sensibilite_rafale():
    s = lire("evaluation.json")["sensibilite_rafale"]
    seuils = [x["seuil_plus_de"] for x in s]
    prec = [100 * x["precision_tx"] for x in s]
    rap = [100 * x["rappel_episodes"] for x in s]
    fig, ax = plt.subplots(figsize=(6.2, 2.5))
    ax.plot(seuils, prec, color=BLEU, lw=2, marker="o", ms=5, zorder=3)
    ax.plot(seuils, rap, color=ORANGE, lw=2, marker="o", ms=5, zorder=3)
    for x, p, r in zip(seuils, prec, rap):
        ax.annotate(fr(p) + " %", (x, p), xytext=(0, -11), textcoords="offset points", ha="center", fontsize=7)
        ax.annotate(fr(r) + " %", (x, r), xytext=(0, 5), textcoords="offset points", ha="center", fontsize=7)
    ax.annotate("Rappel (épisodes)", (seuils[-1], rap[-1]), xytext=(8, 0), textcoords="offset points",
                va="center", fontsize=8, color=TEXTE)
    ax.annotate("Précision (transactions)", (seuils[-1], prec[-1]), xytext=(8, 0),
                textcoords="offset points", va="center", fontsize=8, color=TEXTE)
    ax.axvline(5, color=TEXTE_2, lw=0.8, ls="--", zorder=1)
    ax.text(5.08, 60, "seuil de l'énoncé", fontsize=7, color=TEXTE_2)
    ax.set_xticks(seuils, [f"> {x}" for x in seuils])
    ax.set_xlabel("Seuil de la règle rafale (transactions par minute)")
    ax.set_ylabel("%")
    ax.set_ylim(-8, 112)
    ax.set_xlim(4.6, 12.6)
    enregistrer(fig, "sensibilite_rafale.pdf")


def courbe_score():
    c = lire("evaluation.json")["courbe_score"]
    fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.6), sharey=True)
    for ax, cle, titre in ((axes[0], "precision", "Précision"), (axes[1], "rappel_episodes", "Rappel (épisodes)")):
        for regle, nom, couleur in (("rafale", "Règle de l'énoncé", BLEU), ("rafale_adaptative", "Variante adaptative", ORANGE)):
            pts = [p for p in c[regle] if p[cle] is not None]
            ax.plot([p["seuil"] for p in pts], [100 * p[cle] for p in pts], color=couleur, lw=2, marker="o", ms=4, label=nom)
        ax.set_title(titre, fontsize=9, loc="left", color=TEXTE)
        ax.set_xlabel("Score minimal des alertes gardées")
        ax.xaxis.set_major_formatter(lambda v, _: fr(v))
        ax.set_ylim(-3, 105)
    axes[0].set_ylabel("%")
    axes[0].legend(loc="upper left", fontsize=8)
    enregistrer(fig, "courbe_score.pdf")


def latence_par_regle():
    d = lire("latence_spark.json")
    g = d["latence_kafka_a_kafka"]
    pr = d["par_regle"]
    cles = ["ensemble"] + [r for r in NOMS if r in pr]
    noms = [f"Toutes\n(n={g['n']})"] + [f"{NOMS[r]}\n(n={pr[r]['n']})" for r in cles[1:]]
    val = lambda k, c: (g if c == "ensemble" else pr[c])[k] / 1000  # noqa: E731
    fig, ax = plt.subplots(figsize=(6.2, 2.6))
    barres_groupees(ax, noms, [
        ("p50", BLEU, [val("p50_ms", c) for c in cles]),
        ("p95", ORANGE, [val("p95_ms", c) for c in cles]),
        ("p99", VERT_EAU, [val("p99_ms", c) for c in cles]),
    ], unite=" s", fmt=lambda v: fr(v, 1))
    ax.axhline(5, color=TEXTE_2, lw=0.8, ls="--")
    ax.text(len(cles) - 0.55, 5.1, "objectif 5 s", fontsize=7, color=TEXTE_2, ha="right")
    ax.set_ylim(0, 6)
    ax.set_ylabel("secondes")
    ax.legend(loc="upper left", ncol=3)
    enregistrer(fig, "latence_par_regle.pdf")


def spark_flink():
    s = lire("latence_rafale_spark.json")["latence_kafka_a_kafka"]
    f = lire("latence_rafale_flink.json")["latence_kafka_a_kafka"]
    fig, ax = plt.subplots(figsize=(6.2, 2.4))
    barres_groupees(ax, ["p50", "p95", "p99", "max"], [
        (f"Spark Structured Streaming (n={s['n']})", BLEU,
         [s[k] / 1000 for k in ("p50_ms", "p95_ms", "p99_ms", "max_ms")]),
        (f"Flink SQL (n={f['n']})", ORANGE, [f[k] / 1000 for k in ("p50_ms", "p95_ms", "p99_ms", "max_ms")]),
    ], unite=" s", fmt=lambda v: fr(v, 2))
    ax.set_ylim(0, 5.4)
    ax.set_ylabel("secondes")
    ax.legend(loc="upper left")
    enregistrer(fig, "spark_flink.pdf")


def en_mio(txt):
    v, u = re.match(r"([\d.]+)\s*(MiB|GiB)", txt).groups()
    return float(v) * (1024 if u == "GiB" else 1)


def memoire():
    lignes = []
    for ligne in open(os.path.join(RES, "memoire.txt"), encoding="utf-8-sig"):
        m = re.match(r"^(\S+)\s+\S+\s+(.+?)\s*/\s*(\S+)\s", ligne)
        if m and m.group(1) != "NAME":
            lignes.append((m.group(1), en_mio(m.group(2)), en_mio(m.group(3))))
    lignes.sort(key=lambda x: x[1])
    fig, ax = plt.subplots(figsize=(6.2, 2.6))
    ys = range(len(lignes))
    ax.barh(ys, [l[2] for l in lignes], 0.6, color=GRILLE, label="Limite du conteneur", zorder=2)
    ax.barh(ys, [l[1] for l in lignes], 0.6, color=BLEU, label="Utilisé", zorder=3)
    for y, (_, u, lim) in zip(ys, lignes):
        ax.text(lim + 30, y, f"{u:.0f} / {lim:.0f} Mio", va="center", fontsize=7)
    ax.set_yticks(list(ys), [l[0] for l in lignes])
    ax.set_xlabel("Mio")
    ax.set_xlim(0, max(l[2] for l in lignes) * 1.35)
    ax.grid(axis="y", visible=False)
    total = sum(l[1] for l in lignes) / 1024
    ax.set_title(f"Total utilisé : {fr(total)} Gio", fontsize=9, loc="left", color=TEXTE)
    ax.legend(loc="lower right")
    enregistrer(fig, "memoire.pdf")


def mllib():
    m = lire("mllib.json")
    pts = [("Règles", m["regles"])] + [(f"Modèle, seuil {s.replace('.', ',')}", v) for s, v in m["seuils"].items()]
    fig, ax = plt.subplots(figsize=(6.2, 2.7))
    xs = [100 * v["rappel"] for _, v in pts]
    ys = [100 * v["precision"] for _, v in pts]
    ax.plot(xs[1:], ys[1:], color=BLEU, lw=1.2, zorder=2)
    ax.scatter(xs[1:], ys[1:], s=40, color=BLEU, edgecolor="white", linewidth=1.5, zorder=3,
               label="Forêt aléatoire MLlib")
    ax.scatter(xs[:1], ys[:1], s=55, color=ORANGE, marker="s", edgecolor="white", linewidth=1.5, zorder=3,
               label="Règles (au moins une alerte)")
    for (nom, _), x, y in zip(pts, xs, ys):
        ax.annotate(f"{nom}\n{fr(y)} % / {fr(x)} %", (x, y), xytext=(6, 4), textcoords="offset points",
                    fontsize=7)
    ax.set_xlabel("Rappel (%)")
    ax.set_ylabel("Précision (%)")
    ax.set_xlim(25, 100)
    ax.set_ylim(0, 105)
    ax.legend(loc="upper right")
    enregistrer(fig, "mllib.pdf")


if __name__ == "__main__":
    precision_rappel()
    sensibilite_rafale()
    courbe_score()
    latence_par_regle()
    spark_flink()
    memoire()
    mllib()
