# Score appris (Spark MLlib, forêt aléatoire) vs règles — depuis le 2026-12-11

Apprentissage : 101722 transactions (1384 fraudes), test (30 % les plus récentes) : 43609 (616 fraudes).

AUC-PR = 0.6211, AUC-ROC = 0.9401

| Détecteur (jeu de test) | VP | FP | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|
| Règles (au moins une alerte) | 349 | 2900 | 267 | 10.7 % | 56.7 % | 0.1806 |
| Modèle, score ≥ 0.5 | 511 | 1067 | 105 | 32.4 % | 83.0 % | 0.4658 |
| Modèle, score ≥ 0.7 | 484 | 720 | 132 | 40.2 % | 78.6 % | 0.5319 |
| Modèle, score ≥ 0.9 | 362 | 257 | 254 | 58.5 % | 58.8 % | 0.5862 |

Rappel par scénario (jeu de test) :

| Scénario | Fraudes | Modèle (≥ 0,5) | Règles |
|---|---:|---:|---:|
| commercant_risque | 77 | 100.0 % | 100.0 % |
| montant_anormal | 153 | 98.7 % | 100.0 % |
| rafale | 288 | 64.2 % | 11.8 % |
| voyage_impossible | 98 | 100.0 % | 86.7 % |

Importance des variables :

| Variable | Importance |
|---|---:|
| nb_20s | 0.2746 |
| ratio_moyenne | 0.1925 |
| commercant_surveille | 0.1894 |
| log_montant | 0.1337 |
| nb_1min | 0.0841 |
| vitesse_kmh | 0.0736 |
| dist_prec_km | 0.0508 |
| heure | 0.0012 |
