# Score appris (Spark MLlib, forêt aléatoire) vs règles — depuis le 2026-12-11

Apprentissage : 21635 transactions (327 fraudes), test (30 % les plus récentes) : 9273 (88 fraudes).

AUC-PR = 0.5423, AUC-ROC = 0.9619

| Détecteur (jeu de test) | VP | FP | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|
| Règles (au moins une alerte) | 57 | 618 | 31 | 8.4 % | 64.8 % | 0.1493 |
| Modèle, score ≥ 0.5 | 71 | 280 | 17 | 20.2 % | 80.7 % | 0.3235 |
| Modèle, score ≥ 0.7 | 60 | 97 | 28 | 38.2 % | 68.2 % | 0.4898 |
| Modèle, score ≥ 0.9 | 31 | 17 | 57 | 64.6 % | 35.2 % | 0.4559 |

Rappel par scénario (jeu de test) :

| Scénario | Fraudes | Modèle (≥ 0,5) | Règles |
|---|---:|---:|---:|
| commercant_risque | 13 | 100.0 % | 92.3 % |
| montant_anormal | 26 | 96.2 % | 100.0 % |
| rafale | 32 | 65.6 % | 6.2 % |
| voyage_impossible | 17 | 70.6 % | 100.0 % |

Importance des variables :

| Variable | Importance |
|---|---:|
| nb_20s | 0.2608 |
| log_montant | 0.1841 |
| commercant_surveille | 0.1774 |
| ratio_moyenne | 0.1651 |
| nb_1min | 0.1491 |
| dist_prec_km | 0.0335 |
| vitesse_kmh | 0.03 |
| heure | 0.0 |
