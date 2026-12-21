# Évaluation des règles (depuis le 2026-12-21 15:40:00 UTC)

Transactions évaluées : 61806 — transactions frauduleuses injectées : 902

| Règle | Alertes | VP | FP | FN | VN | Précision stricte | Précision large | Rappel (tx) | Rappel (épisodes) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Montant anormal | 233 | 229 | 4 | 0 | 61573 | 98.3 % | 98.3 % | 100.0 % | 100.0 % (229/229) |
| Rafale | 4119 | 38 | 4081 | 385 | 57302 | 0.9 % | 1.8 % | 9.0 % | 71.7 % (38/53) |
| Voyage impossible | 120 | 106 | 14 | 22 | 61664 | 88.3 % | 88.3 % | 82.8 % | 82.8 % (106/128) |
| Commerçant à risque | 192 | 122 | 70 | 0 | 61614 | 63.5 % | 64.6 % | 100.0 % | 100.0 % (122/122) |
| Rafale adaptative | 958 | 42 | 916 | 381 | 60467 | 4.4 % | 5.1 % | 9.9 % | 79.2 % (42/53) |

Toutes règles confondues (positif = fraude_injectee) :

| | Prédit fraude | Prédit normal |
|---|---:|---:|
| **Fraude injectée** | 497 (VP) | 405 (FN) |
| **Normale** | 4128 (FP) | 56776 (VN) |

Précision 10.8 %, rappel 55.1 %.

Sensibilité de la règle rafale au seuil (calcul batch sur Silver, fenêtre glissante de 60 s) :

| Seuil (plus de N tx/min) | Tx au-dessus du seuil | Dont rafales injectées | Précision (tx) | Rappel (épisodes) |
|---:|---:|---:|---:|---:|
| 5 | 11594 | 300 | 2.6 % | 100.0 % |
| 6 | 5354 | 254 | 4.7 % | 100.0 % |
| 8 | 985 | 155 | 15.7 % | 94.3 % |
| 10 | 243 | 67 | 27.6 % | 56.6 % |

Toutes règles, avec la rafale adaptative à la place de la règle fixe : précision 33.5 %, rappel 55.3 %.

Filtrage des alertes de rafale par score minimal :

| Score minimal | Fixe : alertes | Précision | Rappel (épisodes) | Adaptative : alertes | Précision | Rappel (épisodes) |
|---:|---:|---:|---:|---:|---:|---:|
| 0.5 | 4119 | 0.9 % | 71.7 % | 958 | 4.4 % | 79.2 % |
| 0.55 | 4119 | 0.9 % | 71.7 % | 723 | 5.7 % | 77.4 % |
| 0.6 | 3419 | 0.9 % | 60.4 % | 527 | 7.4 % | 73.6 % |
| 0.65 | 1808 | 1.4 % | 47.2 % | 372 | 10.5 % | 73.6 % |
| 0.7 | 862 | 1.7 % | 28.3 % | 237 | 15.2 % | 67.9 % |
| 0.75 | 360 | 3.1 % | 20.8 % | 147 | 23.1 % | 64.1 % |
| 0.8 | 131 | 7.6 % | 18.9 % | 80 | 38.8 % | 58.5 % |
| 0.85 | 44 | 18.2 % | 15.1 % | 53 | 56.6 % | 56.6 % |
| 0.9 | 14 | 35.7 % | 9.4 % | 21 | 76.2 % | 30.2 % |
| 0.95 | 1 | 100.0 % | 1.9 % | 0 | — | 0.0 % |
