# Évaluation des règles (depuis le 2026-12-11)

Transactions évaluées : 82088 — transactions frauduleuses injectées : 1099

| Règle | Alertes | VP | FP | FN | VN | Précision stricte | Précision large | Rappel (tx) | Rappel (épisodes) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Montant anormal | 315 | 306 | 9 | 2 | 81771 | 97.1 % | 97.1 % | 99.4 % | 99.4 % (306/308) |
| Rafale | 5497 | 54 | 5443 | 509 | 76082 | 1.0 % | 1.6 % | 9.6 % | 73.2 % (52/71) |
| Voyage impossible | 82 | 78 | 4 | 6 | 82000 | 95.1 % | 95.1 % | 92.9 % | 92.9 % (78/84) |
| Commerçant à risque | 216 | 143 | 73 | 1 | 81871 | 66.2 % | 67.1 % | 99.3 % | 99.3 % (143/144) |

Toutes règles confondues (positif = fraude_injectee) :

| | Prédit fraude | Prédit normal |
|---|---:|---:|
| **Fraude injectée** | 583 (VP) | 516 (FN) |
| **Normale** | 5489 (FP) | 75500 (VN) |

Précision 9.6 %, rappel 53.0 %.

Sensibilité de la règle rafale au seuil (calcul batch sur Silver, fenêtre glissante de 60 s) :

| Seuil (plus de N tx/min) | Tx au-dessus du seuil | Dont rafales injectées | Précision (tx) | Rappel (épisodes) |
|---:|---:|---:|---:|---:|
| 5 | 15986 | 451 | 2.8 % | 100.0 % |
| 6 | 7712 | 384 | 5.0 % | 100.0 % |
| 8 | 1456 | 244 | 16.8 % | 95.8 % |
| 10 | 372 | 116 | 31.2 % | 71.8 % |
