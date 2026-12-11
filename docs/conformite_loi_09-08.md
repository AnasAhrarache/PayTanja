# Note de conformité : loi 09-08 et CNDP

Cette note explique comment PayTanja traite les données personnelles. Le cadre est la **loi n° 09-08** du 18 février 2009 sur la protection des personnes physiques à l'égard du traitement des données à caractère personnel. Son application est contrôlée par la **CNDP** (Commission nationale de contrôle de la protection des données à caractère personnel).

Les données de ce projet sont **entièrement synthétiques** : aucune personne réelle n'est concernée. La note décrit ce qu'il faudrait faire si le même pipeline traitait de vraies transactions de carte. Les numéros d'articles sont donnés à titre indicatif ; ils doivent être vérifiés sur le texte officiel avant toute utilisation hors du cadre pédagogique.

## 1. Données traitées et qualification

| Donnée | Personnelle ? | Commentaire |
|---|---|---|
| `carte_id` | Oui (identifiant indirect du porteur) | Pseudonymisé dès l'ingestion (§ 3) |
| `montant`, `ts`, `commercant_id` | Oui, une fois rattachées à une carte | Révèlent les habitudes de consommation |
| `ville`, `lat`, `lon` | Oui, et sensibles en pratique | Permettent de suivre les déplacements du porteur |
| `fraude_injectee`, `type_fraude` | Non (vérité terrain synthétique) | Servent uniquement à l'évaluation |

**Une donnée pseudonymisée reste une donnée personnelle.** Celui qui détient la clé peut faire le lien entre le pseudonyme et la carte. La pseudonymisation est donc une **mesure de sécurité** au sens de la loi (art. 23 et 24). Elle ne fait pas sortir les données du champ de la loi, contrairement à une anonymisation irréversible.

## 2. Principes appliqués

- **Finalité déterminée et légitime** (art. 3) : la seule finalité est la détection de fraude sur les paiements. Les alertes et les tables Gold ne servent pas au profilage commercial.
- **Proportionnalité et minimisation** : aucun nom, PAN (numéro de carte complet), CVV ni date d'expiration n'est traité. Le pipeline ne garde que les champs nécessaires aux quatre règles.
- **Durée de conservation limitée** :
  - Cassandra (vue opérationnelle « 20 derniers paiements ») : TTL de 7 jours, suppression automatique.
  - Iceberg Bronze/Silver/Gold : en production, une politique de rétention serait à fixer avec le DPO, par exemple suppression des partitions `jour` au-delà de N mois, puis `expire_snapshots` et `remove_orphan_files`. Sans ces deux opérations, les fichiers des anciens snapshots restent physiquement sur disque.
- **Base légale** (art. 4) : en production, la lutte contre la fraude s'appuierait sur l'exécution du contrat de carte et sur les obligations légales de l'émetteur, et non sur un consentement ad hoc.
- **Droits des personnes** (accès, rectification, opposition : art. 7 à 9) : le pseudonyme est déterministe. Pour répondre à une demande, l'exploitant recalcule le pseudonyme de la carte avec la clé et retrouve ainsi toutes ses lignes ; c'est ce que fait `cassandra/derniers_paiements.py`.

## 3. Mesure technique : pseudonymisation HMAC

```
pseudonyme = "P" + HMAC-SHA256(clé, carte_id)[:16 caractères hex]
```

- **Pourquoi un HMAC et pas un simple SHA-256** : il n'existe que 500 identifiants possibles. Même avec de vrais numéros de carte, l'espace reste petit : une fois le BIN de l'émetteur connu et la clé de Luhn prise en compte, il reste de l'ordre de 10^9 numéros par BIN. Un hachage sans clé se casse donc par dictionnaire, en millisecondes ici et en quelques heures pour de vrais numéros. Sans la clé, le HMAC ne peut être ni inversé ni recalculé.
- **Où** : dans le producteur, avant l'écriture dans Kafka. Aucun composant en aval (Kafka, Spark, Iceberg, Cassandra, tableau de bord) ne voit l'identifiant en clair.
- **Clé** : stockée dans `.env`, générée aléatoirement par `run.ps1 up`, exclue de Git par `.gitignore`. Seul `.env.example` est versionné. En production, la clé irait dans un coffre-fort (Vault, KMS) avec rotation, et serait séparée des données.
- **Troncature à 64 bits** : le risque de collision est négligeable pour 500 cartes, et encore faible pour quelques millions.

## 4. Autres mesures de sécurité (art. 23) à prévoir en production

- Chiffrement en transit : TLS sur Kafka, Cassandra et l'interface du tableau de bord (non activé dans ce prototype).
- Authentification et ACL : SASL sur Kafka, rôles Cassandra, authentification Airflow et Streamlit. Le prototype tourne sans authentification sur un réseau Docker local.
- Chiffrement au repos du warehouse Iceberg et des volumes Cassandra.
- Journalisation des accès aux données de détail.

## 5. Formalités auprès de la CNDP

- **Déclaration ou autorisation préalable** (art. 12 et suivants) : un traitement de détection de fraude sur les données de paiement relève en principe de l'**autorisation préalable**, car il peut conduire à exclure une personne du bénéfice d'un service (blocage d'une carte). Le dossier décrirait la finalité, les catégories de données, les destinataires, les durées de conservation et les mesures de sécurité ; cette note en constitue une ébauche.
- **Transfert hors du Maroc** (art. 43 et 44) : ce prototype n'en fait aucun. En revanche, un hébergement en nuage hors du territoire nécessiterait une autorisation de la CNDP.
- **Décision automatisée** : une alerte ne doit pas, à elle seule, bloquer définitivement une carte. Une vérification humaine ou un canal de contestation pour le porteur est nécessaire. Notre score MLlib et nos règles produisent des **alertes**, pas des décisions.

## 6. Ce que le prototype ne couvre pas

Il n'y a ni TLS, ni authentification, ni rotation de clé, ni politique de rétention Iceberg automatisée, ni registre des traitements. Ces points sont listés dans la section « Limites » du README.
