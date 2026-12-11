-- Schéma Cassandra PayTanja (idempotent : IF NOT EXISTS).
-- Mini-projet sur 8 Go : un seul nœud (cassandra-1), donc RF = 1 dans dc_tanger.
-- En production : {'dc_tanger': 3} (voir README, section cohérence).
CREATE KEYSPACE IF NOT EXISTS paytanja
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1};

-- Table modélisée à partir de LA requête de l'application :
--   « les 20 dernières transactions d'une carte »
--   SELECT ... FROM transactions_par_carte WHERE carte_id = ? LIMIT 20;
-- * clé de partition carte_id : la requête ne lit qu'une partition (un seul nœud interrogé) ;
-- * colonnes de regroupement (ts DESC, tx_id) : les lignes sont déjà triées de la plus
--   récente à la plus ancienne sur disque -> LIMIT 20 lit les 20 premières, sans tri ;
--   tx_id rend la clé unique si deux paiements tombent à la même milliseconde ;
-- * TTL 7 jours : la table sert la consultation récente, pas l'historique (qui est dans
--   Iceberg). Le TTL borne la taille des partitions (~2,4 tx/min/carte dans la
--   simulation -> ~24 000 lignes max. par carte) ; TWCS (fenêtres d'un jour) supprime des
--   SSTables entières à expiration, sans compaction coûteuse des tombstones.
CREATE TABLE IF NOT EXISTS paytanja.transactions_par_carte (
    carte_id       text,
    ts             timestamp,
    tx_id          text,
    montant        double,
    ville          text,
    commercant_id  text,
    PRIMARY KEY ((carte_id), ts, tx_id)
) WITH CLUSTERING ORDER BY (ts DESC, tx_id ASC)
  AND default_time_to_live = 604800
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS',
                    'compaction_window_size': 1};
