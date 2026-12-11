"""CLI : les 20 dernières transactions d'une carte (requête de service Cassandra).

  python cassandra/derniers_paiements.py C0042            # identifiant en clair
  python cassandra/derniers_paiements.py --pseudo P3fa...  # pseudonyme directement

Si la pseudonymisation est active, l'identifiant en clair est converti en pseudonyme
avec la clé HMAC (seul un service autorisé, qui détient la clé, peut le faire).
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cassandra import ConsistencyLevel  # noqa: E402
from cassandra.cluster import Cluster  # noqa: E402
from cassandra.query import SimpleStatement  # noqa: E402

from commun.pseudo import cle_depuis_env, pseudonymiser  # noqa: E402

REQUETE = ("SELECT ts, tx_id, montant, ville, commercant_id FROM paytanja.transactions_par_carte "
           "WHERE carte_id = %s LIMIT 20")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("carte", nargs="?", help="identifiant en clair (ex. C0042)")
    ap.add_argument("--pseudo", help="pseudonyme déjà calculé")
    ap.add_argument("--hote", default=os.environ.get("CASSANDRA_HOTE", "localhost"))
    ap.add_argument("--coherence", default="LOCAL_ONE", help="LOCAL_ONE (TP) / LOCAL_QUORUM (prod)")
    args = ap.parse_args()
    if not (args.carte or args.pseudo):
        ap.error("donner une carte (C0042) ou --pseudo")
    cle_partition = args.pseudo or pseudonymiser(args.carte, cle_depuis_env())

    session = Cluster([args.hote]).connect()
    stmt = SimpleStatement(REQUETE, consistency_level=getattr(ConsistencyLevel, args.coherence))
    lignes = list(session.execute(stmt, (cle_partition,)))
    print(f"Carte {args.carte or ''} -> clé de partition {cle_partition} "
          f"({len(lignes)} lignes, cohérence {args.coherence})")
    print(f"{'#':>2}  {'ts (UTC)':<23}  {'montant':>10}  {'ville':<11} {'comm.':<5} tx_id")
    for i, r in enumerate(lignes, 1):
        print(f"{i:>2}  {r.ts.isoformat(sep=' ', timespec='milliseconds'):<23}  {r.montant:>10.2f}  "
              f"{r.ville:<11} {r.commercant_id:<5} {r.tx_id}")
    tri_ok = all(lignes[i].ts >= lignes[i + 1].ts for i in range(len(lignes) - 1))
    print(f"Ordre décroissant vérifié : {tri_ok}")


if __name__ == "__main__":
    main()
