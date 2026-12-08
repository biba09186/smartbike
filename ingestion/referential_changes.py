"""Modifications de DÉMONSTRATION dans la base, pour voir le CDC (Debezium) et l'historique SCD2.

  capacity <short_name> <nouvelle_capacite> : change la capacité d'une station (ex. travaux)
  rename   <short_name> <nouveau_nom>       : renomme une station
  close-ticket <ticket_id>                  : ferme un ticket de maintenance
  show     <short_name>                     : affiche la station telle qu'elle est dans la base

docker compose run --rm trips-tools /app/ingestion/referential_changes.py capacity 6140.05 40
"""
import sys

from seed_referential import connect


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    action, target, *rest = sys.argv[1:]
    with connect() as conn, conn.cursor() as cur:
        if action == "capacity":
            cur.execute("UPDATE referentiel.stations SET capacity = %s WHERE short_name = %s",
                        (int(rest[0]), target))
        elif action == "rename":
            cur.execute("UPDATE referentiel.stations SET name = %s WHERE short_name = %s",
                        (" ".join(rest), target))
        elif action == "close-ticket":
            cur.execute("UPDATE referentiel.maintenance_tickets SET status = 'ferme', closed_at = now() "
                        "WHERE ticket_id = %s", (int(target),))
        elif action != "show":
            sys.exit(f"Action inconnue : {action}")
        if action != "show":
            print(f"{cur.rowcount} ligne(s) modifiée(s)", flush=True)
        conn.commit()
        if action != "close-ticket":
            cur.execute("SELECT short_name, name, capacity, updated_at FROM referentiel.stations "
                        "WHERE short_name = %s", (target,))
            for r in cur.fetchall():
                print(f"Base : station {r[0]} | {r[1]} | capacité {r[2]} | modifiée le {r[3]:%Y-%m-%d %H:%M:%S}")


if __name__ == "__main__":
    main()
