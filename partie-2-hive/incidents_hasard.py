"""Nombre d'incidents attendu si chaque requête échouait indépendamment, au taux moyen de son application.

Usage : python3 incidents_hasard.py <dossier datalake>   (bibliothèque standard seulement)
"""

import csv, glob, math, sys
from collections import defaultdict

cells = defaultdict(lambda: [0, 0])  # (application, jour, heure) -> [requêtes, erreurs 5xx]
apps = defaultdict(lambda: [0, 0])  # application -> [requêtes, erreurs 5xx]
for path in glob.glob(f"{sys.argv[1]}/raw/application_logs/*/*/*/*.csv"):
	with open(path, encoding="utf-8", newline="") as f:
		for row in csv.DictReader(f):
			error = int(row["status_code"]) >= 500
			for total in (cells[row["app_id"], row["event_date"], int(row["event_hour"])], apps[row["app_id"]]):
				total[0] += 1
				total[1] += error
assert cells, "aucun CSV trouvé, vérifier le dossier"


def chance(n, p):
	"""Probabilité binomiale d'au moins 5 erreurs et au moins 20% d'erreurs sur n requêtes."""
	first = max(5, math.ceil(0.2 * n - 1e-9))
	return sum(math.comb(n, k) * p**k * (1 - p) ** (n - k) for k in range(first, n + 1))


by_app = defaultdict(lambda: [0, 0.0])  # clé -> [observés, attendus]
by_hour = defaultdict(lambda: [0, 0.0])
for (app, _, hour), (n, errors) in cells.items():
	observed = errors >= 5 and errors / n >= 0.2
	expected = chance(n, apps[app][1] / apps[app][0])
	for total in (by_app[app], by_hour[hour]):
		total[0] += observed
		total[1] += expected

print(f"cellules {len(cells)}")
print(f"total : observés {sum(v[0] for v in by_app.values())}, attendus {sum(v[1] for v in by_app.values()):.1f}")
for title, table in (("application", by_app), ("heure", by_hour)):
	print(f"\n{title} : observés, attendus")
	for key, (observed, expected) in sorted(table.items()):
		print(f"{key} : {observed}, {expected:.1f}")
