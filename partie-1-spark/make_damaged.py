"""Fabrique un jour de logs abîmé (1 défaut par règle de rejet) : python3 make_damaged.py entrée.csv sortie.csv"""
import csv
import sys

rows = list(csv.reader(open(sys.argv[1], encoding="utf-8")))
head, data = rows[0], rows[1:41]  # 40 lignes valides au départ
ix = {c: i for i, c in enumerate(head)}


def bad(n, **chg):
    r = list(data[n])
    for k, v in chg.items():
        r[ix[k]] = v
    return r


damaged = [
    bad(0, event_id=""),                    # event_id_manquant
    bad(1, event_ts="pas-une-date"),        # event_ts_invalide
    bad(2, app_id=""),                      # app_id_manquant
    bad(3, app_id="app-fantome"),           # app_id_inconnu
    bad(4, severity="FATAL"),               # severity_invalide
    bad(9, severity=""),                    # severity_invalide (cellule vide)
    bad(5, status_code="999"),              # status_code_invalide
    bad(6, response_time_ms="-5"),          # response_time_invalide
    bad(7, event_date="2025-11-30"),        # date_differente_du_chemin
    list(data[8]),                          # doublon exact de la ligne 8 (event_id_en_double)
]
w = csv.writer(open(sys.argv[2], "w", encoding="utf-8", newline=""))
w.writerow(head)
w.writerows(data + damaged)
print(len(data + damaged), "lignes, 10 défauts, attendu 10 rejets sur", len(data + damaged))
