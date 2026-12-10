# Les accès rapides de l'énoncé, avec des clés réelles de l'exécution du 2026-11-11
# 1. incident par identifiant (RowKey exacte)
get 'incidents', 'incident#2025-12-01#risk-engine-2025-12-01-07'
# 2. dernier statut connu d'une application, puis son historique (3 versions, une par jour)
get 'app_status', 'payment-api'
get 'app_status', 'payment-api', {COLUMN => 'state:error_rate', VERSIONS => 3}
# 3. événements récents d'une application : scan borné par préfixe, le plus récent en premier
scan 'recent_events', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 3}
# 4. requête par request_id, puis lecture de la ligne pointée dans recent_events
get 'request_index', 'req-20260222-00000002'
get 'recent_events', 'risk-engine#8228271410999#1ab96af9-2f14-49b2-897e-daaf48def6dd'
exit
