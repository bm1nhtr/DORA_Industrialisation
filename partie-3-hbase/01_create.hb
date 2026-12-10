# Création idempotente des 4 tables (familles sobres, versions seulement là où elles servent)
# Un begin/rescue par table : drop échoue proprement si la table n'existe pas encore
%w[incidents app_status recent_events request_index].each do |t|
  begin
    disable t
    drop t
  rescue
    puts "#{t} absente, création directe"
  end
end
create 'incidents', {NAME => 'identity'}, {NAME => 'state'}, {NAME => 'links'}
create 'app_status', {NAME => 'state', VERSIONS => 5}, {NAME => 'audit'}
create 'recent_events', {NAME => 'event'}, {NAME => 'links'}
create 'request_index', {NAME => 'links'}
list
exit
