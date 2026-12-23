# Vélib' Streaming Pipeline

[![CI](https://github.com/mehdibouhamidi/Velib-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/mehdibouhamidi/Velib-streaming-pipeline/actions/workflows/ci.yml)

Pipeline de données **temps réel** sur la disponibilité des vélos Vélib' Métropole :
**API GBFS → Kafka → PostgreSQL → Grafana**, entièrement conteneurisé.

Une seule commande lance tout : `docker compose up -d`.

![Dashboard Grafana](docs/dashboard.png)

---

## Objectif

Suivre en continu l'état des ~1 500 stations Vélib' (vélos mécaniques et électriques
disponibles, bornettes libres) et le rendre exploitable :

- **historique complet** des changements d'état, rejouable ;
- **état courant** et KPI (stations vides / pleines, part de vélos électriques, taux de remplissage) ;
- **alertes** quand une station devient vide, pleine, hors service ou de nouveau disponible ;
- **dashboard** rafraîchi toutes les 30 secondes.

Le code est **générique GBFS** : ajouter une ville (Lyon, Toulouse…) se fait par configuration,
sans modifier le code.

## Source des données

| | |
|---|---|
| Fournisseur | Vélib' Métropole (Autolib' Vélib' Métropole) |
| Format | [GBFS](https://gbfs.org/) (General Bikeshare Feed Specification), JSON, mis à jour chaque minute |
| Point d'entrée | `https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json` |
| Licence | **Open Database License (ODbL)**, d'après les métadonnées des jeux de données Vélib' du portail [Paris Open Data](https://opendata.paris.fr/explore/dataset/velib-disponibilite-en-temps-reel/) |

L'ODbL impose de **citer la source** (« Données Vélib' Métropole, licence ODbL ») et de
partager sous la même licence une base de données dérivée qui serait rediffusée.

Le flux Vélib' s'écarte du standard sur plusieurs points, tous gérés par le parser :
`lastUpdatedOther` au lieu de `last_updated`, `station_id` numérique, types de vélos en liste de
dictionnaires (`[{"mechanical": 4}, {"ebike": 7}]`), doublons en camelCase.

## Architecture

```mermaid
flowchart LR
    API["API GBFS Vélib'<br/>gbfs.json<br/>station_information<br/>station_status"]

    subgraph Kafka["Kafka 4.1 — KRaft, 1 broker"]
        T1[["stations<br/>compacté"]]
        T2[["station_status<br/>rétention 7 j"]]
        T3[["dead_letter<br/>rétention 30 j"]]
    end

    P["Producer Python<br/>poll 60 s · détection<br/>des changements"]
    CS["Consumer group<br/>storage"]
    CA["Consumer group<br/>alerts"]

    subgraph PG["PostgreSQL 16"]
        DB1[("stations<br/>station_status_history<br/>station_status_current<br/>network_snapshots")]
        DB2[("station_alerts<br/>station_alert_state")]
    end

    G["Grafana<br/>rôle lecture seule"]

    API -- "HTTP + retry/backoff" --> P
    P -- "clé = ville:station" --> T1 & T2
    T1 & T2 --> CS
    T2 --> CA
    CS -- "messages invalides" --> T3
    CS -- "upsert / insert idempotents" --> DB1
    CA -- "transitions d'état" --> DB2
    DB1 & DB2 --> G
```

Ordre de démarrage garanti par les healthchecks : `kafka` → `kafka-init` (création des topics)
→ `producer`, et `postgres` (schéma appliqué automatiquement) → `consumer-storage`,
`consumer-alerts`, `grafana`.

## Démarrage rapide

Prérequis : Docker avec Docker Compose v2.

```bash
git clone https://github.com/mehdibouhamidi/Velib-streaming-pipeline.git
cd Velib-streaming-pipeline
cp .env.example .env          # puis changer les mots de passe
docker compose up -d --build  # ou : make up
```

| Service | Accès |
|---|---|
| Dashboard Grafana | http://localhost:3000 (consultation sans compte ; admin : voir `.env`) |
| PostgreSQL | `localhost:5432` (ou `make psql`) |
| Kafka | `localhost:9092` |

Les premières données apparaissent après environ 2 minutes (premier démarrage de Grafana compris).

```bash
docker compose ps                       # état et santé des 7 services
docker compose logs -f consumer-storage # logs JSON, un événement par ligne
make lag                                # lag des consumer groups
make test                               # tests (PostgreSQL de la stack, schéma temporaire)
```

## Structure du dépôt

```
├── producer/              # GBFS -> Kafka (Dockerfile, requirements.txt, velib_producer/)
├── consumer/              # Kafka -> PostgreSQL, une image pour les deux consumer groups
├── sql/                   # schéma, vues et rôle lecture seule (appliqués au 1er démarrage)
├── dashboard/             # provisioning Grafana : datasource + dashboard JSON
├── tests/                 # pytest + fixtures (extraits de vraies réponses Paris et Lyon)
├── .github/workflows/     # CI : lint, tests avec PostgreSQL, build des images
├── docker-compose.yml
├── .env.example           # configuration, sans secret réel
└── Makefile               # up, down, logs, test, lint, psql, migrate, lag…
```

## Modèle de données

| Objet | Rôle |
|---|---|
| `stations` | Référentiel (nom, position, capacité), upsert |
| `station_status_history` | Une ligne par **changement** d'état ; clé `(city, station_id, observed_at)` ; index BRIN sur le temps |
| `station_status_current` | Dernier état de chaque station, upsert gardé par la date |
| `station_alerts` / `station_alert_state` | Transitions détectées et état suivi par le consumer d'alertes |
| `network_snapshots` | KPI du réseau pré-calculés à chaque instantané (~1/min) |
| `v_station_live`, `v_network_now`, `v_network_hourly`, `v_station_saturation`, `v_recent_alerts` | Vues lues par le dashboard |
| `network_history(from, to, step)` | Reconstruit l'état du réseau à n'importe quel instant depuis l'historique |

## Choix techniques

### Kafka en mode KRaft
Kafka gère ses métadonnées avec son propre consensus (Raft) au lieu de ZooKeeper : un service
de moins à exploiter. ZooKeeper est supprimé depuis Kafka 4.0. Un seul nœud (broker + controller)
suffit pour la démo. En production, il faudrait 3 nœuds et un facteur de réplication de 3.
Deux listeners : `kafka:29092` pour les conteneurs, `localhost:9092` pour l'hôte.

### Clé de partition `ville:station_id`
Tous les messages d'une station vont dans la même partition : leur **ordre est garanti**, et
un seul consumer d'un groupe traite une station donnée. Le consumer d'alertes peut donc tenir
l'état d'une station sans verrou applicatif. Le préfixe ville évite les collisions d'identifiants
entre réseaux. Le topic `stations` est **compacté** : Kafka garde la dernière fiche de chaque
station, comme une table.

### Déduplication côté producer, par empreinte d'état
Le flux renvoie les 1 500 stations à chaque appel, alors que 150 à 400 seulement changent par
minute. Le producer ne publie que les stations dont l'état a changé, soit 75 à 90 % de
messages en moins.

**Constat sur les vraies données.** L'idée initiale était de dédupliquer sur `last_reported`.
Une mesure a montré que chez Vélib' ce champ est rafraîchi **par vagues** : en 61 secondes,
217 stations ont changé de nombre de vélos sans que `last_reported` bouge. Dédupliquer sur ce
champ aurait perdu environ 200 changements par minute. On compare donc une **empreinte (hash)
de l'état complet**, et l'heure de l'événement est `observed_at`, l'horodatage de l'instantané.

L'état de déduplication n'avance que lorsque Kafka **confirme la livraison** (`acks=all`,
producer idempotent) : un envoi raté est republié au cycle suivant, sans perte silencieuse.

### At-least-once + idempotence = effectivement une fois
Pour chaque lot : **transaction PostgreSQL → DLQ → commit des offsets**. Un crash entre deux
étapes fait relire le lot (at-least-once). Les écritures sont idempotentes : `ON CONFLICT DO
NOTHING` sur l'historique, et upserts gardés (`WHERE excluded.observed_at > current.observed_at`)
pour l'état courant. Un message relu ne crée donc ni doublon ni régression. Le résultat est
équivalent à un traitement « exactly-once », sans la complexité des transactions Kafka.

### Dead letter queue informative
Les messages invalides (JSON cassé, schéma non respecté, clé incohérente) sont validés par
Pydantic et envoyés dans `dead_letter` **sans modification**, avec des headers de diagnostic :
raison, détail de l'erreur, topic, partition et offset d'origine. Ils ne bloquent pas le flux,
restent analysables et peuvent être réinjectés après correction. Un message accepté par
Pydantic mais refusé par la base (« poison ») est isolé : le lot est rejoué message par message
et seul le fautif part en DLQ.

### Historique et état courant séparés
L'historique, en ajout seul, sert l'analyse et le rejeu. L'état courant, une petite table d'une
ligne par station, sert le dashboard sans chercher le dernier état parmi des millions de lignes.
C'est la dualité flux / table de Kafka appliquée à la base. Les KPI sont en plus **pré-calculés**
(`network_snapshots`) : la reconstruction d'une courbe sur 24 h depuis l'historique prenait
plusieurs secondes, contre quelques millisecondes en lisant les agrégats.

### Plusieurs consumer groups (fan-out)
`storage` et `alerts` lisent les mêmes messages indépendamment, chacun avec ses offsets : on
ajoute un usage sans toucher au producer, et l'arrêt de l'un n'affecte pas l'autre.

### Exploitation
- **Logs JSON structurés** (structlog), y compris ceux de httpx et librdkafka.
- **Reconnexion automatique** : attente de Kafka et des topics au démarrage, backoff
  exponentiel avec jitter vers l'API et vers PostgreSQL.
- **Healthchecks** sur les 6 services permanents. Pour le producer et les consumers, un fichier
  « battement de cœur » détecte un process bloqué, pas seulement un process mort.
- **Arrêt propre** sur SIGTERM : le lot en cours est terminé et le consumer quitte son groupe.
- **Moindre privilège** : images non-root, chaque service ne reçoit que ses variables, Grafana
  lit la base avec un rôle en lecture seule (`statement_timeout` de 15 s). Aucun secret dans le dépôt.

## Démonstrations de robustesse

> Sous Git Bash (Windows), préfixer les commandes `docker compose exec kafka ...` par
> `MSYS_NO_PATHCONV=1`.

**Panne de PostgreSQL : les messages attendent dans Kafka, puis le retard est rattrapé.**
```bash
docker compose stop postgres
docker compose logs -f consumer-storage   # batch_write_failed, attente 2 → 4 → 8 → 16 → 30 s
make lag                                  # le lag de velib-storage augmente
docker compose start postgres             # rattrapage, lag revenu à 0, aucune perte
```
Mesuré : 2 min 30 de panne, lag monté à 613 messages, rattrapé en 2 lots.

**Rejeu : relire tout l'historique Kafka ne crée aucun doublon.**
```bash
docker compose stop consumer-storage
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --group velib-storage --reset-offsets --to-earliest --all-topics --execute
docker compose start consumer-storage     # logs : history_inserted=0, history_duplicates=N
```
Mesuré : 11 846 messages relus, 0 ligne ajoutée.

**Fan-out : arrêter les alertes n'arrête pas le stockage.**
```bash
docker compose stop consumer-alerts       # consumer-storage continue d'écrire
make lag                                  # seul le lag de velib-alerts augmente
docker compose start consumer-alerts      # il reprend où il s'était arrêté
```

**DLQ : injecter des messages invalides.**
```bash
printf '%s\n' 'paris:test|{pas du json' \
  'paris:test|{"city":"paris","station_id":"test","observed_at":1800000000,"num_bikes_available":-3,"num_docks_available":1}' |
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 \
  --topic station_status --property parse.key=true --property key.separator='|'

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic dead_letter --from-beginning --property print.headers=true --timeout-ms 5000
```

## Tests et CI

`pytest` couvre (76 tests) :
- **parsing GBFS** sur des extraits de vraies réponses (Paris en GBFS 2, Lyon en GBFS 3) ;
- **détection des changements**, dont un changement sans que `last_reported` bouge ;
- **retry HTTP** avec un faux serveur (erreurs transitoires, 404, JSON invalide) ;
- **validation** des messages et raisons de rejet vers la DLQ ;
- **détection des alertes** (transitions, ordre chronologique, rejeu) ;
- **insertion idempotente** sur un vrai PostgreSQL : rejeu d'un lot, messages en retard,
  rollback d'un lot en échec.

Les tests PostgreSQL utilisent `TEST_DATABASE_URL` et un schéma temporaire supprimé à la fin.
Sans base disponible, ils sont ignorés.

La CI GitHub Actions s'exécute à chaque push : **ruff** (lint et formatage), **pytest avec un
PostgreSQL 16 de service**, validation du compose et **construction des images Docker**.

## Ajouter une ville

Le code ne dépend que du standard GBFS. Il gère les versions 1.x, 2.x et 3.0, les noms
multilingues, les dates RFC 3339 et les types de vélos via `vehicle_types.json`. Il suffit
de changer deux variables dans `.env` :

```bash
CITY=lyon
GBFS_URL=https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json
```

Ces URL sont tirées du [catalogue MobilityData](https://github.com/MobilityData/gbfs/blob/master/systems.csv).
Pour plusieurs villes en parallèle, il suffit de lancer un producer par ville : la clé
`ville:station` et la liste « Ville » du dashboard sont déjà prévues pour ça.

## Limites connues

- L'état de déduplication du producer est en mémoire : un redémarrage republie un instantané
  complet (sans effet en base, grâce à l'idempotence).
- Pas d'alerte au premier message d'une station : on ne sait pas depuis quand elle est dans cet
  état. Pas d'anti-rebond : une station qui oscille entre 0 et 1 vélo génère plusieurs alertes.
- Un rejeu renvoie les messages invalides dans la DLQ (at-least-once).
- Cas réels observés et gérés :
  - le flux a publié pendant une minute les totaux **sans le détail mécanique / électrique** ;
    le KPI est alors vide plutôt que faux ;
  - des réponses **plus anciennes que la précédente** arrivent parfois (plusieurs serveurs
    derrière la même URL) ; elles sont ignorées ;
  - une vingtaine de stations n'envoient plus de signal depuis des jours (stations « fantômes ») ;
    elles sont exclues des KPI.

## Pistes d'amélioration

- **Multi-ville** : un producer par ville et un consumer group partagé, déjà possible avec le
  code actuel.
- **Schema Registry + Avro (ou Protobuf)** : contrat de schéma vérifié dès la production,
  évolution compatible, messages plus compacts.
- **Spark Structured Streaming ou Flink** : agrégations fenêtrées (taux de rotation, prévision
  de saturation) à plus grande échelle.
- **Monitoring Prometheus** : métriques du lag, du débit et des erreurs, alerting sur la
  fraîcheur des données.
- **Topics `raw` → `clean`** : conserver le JSON brut du fournisseur et normaliser dans un
  service séparé, pour pouvoir relancer la normalisation après la correction d'un bug.
- **Partitionnement temporel de l'historique** (ou TimescaleDB) pour la rétention et les
  agrégats continus.
- **Kafka à 3 nœuds** et réplication pour la haute disponibilité.

## Licence des données

Données Vélib' Métropole, publiées sous licence
[ODbL](https://opendatacommons.org/licenses/odbl/).
