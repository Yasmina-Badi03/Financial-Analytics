# Financial Analytics — Contrats de données

## Chemins HDFS par contexte

Les chemins des couches Medallion illustrent le scénario final sous `/datalake/final`. Pour un autre contexte, remplacer ce préfixe par `/datalake/pilots/<identifiant>`, `/datalake/development` ou `/datalake/demo`. Chaque contexte regroupe ses couches et ses checkpoints. Bronze place les checkpoints dans `checkpoints/bronze/market_data` et `checkpoints/bronze/financial_news` sous la racine choisie. Le corpus, les artefacts ML et les modèles utilisent des répertoires communs aux contextes sous `/datalake/ml/` et `/datalake/models/`.

Pour Silver, utiliser la même racine HDFS explicite pour Market et News. Les prédictions, agrégations et jointures utilisent les tables du même contexte. Le pilote est validé jusqu’à Silver. Development est validé de la collecte à Kibana. Final et Demo restent à valider. [Contextes Silver](silver_setup.md#contextes-dexécution)

## Convention commune aux messages Kafka et à Bronze

Le pipeline historique utilise les CSV locaux de prix FNSPID et le fichier distant `All_external.csv` de FNSPID. L’enveloppe JSON UTF‑8 contient `symbol`, `source`, `ingestion_timestamp` en UTC et `raw_payload` de type objet JSON. Le symbole standardisé sert de clé Kafka.

- **Prix locaux** : `source_file` indique le nom du CSV et `source_line` la première ligne physique de l’enregistrement, en comptant l’en-tête.
- **Actualités distantes** : l’enveloppe cible associe `source_file`, une référence publique `source_uri`, une révision `source_revision` et un rang d’enregistrement `source_record` stable avant filtrage, numéroté à partir de 1 hors en-tête. Conserver `source_line` lorsqu’il est disponible. Vérifier au pilote la disponibilité d’une révision fixe et l’identification du même enregistrement lors d’un rejeu.
- **Cellules CSV** : conserver intégralement les noms et valeurs sources dans `raw_payload`, dont les chaînes vides, les champs multilignes et les variantes de résumé. Une cellule finale absente reste absente.
- **Bronze** : Spark Structured Streaming écrit en Parquet dans HDFS. Conserver la valeur Kafka originale, la clé, le topic, la partition, l’offset, l’horodatage Kafka et la provenance. Exposer `raw_payload` intégralement sous forme de texte JSON. Si le décodage échoue, conserver la valeur originale et comptabiliser l’échec. Prévoir des checkpoints HDFS distincts par flux et séparer le pilote du parcours complet.
- **Silver** : convertir les types, sélectionner les colonnes métier, traiter les valeurs manquantes, contrôler et dédupliquer. Un prix, une date ou un volume inutilisable reste conservé pendant l’ingestion. L’analyse approfondie se fait avec Spark SQL sur les données ingérées.
- **Erreurs techniques** : journaliser et comptabiliser les erreurs de lecture, de structure CSV, de clé, de sérialisation et de livraison, avec une référence à l’origine lorsque possible. Le sérialiseur actuel refuse les nombres JSON non finis et préserve les chaînes sources comme `"NaN"`. Il signale les messages dépassant 900 000 octets (clé et valeur UTF‑8), sans tronquer les données. Contrôler les limites effectives, les confirmations Kafka et la reprise pendant le pilote.

## 1. Contrat des données boursières (Market Data)

### 1.1. Source de données

FNSPID fournit les prix journaliers historiques. Le producer lit progressivement les CSV présents dans `datasets/stock_price/full_history/`. La lecture par nom de colonne prend en charge les deux ordres d’en-tête observés.

### 1.2. Configuration Kafka

- **Topic :** `market-data`
- **Format des messages :** objet JSON UTF‑8. La clé Kafka est la valeur standardisée du champ `symbol`, encodée en UTF‑8.
- **Clé du message :** symbole boursier
- **Granularité des données :** journalière
- **Mode d'ingestion :** rejeu borné ou complet des observations historiques.

### 1.3. Schéma standardisé de la couche Silver

| Champ | Type Spark | Nullable | Description |
|---|---|---|---|
| symbol | StringType | Non | Symbole boursier |
| date | DateType | Non | Date de la séance boursière |
| open | DoubleType | Non | Prix d'ouverture |
| high | DoubleType | Non | Prix maximal de la journée |
| low | DoubleType | Non | Prix minimal de la journée |
| close | DoubleType | Non | Prix de clôture |
| volume | LongType | Non | Volume journalier des transactions |
| adjusted_close | DoubleType | Oui | Prix de clôture ajusté |
| source | StringType | Non | Fournisseur des données |
| ingestion_timestamp | TimestampType | Non | Date et heure d'ingestion en UTC |

**Clé métier :** `(symbol, date)`

### 1.4. Correspondance entre FNSPID et Silver

| Champ standardisé | Origine |
|---|---|
| symbol | Nom du fichier CSV |
| date | `raw_payload.date` |
| open | `raw_payload.open` |
| high | `raw_payload.high` |
| low | `raw_payload.low` |
| close | `raw_payload.close` |
| volume | `raw_payload.volume` |
| adjusted_close | `raw_payload["adj close"]` |
| source | Enveloppe Kafka, `fnspid` |
| ingestion_timestamp | Métadonnée UTC ajoutée par le producer |

### 1.5. Exemple de message Kafka

Exemple d'une observation historique FNSPID. Les cellules sont transportées sous forme de chaînes et `adj close` garde son nom source.

```json
{
  "symbol": "AAPL",
  "source": "fnspid",
  "source_file": "AAPL.csv",
  "source_line": 2,
  "ingestion_timestamp": "2026-12-11T10:00:00.000Z",
  "raw_payload": {
    "date": "2023-12-28",
    "open": "194.13999938964844",
    "high": "194.6600036621093",
    "low": "193.1699981689453",
    "close": "193.5800018310547",
    "adj close": "193.5800018310547",
    "volume": "34014500"
  }
}
```

Avec une sélection par période, le producer compare les dates ISO valides à des bornes inclusives. Une date absente, vide ou invalide ne permet pas de conclure que l’observation est hors période. Elle est donc conservée et comptée séparément dans le bilan. La date d’origine reste dans `raw_payload`.

### 1.6. Règles de qualité des données dans Silver

- Vérifier que les symboles boursiers sont non vides et standardisés.
- Vérifier la validité des dates.
- Vérifier que les prix OHLC sont numériques, finis et strictement positifs.
- Vérifier que `high` est supérieur ou égal à `open`, `close` et `low`.
- Vérifier que `low` est inférieur ou égal à `open`, `close` et `high`.
- Vérifier que le volume est un entier positif ou nul.
- Identifier les observations ayant un volume nul sans les supprimer automatiquement.
- Autoriser les valeurs nulles pour `adjusted_close` lorsque cette information est indisponible.
- Convertir les clôtures ajustées invalides à `null` et les comptabiliser. Isoler les prix hors séance NYSE sous le motif `outside_nyse_session` pour le lot de développement.
- Identifier les doublons à partir de la clé métier `(symbol, date)`.
- Entre lignes valides de même clé, retenir celle dont l’horodatage d’ingestion producteur est le plus récent. Départager les égalités par l’horodatage Kafka, la partition et l’offset décroissants. Signaler les contradictions de valeurs OHLCV ou de clôture ajustée après conversion.
- Isoler et comptabiliser les enregistrements invalides.
- Prendre en considération les conventions d'ajustement des prix et les divisions d'actions (stock splits) avant de calculer les rendements boursiers.

### 1.7. Architecture Medallion

| Couche | Responsabilité | Chemin HDFS |
|---|---|---|
| Bronze | Conservation des données reçues et des informations relatives à leur provenance | /datalake/final/bronze/market_data |
| Silver | Nettoyage, validation, standardisation et déduplication | /datalake/final/silver/market_data |
| Gold | Enrichissement des données boursières par les indicateurs de sentiment financier | /datalake/final/gold/financial_analytics |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement Silver :** partitionnement par année et par mois, à partir de la date de la séance boursière.

Ce partitionnement vise à limiter la multiplication des petits fichiers Parquet tout en permettant des requêtes filtrées par date.

Les rejets Parquet conservent leur provenance Bronze, leur type et leur motif sous `silver/rejected/market_data`. Le bilan JSON est écrit sous `silver/_quality/market_data`. Ces chemins sont relatifs au contexte. Silver News utilise les prix Silver du même contexte pour ses mesures de couverture. [Exécution et reprise Silver](silver_setup.md)

### 1.8. Indicateurs de qualité des données

Le pipeline de traitement de la couche Silver devra calculer les indicateurs suivants :

- Nombre total d'enregistrements reçus.
- Nombre d'enregistrements valides.
- Nombre d'enregistrements rejetés.
- Nombre de valeurs obligatoires manquantes.
- Nombre de dates invalides.
- Nombre de doublons.
- Nombre d'observations OHLC incohérentes.
- Nombre d'observations ayant un volume négatif.
- Nombre d'observations ayant un volume nul.
- Nombre de prix de clôture ajustés manquants.
- Nombre de symboles boursiers distincts.
- Couverture temporelle des données.
- Nombre de séances NYSE manquantes entre les bornes observées de chaque symbole.

Ces indicateurs devront être calculés sur l'ensemble des données réellement ingérées, et non uniquement sur les échantillons utilisés pendant l'analyse exploratoire.

### 1.9. Limites et points de vigilance

- La couverture dépend des CSV locaux et peut présenter des interruptions.
- Le pilote utilisera un filtre explicite. Sans filtre de symboles, Market couvre tous les CSV disponibles.
- Prendre en compte les opérations sur titres et les conventions d’ajustement avant de calculer les rendements.
- Mesurer la couverture commune avec les actualités effectivement ingérées.

## 2. Contrat des actualités financières (Financial News)

### 2.1. Source de données

FNSPID — `All_external.csv` est l’unique source d’actualités. Le producer cible lit progressivement le fichier distant via HTTPS depuis Hugging Face, avec une mémoire bornée et sans enregistrer de copie intégrale sur le disque. Le notebook a démontré la faisabilité sur des préfixes bornés. Le producer distant et sa reprise restent à valider.

Le symbole provient de `Stock_symbol`. Une clé inutilisable est une erreur technique à signaler avec sa provenance. Avec un filtre temporel, conserver et comptabiliser séparément les dates absentes ou illisibles. Conserver le titre, la date, les métadonnées et toutes les autres cellules dans `raw_payload`.

### 2.2. Configuration Kafka

- **Topic :** `financial-news`
- **Format des messages :** objet JSON UTF‑8. La clé Kafka est la valeur standardisée du champ `symbol`, encodée en UTF‑8.
- **Clé du message :** symbole boursier
- **Rythme :** rejeu historique selon le débit et le périmètre retenus.
- **Mode d'ingestion :** rejeu borné ou complet des observations historiques.

### 2.3. Schéma standardisé de la couche Silver

| Champ | Type Spark | Nullable | Description |
|---|---|---|---|
| symbol | StringType | Non | Symbole boursier associé |
| published_at | TimestampType | Oui | Date et heure de publication en UTC, si connues |
| publication_date | DateType | Non | Date locale de publication |
| trading_date | DateType | Oui | Date de la séance boursière associée |
| title | StringType | Non | Titre de l'actualité |
| url | StringType | Oui | URL de l'article |
| publisher | StringType | Oui | Éditeur de l'actualité |
| article | StringType | Oui | Contenu intégral de l'article |
| summary | StringType | Oui | Résumé de l'article |
| source | StringType | Non | Fournisseur des données |
| ingestion_timestamp | TimestampType | Non | Date et heure d'ingestion en UTC |

**Clé de déduplication principale :** `(symbol, url)` lorsque l'URL est disponible.

En l'absence d'URL, une clé alternative basée sur le symbole, le titre normalisé et la date de publication sera utilisée.

Les deux formes de clé sont distinguées dans une structure typée. La normalisation utilisée pour la clé de repli applique une mise en minuscules et supprime les espaces aux extrémités. Le titre Silver garde sa casse. Les gagnants suivent le même ordre de provenance que Market. Les contradictions comparent notamment les dates, les horodatages et la position des champs facultatifs.

### 2.4. Correspondance entre External et Silver

| Champ standardisé | Origine |
|---|---|
| symbol | `raw_payload.Stock_symbol` et clé Kafka |
| published_at | `raw_payload.Date` lorsque l’heure est connue |
| publication_date | Dérivée de `raw_payload.Date` |
| trading_date | Calculé dans Silver selon le calendrier boursier |
| title | `raw_payload.Article_title` |
| url | `raw_payload.Url` |
| publisher | `raw_payload.Publisher` |
| article | `raw_payload.Article` si renseigné |
| summary | Première valeur non vide parmi `Lsa_summary`, `Luhn_summary`, `Textrank_summary` et `Lexrank_summary`, dans cet ordre |
| source | Enveloppe Kafka, `fnspid_external` |
| ingestion_timestamp | Métadonnée UTC ajoutée par le producer |

Silver établit la projection métier. Le titre constitue l’entrée du modèle. Bronze conserve également toutes les variantes de résumé.

### 2.5. Exemple de message Kafka

Exemple de l’enveloppe cible. La révision et les données sont fictives.

```json
{
  "symbol": "AAPL",
  "source": "fnspid_external",
  "source_file": "All_external.csv",
  "source_uri": "https://huggingface.co/datasets/Zihan1004/FNSPID",
  "source_revision": "revision-exemple",
  "source_record": 1,
  "source_line": 2,
  "ingestion_timestamp": "2026-12-11T10:00:00.000Z",
  "raw_payload": {
    "Date": "2023-12-28 14:30:00 UTC",
    "Article_title": "Apple releases its quarterly results",
    "Stock_symbol": "AAPL",
    "Url": "https://example.com/apple-results",
    "Publisher": "Example Financial News",
    "Author": "",
    "Article": "",
    "Lsa_summary": "",
    "Luhn_summary": "",
    "Textrank_summary": "",
    "Lexrank_summary": ""
  }
}
```

Silver convertit les horodatages et calcule `publication_date` et `trading_date`.

### 2.6. Règles de qualité des données dans Silver

- Vérifier que les symboles boursiers sont non vides et standardisés.
- Vérifier que les titres sont présents et non vides.
- Vérifier la validité des dates de publication.
- Interpréter le champ `Date`, y compris son suffixe `UTC`, lorsque l’heure est connue.
- Harmoniser les fuseaux horaires.
- Ne pas inventer une heure de publication lorsqu'elle est indisponible.
- Supprimer les espaces inutiles dans les champs textuels.
- Identifier et supprimer les doublons selon les clés de déduplication définies.
- Supprimer les colonnes techniques inutiles, notamment les index CSV.
- Conserver les valeurs nulles des champs facultatifs.
- Préserver le contenu original des articles dans Bronze.
- Isoler et comptabiliser les enregistrements invalides.
- Identifier les symboles ne disposant pas de données boursières correspondantes, sans les supprimer automatiquement.

### 2.7. Alignement avec les séances boursières

Pour le périmètre des marchés américains, le fuseau horaire de référence sera `America/New_York`.

Les règles d’alignement Silver sont les suivantes :

- Pour une heure fiable, conserver l’instant en UTC et calculer `publication_date` dans `America/New_York`. Une publication antérieure à l’ouverture ou pendant la séance est associée à cette séance, clôture incluse.
- Une actualité publiée après la clôture est associée à la prochaine séance.
- Une actualité publiée pendant un week-end ou un jour férié est associée à la prochaine séance ouverte.
- Pour une date seule ou un minuit conventionnel FNSPID External, conserver la date civile source et `published_at = null`. Associer la première séance ouverte à partir de cette date.
- Une heure inutilisable ou dépourvue de fuseau explicite hors convention est isolée avec le motif `invalid_publication_time`.
- Les jours fériés et les séances exceptionnelles doivent être pris en compte à partir d'un calendrier boursier adapté.
- Les actualités sans séance identifiable doivent être conservées et comptabilisées.

La date de publication originale doit toujours être conservée.

### 2.8. Préparation pour l'analyse de sentiment

Le champ `title` constituera l'entrée principale des modèles de classification du sentiment.

Ce choix repose sur les observations suivantes :

- Les titres sont présents dans l’export External.
- Le contenu intégral des articles n'est pas systématiquement disponible.
- Financial PhraseBank contient principalement des textes financiers courts.

Les articles et les résumés pourront être exploités ultérieurement pour des expérimentations complémentaires.

Les transformations textuelles devront préserver les négations et les informations financières significatives.

### 2.9. Architecture Medallion

| Couche | Responsabilité | Chemin HDFS |
|---|---|---|
| Bronze | Conservation des actualités reçues et des informations originales | /datalake/final/bronze/financial_news |
| Silver | Nettoyage, standardisation, déduplication et alignement temporel | /datalake/final/silver/financial_news |
| Gold | Agrégation des sentiments et enrichissement des données boursières | /datalake/final/gold/financial_analytics |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement Silver :** année et mois dérivés de la date de publication.

Silver Market doit être publié avant Silver News dans le même contexte. Les rejets Parquet sont écrits sous `silver/rejected/financial_news` et le bilan JSON sous `silver/_quality/financial_news`. Les actualités valides sans correspondance avec Market restent dans Silver. [Exécution et reprise Silver](silver_setup.md)

### 2.10. Indicateurs de qualité des données

Le pipeline devra calculer les indicateurs suivants :

- Nombre total d'actualités ingérées.
- Nombre d'actualités valides et rejetées.
- Nombre de titres manquants.
- Nombre de symboles manquants.
- Nombre de dates invalides.
- Nombre d’heures de publication invalides ou indéterminées.
- Nombre de doublons.
- Taux de valeurs manquantes par champ.
- Nombre d'actualités par source.
- Nombre de symboles distincts.
- Couverture temporelle des actualités.
- Nombre d'actualités publiées hors séance.
- Nombre d'actualités sans séance boursière identifiable.
- Taux de correspondance entre les actualités et les données boursières.

Ces indicateurs seront calculés sur les données réellement ingérées et traitées.

### 2.11. Limites et points de vigilance

- Les mesures sur les premières lignes d’External décrivent un préfixe. Recalculer la couverture sur les actualités réellement ingérées.
- Mesurer la disponibilité du corps et des résumés dans Bronze ou Silver.
- Suivre les interruptions réseau, les reprises, les dates sans heure fiable et les séances sans prix correspondant.
- Évaluer le modèle Financial PhraseBank sur les titres d’External. Une association entre sentiment et variation boursière ne démontre pas une causalité.

## 3. Contrat des données d'entraînement du sentiment (Sentiment Training)

### 3.1. Source de données

Le dataset Financial PhraseBank contient des phrases financières annotées selon trois classes de sentiment :

- `positive` : impact financier potentiellement favorable.
- `neutral` : absence d'impact financier significatif identifiable.
- `negative` : impact financier potentiellement défavorable.

L'annotation repose sur le point de vue d'un investisseur.

Les fichiers exploités sont :

- `all-data.csv`
- `Sentences_50Agree.txt`
- `Sentences_66Agree.txt`
- `Sentences_75Agree.txt`
- `Sentences_AllAgree.txt`

### 3.2. Stratégie d'enrichissement

Les fichiers de consensus constituent des sous-ensembles du corpus initial et ne doivent pas être concaténés comme des observations indépendantes.

La préparation enrichit chaque observation du dataset principal avec le niveau de consensus le plus élevé identifié parmi les fichiers d'annotation.

| Niveau de consensus | agreement_level | sample_weight |
|---|---|---|
| Plus de 50 % | 50 | 0.50 |
| Plus de 66 % | 66 | 0.66 |
| Plus de 75 % | 75 | 0.75 |
| 100 % | 100 | 1.00 |

Ce coefficient pondère l’observation selon le seuil du sous-ensemble de consensus le plus élevé auquel elle appartient.

### 3.3. Schéma standardisé

| Champ | Type Spark | Nullable | Description |
|---|---|---|---|
| text | StringType | Non | Phrase financière originale |
| sentiment | StringType | Non | Classe de sentiment annotée |
| agreement_level | IntegerType | Non | Niveau maximal de consensus identifié |
| sample_weight | DoubleType | Non | Coefficient de pondération de l'observation |

**Clé métier :** texte normalisé après résolution des conflits d'annotation.

### 3.4. Exemple d'enregistrement

Exemple illustratif :

```json
{
  "text": "The company reported an increase in operating profit.",
  "sentiment": "positive",
  "agreement_level": 100,
  "sample_weight": 1.0
}
```

### 3.5. Règles de préparation et de qualité

- Charger le fichier principal en tenant compte de son encodage.
- Lire les fichiers de consensus en utilisant le séparateur `@`.
- Conserver le texte original des observations.
- Normaliser temporairement les textes pour faciliter leur rapprochement.
- Vérifier les différences d'encodage entre les fichiers.
- Vérifier les éventuelles collisions générées par la normalisation.
- Effectuer le rapprochement à partir du texte normalisé et de son annotation.
- Attribuer à chaque observation le niveau de consensus maximal identifié.
- Calculer le poids associé au niveau de consensus.
- Supprimer les doublons exacts.
- Identifier les textes associés à plusieurs classes de sentiment.
- Privilégier l'annotation présentant le niveau de consensus le plus élevé en cas de conflit.
- Isoler les conflits non résolus lorsque plusieurs annotations présentent le même niveau de consensus.
- Vérifier l'absence de textes vides et de valeurs obligatoires manquantes.
- Vérifier que les classes appartiennent à l'ensemble des trois sentiments autorisés.

### 3.6. Résultats de référence obtenus pendant l'EDA

| Indicateur | Valeur |
|---|---:|
| Nombre initial d'observations | 4 846 |
| Doublons exacts supprimés | 6 |
| Annotations conflictuelles écartées | 2 |
| Nombre final d'observations | 4 838 |
| Valeurs manquantes finales | 0 |
| Conflits d'annotation restants | 0 |

**Distribution des classes après nettoyage :**

| Sentiment | Nombre d'observations |
|---|---:|
| neutral | 2 871 |
| positive | 1 363 |
| negative | 604 |
| Total | 4 838 |

**Distribution des niveaux de consensus après nettoyage :**

| Niveau | Nombre d'observations |
|---|---:|
| 50 | 627 |
| 66 | 763 |
| 75 | 1 189 |
| 100 | 2 259 |
| Total | 4 838 |

Le pipeline de préparation a reproduit ces valeurs. Le notebook Zeppelin a confirmé les dimensions, les distributions et les contrôles du corpus relu depuis HDFS. [Vérifications du corpus](../report/journal_realisation.md#préparation-du-corpus-financial-phrasebank)

### 3.7. Préparation pour Spark ML

Le pipeline classique retenu applique une tokenisation, un filtre de mots fréquents qui conserve les négations, des unigrammes et des n-grammes, puis une représentation TF. L’approche FinBERT calcule un vecteur contextuel de 768 dimensions avec le checkpoint préentraîné gelé. Les deux approches encodent les classes de sentiment en `0` pour `negative`, `1` pour `neutral` et `2` pour `positive`.

Ajuster les transformations apprises et les classificateurs sur Train. Réserver `agreement_level` et `sample_weight` aux expériences de pondération à l’entraînement. Le modèle FinBERT retenu utilise des poids uniformes. [Transformations et expériences](sentiment_modeling.md)

### 3.8. Stratégie expérimentale

L’approche classique a comparé Logistic Regression, Naive Bayes et Random Forest. La première série a utilisé quatre stratégies de pondération.

| Expérience | Stratégie |
|---|---|
| E1 | Entraînement sans pondération |
| E2 | Pondération par niveau de consensus |
| E3 | Pondération par classe de sentiment |
| E4 | Combinaison des poids de consensus et des poids de classe |

L’approche FinBERT a comparé cinq configurations Spark ML sur les mêmes affectations, avec des variantes LR et Random Forest. [Configurations et sélection](sentiment_modeling.md)

### 3.9. Protocole d'évaluation

La répartition déterministe et stratifiée a produit 3 385 observations Train, 726 Validation et 727 Test, sans texte commun entre les ensembles. Les deux approches relisent les mêmes affectations. Les poids de classe utilisent uniquement les données de Train.

Le macro-F1 de Validation guide la sélection, avec l’accuracy comme critère secondaire. L’évaluation de Test rapporte l’accuracy, les métriques par classe, leurs moyennes macro et les matrices de confusion. [Résultats de Test](sentiment_modeling.md#résultats-de-test)

### 3.10. Stockage et reproductibilité

| Élément | Emplacement |
|---|---|
| Données originales | datasets/sentiment_training/ |
| Script de préparation | `src/ml/prepare_sentiment_training.py` |
| Parquet préparé localement | `datasets/prepared/sentiment_training.parquet` |
| Corpus d’entraînement dans HDFS | `/datalake/ml/sentiment_training/sentiment_training.parquet` |
| Affectations Train, Validation et Test (CSV) | `/datalake/ml/contextual_split/` |
| Checkpoint FinBERT préentraîné | `/datalake/ml/pretrained_cache/` |
| Embeddings de PhraseBank (Parquet) | `/datalake/ml/finbert_embeddings_v1/` |
| Pipeline de référence `FINAL_T9` | `/datalake/models/sentiment_classifier/` |
| Pipeline retenu FinBERT + Spark ML | `/datalake/models/finbert_sparkml_v1/` |
| Exports Zeppelin avec sorties | `notebooks/zeppelin/` |

**Format du dataset préparé :** Apache Parquet.

**Format du modèle :** Spark ML PipelineModel.

La préparation du corpus s’exécute en batch, indépendamment de l’ingestion Kafka des actualités et des données boursières.

Les données originales ne devront pas être modifiées.

### 3.11. Limites et points de vigilance

- Les coefficients de consensus constituent une hypothèse expérimentale.
- Une annotation présentant un consensus élevé n'est pas nécessairement toujours correcte.
- Le rapprochement des textes présentant des différences d'encodage doit être vérifié.
- Le déséquilibre des classes peut favoriser la classe majoritaire.
- L’intérêt de la pondération dépend du modèle et de la représentation. La meilleure configuration FinBERT observée utilise des poids uniformes.
- Le Test est issu de Financial PhraseBank. Vérifier le transfert sur des titres FNSPID annotés avant d’interpréter les agrégats Gold.

## 4. Contrat des prédictions du sentiment (Sentiment Prediction)

### 4.1. Sources de données

- Actualités financières nettoyées et standardisées dans la couche Silver.
- Pipeline FinBERT + Spark ML `LR_unweighted` entraîné, évalué et rechargé dans Zeppelin.

### 4.2. Mode de traitement

Le traitement charge le pipeline complet et fournit le champ Silver `title` dans sa colonne d’entrée `text`. Le pipeline produit le vecteur FinBERT et applique le classificateur sauvegardé. `model_version` vaut `finbert_sparkml_v1`. `prediction_timestamp` représente le début du lot en UTC. [Procédure de prédiction](sentiment_prediction.md)

### 4.3. Schéma standardisé

| Champ | Type Spark | Nullable | Description |
|---|---|---|---|
| news_id | StringType | Non | Identifiant unique de l'actualité |
| symbol | StringType | Non | Symbole boursier associé |
| published_at | TimestampType | Oui | Date et heure de publication en UTC |
| publication_date | DateType | Non | Date locale de publication |
| trading_date | DateType | Oui | Date de la séance boursière associée |
| title | StringType | Non | Titre de l'actualité |
| url | StringType | Oui | URL de l'article |
| source | StringType | Non | Fournisseur des données |
| predicted_sentiment | StringType | Non | Classe de sentiment prédite |
| sentiment_score | IntegerType | Non | Score numérique du sentiment |
| confidence | DoubleType | Non | Probabilité non calibrée renvoyée pour la classe prédite |
| model_version | StringType | Non | Version du modèle utilisé |
| prediction_timestamp | TimestampType | Non | Date et heure de prédiction en UTC |

**Clé métier :** `(news_id, model_version)`

Calculer `news_id` avec SHA-256 sur le JSON UTF-8 de la clé Silver § 2.3. La structure contient, dans cet ordre, `symbol`, `kind`, `url`, `title` et `publication_date`. Pour une URL présente, `kind` vaut `url` et les deux derniers champs valent `null`. Pour une URL absente, `kind` vaut `title_date`, `url` vaut `null`, `title` vaut `lower(trim(title))` et `publication_date` est formatée en `yyyy-MM-dd`. Le JSON conserve les champs `null`. L'identifiant est représenté par 64 caractères hexadécimaux en minuscules.

### 4.4. Correspondance entre les classes et les scores

| Classe prédite | Score numérique | Interprétation |
|---|---:|---|
| positive | 1 | Sentiment financier favorable |
| neutral | 0 | Sentiment financier neutre |
| negative | -1 | Sentiment financier défavorable |

Le score numérique sera utilisé lors de l'agrégation journalière des sentiments.

La probabilité de la classe prédite est lue dans le vecteur `probability` à l’indice Spark ML `prediction`. Le décodeur sauvegardé associe les indices 0, 1 et 2 aux classes `negative`, `neutral` et `positive` dans cet ordre.

### 4.5. Exemple d'enregistrement

Exemple fictif d'une actualité classifiée par le modèle :

```json
{
  "news_id": "1c3cf741a3d28634bdc32258536a1a44c7bd03445ac98625afc2a72f888e08c5",
  "symbol": "AAPL",
  "published_at": "2023-12-28T14:30:00Z",
  "publication_date": "2023-12-28",
  "trading_date": "2023-12-28",
  "title": "Apple reports strong quarterly revenue growth",
  "url": "https://example.com/apple-financial-news",
  "source": "fnspid_external",
  "predicted_sentiment": "positive",
  "sentiment_score": 1,
  "confidence": 0.92,
  "model_version": "finbert_sparkml_v1",
  "prediction_timestamp": "2026-12-07T11:00:00Z"
}
```

### 4.6. Règles de qualité des données

- Vérifier la présence d'un identifiant unique pour chaque actualité.
- Vérifier que le titre est non vide.
- Utiliser exclusivement les classes `positive`, `neutral` et `negative`.
- Vérifier la correspondance entre la classe prédite et le score numérique.
- Vérifier que la probabilité de prédiction est comprise entre 0 et 1.
- Vérifier la présence de la version du modèle.
- Conserver les informations relatives à la provenance des actualités.
- Éviter les prédictions dupliquées pour une même actualité et une même version du modèle.
- Isoler les actualités pour lesquelles la prédiction échoue.
- Conserver les actualités sans séance boursière identifiable, mais les exclure temporairement de l'agrégation par séance.

### 4.7. Stockage des résultats

| Élément | Chemin HDFS |
|---|---|
| Actualités nettoyées | `<racine du contexte>/silver/financial_news` |
| Pipeline FinBERT retenu | `/datalake/models/finbert_sparkml_v1/` |
| Actualités enrichies | `<racine du contexte>/silver/sentiment_predictions` |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement :** `year` et `month` dérivés de `publication_date`. Ces deux colonnes physiques s’ajoutent aux treize champs du contrat. La racine est celle du Pilote, du Développement, du Final ou de la Démonstration.

Les prédictions constituent un enrichissement intermédiaire des actualités avant leur agrégation dans la couche Gold.

### 4.8. Indicateurs de suivi

- Nombre total d'actualités soumises au modèle.
- Nombre de prédictions réussies.
- Nombre de prédictions échouées.
- Distribution des classes prédites.
- Distribution des probabilités de prédiction.
- Nombre de prédictions par symbole boursier.
- Nombre de prédictions par source.
- Nombre d'actualités sans séance boursière associée.
- Temps de traitement des prédictions.
- Version du modèle utilisée.

### 4.9. Limites et points de vigilance

- Une prédiction du modèle ne constitue pas une annotation humaine validée.
- Une probabilité élevée ne garantit pas une prédiction correcte.
- Les probabilités produites par le modèle ne sont pas nécessairement calibrées.
- Le modèle peut présenter des biais liés au déséquilibre des classes d'entraînement.
- Les performances peuvent varier selon la période et la nature des titres d’External.
- Le score de sentiment ne représente pas directement une prévision de variation du prix d'une action.
- Les agrégations devront utiliser une version déterminée du modèle afin d'éviter de comptabiliser plusieurs prédictions pour une même actualité.
## 5. Contrat d'agrégation journalière du sentiment (Daily Sentiment)

### 5.1. Source de données

Les actualités financières enrichies par les prédictions du modèle de classification du sentiment, disponibles dans la couche Silver.

**Chemin source :** `<racine du contexte>/silver/sentiment_predictions`

### 5.2. Principe d'agrégation

Les prédictions sont regroupées par `(symbol, trading_date, model_version)` à l'aide de Spark SQL.

L'objectif est de produire un ensemble d'indicateurs permettant de caractériser le sentiment financier journalier associé à chaque action.

Une seule version du modèle sera utilisée pour chaque agrégation afin d'éviter les doubles comptages.

### 5.3. Schéma standardisé de la couche Gold

| Champ | Type Spark | Nullable | Description |
|---|---|---|---|
| symbol | StringType | Non | Symbole boursier |
| trading_date | DateType | Non | Date de la séance boursière |
| news_count | LongType | Non | Nombre total d'actualités |
| positive_count | LongType | Non | Nombre d'actualités positives |
| neutral_count | LongType | Non | Nombre d'actualités neutres |
| negative_count | LongType | Non | Nombre d'actualités négatives |
| avg_sentiment_score | DoubleType | Non | Score moyen du sentiment |
| positive_ratio | DoubleType | Non | Proportion d'actualités positives |
| neutral_ratio | DoubleType | Non | Proportion d'actualités neutres |
| negative_ratio | DoubleType | Non | Proportion d'actualités négatives |
| avg_confidence | DoubleType | Non | Probabilité moyenne des classes prédites |
| model_version | StringType | Non | Version du modèle utilisé |
| aggregation_timestamp | TimestampType | Non | Date et heure de l'agrégation en UTC |

**Clé métier :** `(symbol, trading_date, model_version)`

### 5.4. Calcul des indicateurs

| Indicateur | Formule |
|---|---|
| news_count | COUNT(*) |
| positive_count | Nombre de prédictions positives |
| neutral_count | Nombre de prédictions neutres |
| negative_count | Nombre de prédictions négatives |
| avg_sentiment_score | AVG(sentiment_score) |
| positive_ratio | positive_count / news_count |
| neutral_ratio | neutral_count / news_count |
| negative_ratio | negative_count / news_count |
| avg_confidence | AVG(confidence) |

Le score moyen peut également être calculé à partir de la formule suivante :

`avg_sentiment_score = (positive_count - negative_count) / news_count`

Les proportions sont représentées par des valeurs comprises entre 0 et 1.

### 5.5. Exemple d'enregistrement

Exemple fictif d'une agrégation journalière :

```json
{
  "symbol": "AAPL",
  "trading_date": "2023-12-28",
  "news_count": 5,
  "positive_count": 3,
  "neutral_count": 1,
  "negative_count": 1,
  "avg_sentiment_score": 0.4,
  "positive_ratio": 0.6,
  "neutral_ratio": 0.2,
  "negative_ratio": 0.2,
  "avg_confidence": 0.87,
  "model_version": "v1",
  "aggregation_timestamp": "2026-12-07T12:00:00Z"
}
```

### 5.6. Règles de qualité des données

- Vérifier la validité des symboles boursiers et des dates de séance.
- Exclure de l'agrégation les actualités sans séance boursière identifiable, tout en les conservant dans Silver.
- Éliminer les copies identiques sur les champs utiles au calcul pour une même clé `(news_id, model_version)`. Bloquer la publication si ces champs portent des valeurs contradictoires.
- Utiliser une seule version du modèle pour chaque agrégation.
- Vérifier que le nombre total d'actualités est strictement positif.
- Vérifier que les compteurs de chaque classe sont positifs ou nuls.
- Vérifier que la somme des compteurs des trois classes correspond au nombre total d'actualités.
- Vérifier que le score moyen appartient à l'intervalle [-1, 1].
- Vérifier que les proportions appartiennent à l'intervalle [0, 1].
- Vérifier que la somme des trois proportions est égale à 1, à une tolérance numérique près.
- Vérifier que la probabilité moyenne appartient à l'intervalle [0, 1].
- Recalculer les agrégations concernées lorsque de nouvelles actualités sont reçues pour une séance déjà traitée.
- Éviter la création de doublons lors des réexécutions du pipeline.

### 5.7. Stockage des résultats

| Élément | Chemin HDFS |
|---|---|
| Prédictions individuelles | `<racine du contexte>/silver/sentiment_predictions` |
| Agrégations journalières | `<racine du contexte>/gold/daily_sentiment` |

**Format de stockage :** Apache Parquet avec compression Snappy.

**Stratégie de partitionnement :** colonnes physiques `year` et `month` dérivées de `trading_date`, en plus des treize champs métier.

**Mode de traitement proposé :** traitement batch périodique avec recalcul des partitions concernées par les nouvelles données.

La première implémentation publie un instantané complet et protège une destination déjà publiée. La procédure de remplacement et le recalcul par partition restent à valider. [Exécution et contrôles](daily_sentiment.md)

### 5.8. Indicateurs de suivi

- Nombre d'actualités prises en compte dans les agrégations.
- Nombre d'actualités exclues et motifs d'exclusion.
- Nombre de symboles boursiers agrégés.
- Nombre de séances boursières couvertes.
- Nombre d'agrégations générées.
- Nombre moyen d'actualités par symbole et par séance.
- Distribution des scores moyens de sentiment.
- Nombre d'agrégations présentant des incohérences.
- Temps d'exécution du traitement.

### 5.9. Limites et points de vigilance

- Une séance sans actualité ne doit pas être assimilée à une séance présentant un sentiment neutre.
- Une moyenne calculée à partir d'une seule actualité est moins représentative du volume d'information disponible qu'une moyenne calculée à partir de nombreuses actualités.
- Les erreurs de classification peuvent affecter les indicateurs agrégés.
- La probabilité moyenne ne constitue pas une mesure de l'exactitude réelle des prédictions.
- Des actualités distinctes d’External peuvent présenter des contenus similaires malgré des URL différentes.
- Les actualités publiées tardivement peuvent nécessiter la mise à jour des agrégations existantes.
- Le sentiment moyen ne constitue pas une prévision du rendement boursier.
## 6. Contrat d'analyse financière enrichie (Financial Analytics)

### 6.1. Sources de données

- Données boursières nettoyées et standardisées dans la couche Silver.
- Indicateurs journaliers du sentiment disponibles dans la couche Gold.

| Source | Chemin HDFS |
|---|---|
| Données boursières | `<racine du contexte>/silver/market_data` |
| Sentiment journalier | `<racine du contexte>/gold/daily_sentiment` |

### 6.2. Principe d'enrichissement

Les données boursières seront enrichies par les indicateurs journaliers du sentiment à l'aide d'une jointure Spark SQL de type LEFT JOIN.

La jointure sera effectuée sur les champs suivants :

- `market_data.symbol = daily_sentiment.symbol`
- `market_data.date = daily_sentiment.trading_date`

Une version unique du modèle de classification sera sélectionnée avant la jointure.

Toutes les observations boursières valides devront être conservées, y compris celles ne disposant pas d'actualités correspondantes.

### 6.3. Schéma standardisé de la couche Gold

| Champ | Type Spark | Nullable | Description |
|---|---|---|---|
| symbol | StringType | Non | Symbole boursier |
| date | DateType | Non | Date de la séance boursière |
| open | DoubleType | Non | Prix d'ouverture |
| high | DoubleType | Non | Prix maximal |
| low | DoubleType | Non | Prix minimal |
| close | DoubleType | Non | Prix de clôture |
| adjusted_close | DoubleType | Oui | Prix de clôture ajusté |
| volume | LongType | Non | Volume journalier |
| previous_close | DoubleType | Oui | Prix de clôture de la séance précédente |
| daily_return_pct | DoubleType | Oui | Rendement journalier en pourcentage |
| intraday_return_pct | DoubleType | Non | Variation entre ouverture et clôture en pourcentage |
| price_range | DoubleType | Non | Écart entre le prix maximal et minimal |
| market_direction | StringType | Oui | Direction de la variation journalière |
| news_count | LongType | Non | Nombre total d'actualités |
| positive_count | LongType | Non | Nombre d'actualités positives |
| neutral_count | LongType | Non | Nombre d'actualités neutres |
| negative_count | LongType | Non | Nombre d'actualités négatives |
| avg_sentiment_score | DoubleType | Oui | Score moyen du sentiment |
| positive_ratio | DoubleType | Oui | Proportion d'actualités positives |
| neutral_ratio | DoubleType | Oui | Proportion d'actualités neutres |
| negative_ratio | DoubleType | Oui | Proportion d'actualités négatives |
| avg_confidence | DoubleType | Oui | Probabilité moyenne des prédictions |
| has_news | BooleanType | Non | Présence d'actualités associées |
| market_source | StringType | Non | Fournisseur des données boursières |
| model_version | StringType | Non | Version du modèle sélectionné |
| processing_timestamp | TimestampType | Non | Date et heure du traitement en UTC |

**Clé métier :** `(symbol, date)`

Le dataset final contiendra une seule observation par symbole et par séance boursière pour la version du modèle sélectionnée.

### 6.4. Calcul des indicateurs financiers

#### Rendement journalier

Le rendement journalier mesure la variation du prix de clôture par rapport à celui de la séance précédente.

`daily_return_pct = ((close - previous_close) / previous_close) * 100`

Le prix précédent est obtenu avec `LAG(close)`, partitionné par symbole et ordonné par date. La date observée par `LAG(date)` doit correspondre à la séance précédente du calendrier NYSE. Pour Développement, la séance du 29 décembre 2017 reste dans la sortie et fournit la référence pour le 2 janvier 2018.

Le rendement journalier est indisponible pour la première séance d’un symbole, après une séance manquante ou lorsque le fournisseur change entre les deux séances.

Les prix ajustés pourront être utilisés pour calculer des rendements tenant compte des opérations sur titres, sous réserve de la validation des conventions d'ajustement.

#### Rendement intrajournalier

`intraday_return_pct = ((close - open) / open) * 100`

Cet indicateur mesure la variation du prix entre l'ouverture et la clôture de la séance.

#### Amplitude journalière du prix

`price_range = high - low`

Cet indicateur représente l'écart entre le prix maximal et le prix minimal observés pendant la séance.

#### Direction du marché

| Condition | market_direction |
|---|---|
| daily_return_pct > 0 | up |
| daily_return_pct < 0 | down |
| daily_return_pct = 0 | stable |
| Rendement indisponible | null |

### 6.5. Gestion des séances sans actualités

Lorsqu'aucune actualité correspondante n'est disponible :

- `news_count = 0`
- `positive_count = 0`
- `neutral_count = 0`
- `negative_count = 0`
- `has_news = false`
- `avg_sentiment_score = null`
- `positive_ratio = null`
- `neutral_ratio = null`
- `negative_ratio = null`
- `avg_confidence = null`

L'absence d'actualités dans les données collectées ne doit pas être interprétée comme un sentiment neutre ni comme une absence réelle d'événements financiers.

### 6.6. Exemple d'enregistrement

Exemple illustratif contenant des valeurs fictives :

```json
{
  "symbol": "AAPL",
  "date": "2023-12-28",
  "open": 230.0,
  "high": 235.0,
  "low": 229.0,
  "close": 233.0,
  "adjusted_close": null,
  "volume": 45000000,
  "previous_close": 235.0,
  "daily_return_pct": -0.851064,
  "intraday_return_pct": 1.304348,
  "price_range": 6.0,
  "market_direction": "down",
  "news_count": 5,
  "positive_count": 1,
  "neutral_count": 1,
  "negative_count": 3,
  "avg_sentiment_score": -0.4,
  "positive_ratio": 0.2,
  "neutral_ratio": 0.2,
  "negative_ratio": 0.6,
  "avg_confidence": 0.87,
  "has_news": true,
  "market_source": "fnspid",
  "model_version": "v1",
  "processing_timestamp": "2026-12-07T13:00:00Z"
}
```

### 6.7. Règles de qualité des données

- Vérifier l'unicité de la clé métier `(symbol, date)`.
- Vérifier que la jointure ne multiplie pas les observations boursières.
- Vérifier que toutes les observations boursières valides sont conservées.
- Vérifier la cohérence des indicateurs financiers calculés.
- Éviter les divisions par zéro.
- Vérifier la continuité des séances avant le calcul des rendements.
- Identifier les lacunes de couverture entre les prix et les actualités historiques.
- Prendre en compte les opérations sur titres et les conventions d'ajustement des prix.
- Vérifier la cohérence entre les compteurs d'actualités.
- Vérifier la cohérence du champ `has_news`.
- Conserver les scores de sentiment à null en l'absence d'actualités.
- Vérifier que les scores moyens appartiennent à l'intervalle [-1, 1].
- Identifier les actualités agrégées sans observation boursière correspondante.
- Garantir l'absence de doublons lors des réexécutions du pipeline.

### 6.8. Stockage dans la couche Gold

**Chemin HDFS :** `<racine du contexte>/gold/financial_analytics`

**Format de stockage :** Apache Parquet avec compression Snappy.

**Stratégie de partitionnement :** colonnes physiques `year` et `month` dérivées de `date`, en plus des 26 champs métier. La publication de l’instantané s’effectue après relecture du staging et préserve toute destination existante. [Procédure d’exécution Gold](financial_analytics.md)

Cette couche constituera la source principale des analyses financières et de l'indexation dans Elasticsearch.

### 6.9. Indexation dans Elasticsearch

Elasticsearch 8.17.3 est le service de consultation de Gold. Chaque contexte a un alias public propre.

| Contexte | Alias Elasticsearch |
|---|---|
| Développement | `financial-daily-analysis-development` |
| Final | `financial-daily-analysis-final` |
| Démonstration | `financial-daily-analysis-demo` |

Chaque document représente une observation financière enrichie pour un symbole et une séance boursière.

**Identifiant du document :** concaténation du symbole et de la date.

Exemple : `AAPL_2023-12-28`

Cet identifiant permet de rejouer un lot Bulk sur le même index physique. Chaque réexécution prépare un nouvel instantané `<alias>-run-<uuid>`. L’alias pointe vers une seule génération vérifiée et bloquée en écriture.

| Type de données | Type Elasticsearch |
|---|---|
| Symboles, sources, versions et catégories | keyword |
| Dates et timestamps | date |
| Prix, rendements, scores et proportions | double |
| Volumes et compteurs | long |
| Année et mois de partition | integer |
| Indicateurs booléens | boolean |

Le mapping explicite `dynamic: strict` contient les 26 champs métier et les deux colonnes de partition. Chaque index physique possède un shard primaire et zéro replica. Les valeurs absentes sont conservées comme `null` explicites dans `_source`. [Guide d’indexation](elasticsearch_indexing.md)

### 6.10. Restitution dans Kibana

Kibana 8.17.3 lit l’alias exact du contexte via une Data View dont le champ temporel est `date`. Les filtres portent sur `symbol`, la période et `has_news`. Les liens entre les deux pages transmettent les filtres et la période actifs.

- **Financial Analytics Dashboard** présente quatre KPI et sept graphiques. Les KPI comptent les observations, les symboles distincts et la somme de `news_count`. La couverture correspond à la part des observations avec `has_news = true`. Les graphiques présentent les clôtures, les rendements, les directions du marché, les trois classes de sentiment, les volumes d’actualités par entreprise, le sentiment hebdomadaire et le rendement moyen par tranche de score.
- **Financial Analytics - Company Details** présente un tableau par symbole avec les observations, la clôture moyenne, le rendement moyen, le volume échangé, les actualités, le sentiment moyen et la confiance moyenne.

Les compteurs d’actualités se cumulent sur les observations sélectionnées. Les scores `NULL` restent absents. La comparaison sentiment–rendement retient les séances ayant les deux mesures et décrit leur association.

Development a été vérifié du 29 décembre 2017 au 31 décembre 2019. Les 2 520 observations et les 965 actualités donnent 20,56 % de couverture, soit 518 séances sur 2 520. L’export de référence contient 17 Saved Objects, dont les deux dashboards et la Data View. Final et Demo restent à valider avec leurs propres données et leurs propres objets. [Configuration, calculs et export](kibana_dashboard.md)

### 6.11. Indicateurs de suivi

- Nombre d'observations boursières en entrée.
- Nombre d'observations enrichies en sortie.
- Nombre d'observations disposant d'actualités.
- Nombre d'observations sans actualités.
- Taux de correspondance entre données boursières et sentiment journalier.
- Nombre d'agrégations de sentiment sans données boursières correspondantes.
- Nombre de rendements indisponibles.
- Nombre de documents indexés dans Elasticsearch.
- Nombre d'erreurs d'indexation.
- Temps d'exécution du traitement.

### 6.12. Limites et points de vigilance

- Une corrélation entre sentiment financier et rendement boursier ne démontre pas une relation de causalité.
- Les erreurs du modèle de classification peuvent influencer les analyses.
- Les interruptions temporelles doivent être prises en compte.
- Les opérations sur titres peuvent fausser les rendements calculés à partir des prix non ajustés.
- Les résultats peuvent être influencés par le volume et la couverture des actualités disponibles.
- Les analyses statistiques devront distinguer les séances avec et sans actualités.
- Les comparaisons sur une même séance sont descriptives et ne constituent pas une stratégie de prédiction boursière.
- Toute analyse prédictive ultérieure devra respecter l'ordre temporel des informations afin d'éviter les fuites de données.
