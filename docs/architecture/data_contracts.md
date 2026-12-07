# Financial Analytics — Contrats de données

## 1. Contrat des données boursières (Market Data)

### 1.1. Sources de données

- **FNSPID :** données historiques journalières des marchés boursiers.
- **Twelve Data API :** données boursières journalières récentes.

### 1.2. Configuration Kafka

- **Topic :** `market-data`
- **Format des messages :** JSON
- **Clé du message :** symbole boursier
- **Granularité des données :** journalière
- **Modes d'ingestion :** rejeu des données historiques et collecte périodique via API.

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

### 1.4. Correspondance entre les sources

| Champ standardisé | FNSPID | Twelve Data |
|---|---|---|
| symbol | Nom du fichier CSV | meta.symbol |
| date | date | datetime |
| open | open | open |
| high | high | high |
| low | low | low |
| close | close | close |
| volume | volume | volume |
| adjusted_close | adj close | null |
| source | fnspid | twelve_data |
| ingestion_timestamp | Généré automatiquement | Généré automatiquement |

### 1.5. Exemple de message Kafka

Exemple illustratif d'un message JSON contenant des valeurs boursières fictives :

```json
{
  "symbol": "AAPL",
  "date": "2026-12-04",
  "open": 230.50,
  "high": 234.20,
  "low": 229.80,
  "close": 232.70,
  "volume": 45230000,
  "adjusted_close": null,
  "source": "twelve_data",
  "ingestion_timestamp": "2026-12-07T10:00:00Z"
}
```

### 1.6. Règles de qualité des données

- Vérifier que les symboles boursiers sont non vides et standardisés.
- Vérifier la validité des dates.
- Vérifier que les prix OHLC sont numériques, finis et strictement positifs.
- Vérifier que `high` est supérieur ou égal à `open`, `close` et `low`.
- Vérifier que `low` est inférieur ou égal à `open`, `close` et `high`.
- Vérifier que le volume est un entier positif ou nul.
- Identifier les observations ayant un volume nul sans les supprimer automatiquement.
- Autoriser les valeurs nulles pour `adjusted_close` lorsque cette information est indisponible.
- Identifier les doublons à partir de la clé métier `(symbol, date)`.
- Définir une règle de priorité entre les sources en cas de valeurs contradictoires.
- Isoler et comptabiliser les enregistrements invalides.
- Prendre en considération les conventions d'ajustement des prix et les divisions d'actions (stock splits) avant de calculer les rendements boursiers.

### 1.7. Architecture Medallion

| Couche | Responsabilité | Chemin HDFS |
|---|---|---|
| Bronze | Conservation des données reçues et des informations relatives à leur provenance | /datalake/bronze/market_data |
| Silver | Nettoyage, validation, standardisation et déduplication | /datalake/silver/market_data |
| Gold | Enrichissement des données boursières par les indicateurs de sentiment financier | /datalake/gold/financial_analytics |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement Silver :** partitionnement par année et par mois, à partir de la date de la séance boursière.

Ce partitionnement vise à limiter la multiplication des petits fichiers Parquet tout en permettant des requêtes filtrées par date.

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
- Nombre de séances boursières manquantes.

Ces indicateurs devront être calculés sur l'ensemble des données réellement ingérées, et non uniquement sur les échantillons utilisés pendant l'analyse exploratoire.

### 1.9. Limites et points de vigilance

- Les données historiques et les données récentes peuvent présenter des couvertures temporelles différentes.
- Les périodes manquantes entre les deux sources ne doivent pas être considérées comme des périodes couvertes.
- Les limites de requêtes imposées par les API doivent être respectées.
- Les conventions d'ajustement des prix peuvent différer selon les fournisseurs.
- Les règles de priorité entre les sources devront être validées avant la fusion des observations communes.

## 2. Contrat des actualités financières (Financial News)

### 2.1. Sources de données

- **FNSPID — All_external.csv :** actualités financières historiques contenant principalement les titres des articles.
- **FNSPID — nasdaq_exteral_data.csv :** actualités financières historiques contenant les titres, les articles et leurs résumés.
- **Finnhub API :** actualités financières récentes collectées périodiquement.

### 2.2. Configuration Kafka

- **Topic :** `financial-news`
- **Format des messages :** JSON
- **Clé du message :** symbole boursier
- **Fréquence :** variable selon la publication des actualités.
- **Modes d'ingestion :** rejeu des données historiques et collecte périodique via API.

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

### 2.4. Correspondance entre les sources

| Champ standardisé | FNSPID | Finnhub |
|---|---|---|
| symbol | Stock_symbol | related |
| published_at | Date, si heure disponible | datetime |
| publication_date | Dérivée de Date | Dérivée de datetime |
| trading_date | Calculé dans Silver | Calculé dans Silver |
| title | Article_title | headline |
| url | Url | url |
| publisher | Publisher | source |
| article | Article | null |
| summary | Résumés disponibles | summary |
| source | fnspid_external ou fnspid_nasdaq | finnhub |
| ingestion_timestamp | Généré automatiquement | Généré automatiquement |

Le choix du résumé FNSPID à utiliser sera défini lors de l'implémentation. Les différentes versions originales seront conservées dans Bronze.

### 2.5. Exemple de message Kafka

Exemple illustratif contenant une actualité fictive :

```json
{
  "symbol": "AAPL",
  "published_at": "2026-12-04T14:30:00Z",
  "publication_date": "2026-12-04",
  "title": "Apple reports strong quarterly revenue growth",
  "url": "https://example.com/apple-financial-news",
  "publisher": "Example Financial News",
  "article": null,
  "summary": "Apple reports an increase in quarterly revenue.",
  "source": "finnhub",
  "ingestion_timestamp": "2026-12-07T10:00:00Z"
}
```

Le champ `trading_date` sera calculé ultérieurement dans la couche Silver.

### 2.6. Règles de qualité des données

- Vérifier que les symboles boursiers sont non vides et standardisés.
- Vérifier que les titres sont présents et non vides.
- Vérifier la validité des dates de publication.
- Convertir les timestamps Unix de Finnhub en timestamps UTC.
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

Les règles d'alignement proposées sont les suivantes :

- Une actualité publiée avant ou pendant une séance boursière est associée à cette séance.
- Une actualité publiée après la clôture est associée à la prochaine séance.
- Une actualité publiée pendant un week-end ou un jour férié est associée à la prochaine séance ouverte.
- Une actualité dont seule la date est connue est traitée selon une convention spécifique, sans supposer une heure de publication.
- Les jours fériés et les séances exceptionnelles doivent être pris en compte à partir d'un calendrier boursier adapté.
- Les actualités sans séance identifiable doivent être conservées et comptabilisées.

La date de publication originale doit toujours être conservée.

### 2.8. Préparation pour l'analyse de sentiment

Le champ `title` constituera l'entrée principale des modèles de classification du sentiment.

Ce choix repose sur les observations suivantes :

- Les titres sont disponibles dans les différentes sources étudiées.
- Le contenu intégral des articles n'est pas systématiquement disponible.
- Financial PhraseBank contient principalement des textes financiers courts.

Les articles et les résumés pourront être exploités ultérieurement pour des expérimentations complémentaires.

Les transformations textuelles devront préserver les négations et les informations financières significatives.

### 2.9. Architecture Medallion

| Couche | Responsabilité | Chemin HDFS |
|---|---|---|
| Bronze | Conservation des actualités reçues et des informations originales | /datalake/bronze/financial_news |
| Silver | Nettoyage, standardisation, déduplication et alignement temporel | /datalake/silver/financial_news |
| Gold | Agrégation des sentiments et enrichissement des données boursières | /datalake/gold/financial_analytics |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement Silver :** année et mois dérivés de la date de publication.

### 2.10. Indicateurs de qualité des données

Le pipeline devra calculer les indicateurs suivants :

- Nombre total d'actualités ingérées.
- Nombre d'actualités valides et rejetées.
- Nombre de titres manquants.
- Nombre de symboles manquants.
- Nombre de dates invalides.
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

- Les échantillons utilisés pendant l'analyse exploratoire ne sont pas nécessairement représentatifs du dataset complet.
- La disponibilité des articles et des résumés varie selon les sources.
- Les périodes historiques et récentes peuvent présenter des interruptions.
- Les limites de requêtes de Finnhub doivent être respectées.
- Les conventions temporelles des sources historiques doivent être vérifiées.
- Les modèles entraînés sur Financial PhraseBank devront être évalués pour vérifier leur capacité à classifier les titres d'actualités.
- Une association entre sentiment financier et variation boursière ne constitue pas une preuve de causalité.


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

L'approche proposée consiste à enrichir chaque observation du dataset principal avec le niveau de consensus le plus élevé identifié parmi les fichiers d'annotation.

| Niveau de consensus | agreement_level | sample_weight |
|---|---|---|
| Plus de 50 % | 50 | 0.50 |
| Plus de 66 % | 66 | 0.66 |
| Plus de 75 % | 75 | 0.75 |
| 100 % | 100 | 1.00 |

Le poids représente un coefficient de confiance proposé pour l'entraînement et non une mesure exacte de l'accord individuel des annotateurs.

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

Ces résultats constituent des valeurs de référence à reproduire et à vérifier lors de l'implémentation du pipeline de préparation.

### 3.7. Préparation pour Spark ML

Les transformations textuelles proposées sont :

- Tokenisation.
- Normalisation de la casse.
- Suppression contrôlée des mots non significatifs.
- Conservation des négations.
- Vectorisation des textes avec TF-IDF.
- Encodage numérique des classes de sentiment.

Les transformations nécessitant un apprentissage doivent être ajustées exclusivement sur les données d'entraînement.

Les champs `agreement_level` et `sample_weight` ne doivent pas être intégrés dans le vecteur des caractéristiques prédictives.

Le champ `sample_weight` sera utilisé comme poids d'observation pendant l'entraînement, notamment à travers le paramètre `weightCol` des modèles compatibles.

### 3.8. Stratégie expérimentale

Les modèles envisagés sont :

- Logistic Regression.
- Naive Bayes.
- Random Forest.

Pour chaque modèle, quatre stratégies seront comparées :

| Expérience | Stratégie |
|---|---|
| E1 | Entraînement sans pondération |
| E2 | Pondération par niveau de consensus |
| E3 | Pondération par classe de sentiment |
| E4 | Combinaison des poids de consensus et des poids de classe |

Cette approche permettra d'évaluer l'apport réel du consensus et de la correction du déséquilibre des classes.

### 3.9. Protocole d'évaluation

La répartition proposée du dataset est :

- 70 % pour l'entraînement.
- 15 % pour la validation.
- 15 % pour le test final.

La répartition devra préserver autant que possible la distribution des classes et empêcher qu'un même texte apparaisse dans plusieurs ensembles.

Les poids de classe seront calculés uniquement à partir des données d'entraînement.

Les métriques d'évaluation seront :

- Accuracy.
- Precision par classe.
- Recall par classe.
- F1-score par classe.
- Macro F1-score.
- Weighted F1-score.
- Matrice de confusion.

Le Macro F1-score constituera la métrique principale de sélection du meilleur modèle en raison du déséquilibre des classes.

Le meilleur modèle sera sélectionné sur l'ensemble de validation, puis évalué sur l'ensemble de test indépendant.

### 3.10. Stockage et reproductibilité

| Élément | Emplacement proposé |
|---|---|
| Données originales | datasets/sentiment_training/ |
| Script de préparation | src/ml/ |
| Dataset préparé | /datalake/silver/sentiment_training |
| Modèle entraîné | /datalake/models/sentiment_classifier |
| Notebook Zeppelin | notebooks/zeppelin/ |

**Format du dataset préparé :** Apache Parquet.

**Format du modèle :** Spark ML PipelineModel.

La préparation des données d'entraînement sera réalisée en mode batch, indépendamment de l'ingestion Kafka des actualités et des données boursières.

Les données originales ne devront pas être modifiées.

### 3.11. Limites et points de vigilance

- Les coefficients de consensus constituent une hypothèse expérimentale.
- Une annotation présentant un consensus élevé n'est pas nécessairement toujours correcte.
- Le rapprochement des textes présentant des différences d'encodage doit être vérifié.
- Le déséquilibre des classes peut favoriser la classe majoritaire.
- La compatibilité de la pondération avec les modèles Spark ML devra être testée.
- Les phrases de Financial PhraseBank peuvent présenter des différences linguistiques avec les titres d'actualités financières.
- L'amélioration des performances grâce à la pondération devra être démontrée expérimentalement.

## 4. Contrat des prédictions du sentiment (Sentiment Prediction)

### 4.1. Sources de données

- Actualités financières nettoyées et standardisées dans la couche Silver.
- Meilleur modèle de classification du sentiment entraîné et sélectionné dans Zeppelin.
- Pipeline Spark ML sauvegardé après la phase d'évaluation.

### 4.2. Mode de traitement

La prédiction sera réalisée à partir des actualités disponibles dans la couche Silver.

Le pipeline Spark ML sauvegardé sera chargé afin d'appliquer les mêmes transformations textuelles que celles utilisées pendant l'entraînement.

Le champ `title` constituera l'entrée principale du modèle.

Le modèle ne sera pas réentraîné à chaque ingestion de nouvelles actualités.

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
| confidence | DoubleType | Non | Probabilité estimée de la classe prédite |
| model_version | StringType | Non | Version du modèle utilisé |
| prediction_timestamp | TimestampType | Non | Date et heure de prédiction en UTC |

**Clé métier :** `(news_id, model_version)`

L'identifiant `news_id` sera généré de manière déterministe à partir de la clé de déduplication définie dans le contrat des actualités financières.

### 4.4. Correspondance entre les classes et les scores

| Classe prédite | Score numérique | Interprétation |
|---|---:|---|
| positive | 1 | Sentiment financier favorable |
| neutral | 0 | Sentiment financier neutre |
| negative | -1 | Sentiment financier défavorable |

Le score numérique sera utilisé lors de l'agrégation journalière des sentiments.

La probabilité de prédiction sera conservée séparément du score.

### 4.5. Exemple d'enregistrement

Exemple fictif d'une actualité classifiée par le modèle :

```json
{
  "news_id": "example_news_001",
  "symbol": "AAPL",
  "published_at": "2026-12-04T14:30:00Z",
  "publication_date": "2026-12-04",
  "trading_date": "2026-12-04",
  "title": "Apple reports strong quarterly revenue growth",
  "url": "https://example.com/apple-financial-news",
  "source": "finnhub",
  "predicted_sentiment": "positive",
  "sentiment_score": 1,
  "confidence": 0.92,
  "model_version": "v1",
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
| Actualités nettoyées | /datalake/silver/financial_news |
| Modèle entraîné | /datalake/models/sentiment_classifier |
| Actualités enrichies | /datalake/silver/sentiment_predictions |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement :** année et mois dérivés de la date de publication.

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
- Les performances peuvent varier selon les sources d'actualités.
- Le score de sentiment ne représente pas directement une prévision de variation du prix d'une action.
- Les agrégations devront utiliser une version déterminée du modèle afin d'éviter de comptabiliser plusieurs prédictions pour une même actualité.
## 5. Contrat d'agrégation journalière du sentiment (Daily Sentiment)

### 5.1. Source de données

Les actualités financières enrichies par les prédictions du modèle de classification du sentiment, disponibles dans la couche Silver.

**Chemin source :** `/datalake/silver/sentiment_predictions`

### 5.2. Principe d'agrégation

Les prédictions seront regroupées par symbole boursier et par date de séance boursière à l'aide de Spark SQL.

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
  "trading_date": "2026-12-04",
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
- Éliminer les prédictions dupliquées avant l'agrégation.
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
| Prédictions individuelles | /datalake/silver/sentiment_predictions |
| Agrégations journalières | /datalake/gold/daily_sentiment |

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement :** année et mois dérivés de la date de séance boursière.

**Mode de traitement proposé :** traitement batch périodique avec recalcul des partitions concernées par les nouvelles données.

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
- Les actualités provenant de plusieurs sources peuvent présenter des contenus similaires malgré des URL différentes.
- Les actualités publiées tardivement peuvent nécessiter la mise à jour des agrégations existantes.
- Le sentiment moyen ne constitue pas une prévision du rendement boursier.
## 6. Contrat d'analyse financière enrichie (Financial Analytics)

### 6.1. Sources de données

- Données boursières nettoyées et standardisées dans la couche Silver.
- Indicateurs journaliers du sentiment disponibles dans la couche Gold.

| Source | Chemin HDFS |
|---|---|
| Données boursières | /datalake/silver/market_data |
| Sentiment journalier | /datalake/gold/daily_sentiment |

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

Le prix précédent sera obtenu à l'aide d'une fonction de fenêtrage Spark SQL, partitionnée par symbole et ordonnée par date.

Le rendement sera considéré comme indisponible lorsque la séance précédente est manquante ou lorsque les prix ne sont pas comparables.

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
  "date": "2026-12-04",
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
  "market_source": "twelve_data",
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
- Identifier les interruptions entre les données historiques et récentes.
- Prendre en compte les opérations sur titres et les conventions d'ajustement des prix.
- Vérifier la cohérence entre les compteurs d'actualités.
- Vérifier la cohérence du champ `has_news`.
- Conserver les scores de sentiment à null en l'absence d'actualités.
- Vérifier que les scores moyens appartiennent à l'intervalle [-1, 1].
- Identifier les actualités agrégées sans observation boursière correspondante.
- Garantir l'absence de doublons lors des réexécutions du pipeline.

### 6.8. Stockage dans la couche Gold

**Chemin HDFS :** `/datalake/gold/financial_analytics`

**Format de stockage :** Apache Parquet.

**Stratégie de partitionnement :** année et mois dérivés de la date de séance boursière.

Cette couche constituera la source principale des analyses financières et de l'indexation dans Elasticsearch.

### 6.9. Indexation dans Elasticsearch

**Nom de l'index :** `financial-daily-analysis`

Chaque document représentera une observation financière enrichie pour un symbole et une séance boursière.

**Identifiant du document :** concaténation du symbole et de la date.

Exemple : `AAPL_2026-12-04`

Cet identifiant permettra de mettre à jour les documents existants sans créer de doublons lors des réexécutions.

| Type de données | Type Elasticsearch |
|---|---|
| Symboles, sources, versions et catégories | keyword |
| Dates et timestamps | date |
| Prix, rendements, scores et proportions | double |
| Volumes et compteurs | long |
| Indicateurs booléens | boolean |

Le mapping Elasticsearch devra être défini explicitement avant l'indexation.

Les valeurs manquantes devront rester distinctes des valeurs numériques nulles au sens de zéro.

### 6.10. Visualisations prévues dans Kibana

Le tableau de bord interactif devra permettre de visualiser :

- L'évolution des prix de clôture.
- L'évolution des rendements journaliers.
- L'évolution du volume des transactions.
- L'évolution du sentiment moyen.
- La distribution des actualités positives, neutres et négatives.
- Le nombre d'actualités par symbole et par séance.
- La comparaison temporelle entre sentiment financier et rendement boursier.
- La relation statistique entre les scores de sentiment et les variations des prix.
- La couverture des données financières et des actualités.

Des filtres interactifs permettront de sélectionner les symboles boursiers, les périodes temporelles et les observations disposant d'actualités.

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
