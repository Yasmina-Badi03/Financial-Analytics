# Classification du sentiment financier

## Protocole commun

Les deux approches utilisent le même corpus Financial PhraseBank de 4 838 observations. Le notebook classique a réparti les textes par sentiment, avec un ordre déterministe fondé sur `xxhash64(text, 42)` et le texte comme critère secondaire. Les proportions cibles étaient 70 % pour Train, 15 % pour Validation et 15 % pour Test. Les contrôles ont confirmé la conservation des observations et zéro texte commun entre les ensembles. Le notebook FinBERT a relu le CSV des affectations sous `/datalake/ml/contextual_split`.

| Classe | Train | Validation | Test |
| --- | ---: | ---: | ---: |
| negative | 422 | 91 | 91 |
| neutral | 2 009 | 431 | 431 |
| positive | 954 | 204 | 205 |
| **Total** | **3 385** | **726** | **727** |

Les classificateurs et les transformations apprises du pipeline classique ont été ajustés sur Train. Les effectifs servant aux poids de classe proviennent de Train. Le macro-F1 de Validation a guidé la sélection dans chaque approche, avec l’accuracy comme critère secondaire. Les métriques de Test sont celles des modèles retenus. Chaque métrique macro est la moyenne arithmétique de la métrique par classe. Les deux notebooks utilisent `0 = negative`, `1 = neutral` et `2 = positive`.

## Approche classique avec Spark ML

Le notebook a comparé Logistic Regression, Naive Bayes et Random Forest. La première série a étudié quatre stratégies, soit douze expériences. Les poids étaient uniformes, issus du consensus, inverses de la fréquence de classe sur Train, ou le produit des deux. Les essais suivants ont comparé des hyperparamètres et des représentations lexicales, dont TF et TF-IDF.

Le pipeline `FINAL_T9` couple une tokenisation par expression régulière, un filtre de mots fréquents qui conserve les négations, des bigrammes et trigrammes, puis un vocabulaire TF de 15 000 termes avec `minDF = 2`. La régression logistique multinomiale utilise `regParam = 0,015`, `elasticNetParam = 0,25` et le poids de consensus multiplié par `2,5`, `1,0` ou `2,0` pour les classes négative, neutre ou positive. Le rechargement du pipeline de neuf composants a reproduit les 727 prédictions de Test, avec zéro différence. [Export Zeppelin du pipeline classique](../../notebooks/zeppelin/02_Sentiment_Classification.zpln)

| Meilleure configuration de chaque algorithme sur Validation | Accuracy | Macro-F1 |
| --- | ---: | ---: |
| Logistic Regression · `FINAL_T9` | 79,75 % | 74,24 % |
| Naive Bayes · `NB_E1` | 71,76 % | 65,98 % |
| Random Forest · `RF_T5` | 73,00 % | 64,03 % |

## Transfer learning avec FinBERT et Spark ML

Le notebook utilise `BertEmbeddings.pretrained("bert_embeddings_finbert_pretrain_yiyanghkust", "en")` avec Spark NLP 5.5.3, sur CPU. Le pipeline assemble le document et les tokens, produit les embeddings contextuels, les moyenne à l’échelle de la phrase puis expose un vecteur Spark ML de 768 dimensions. La casse est conservée, la longueur maximale est de 128 tokens et la taille de lot est de deux. Les poids de FinBERT restent gelés. Le seul apprentissage supervisé porte sur les classificateurs Spark ML. [Fiche du checkpoint FinBERT dans Spark NLP](https://sparknlp.org/2022/04/11/bert_embeddings_finbert_pretrain_yiyanghkust_en_3_0.html) · [Guide de configuration Zeppelin](zeppelin_setup.md#reproduire-la-configuration-finbert)

Les essais pondérés combinent le consensus et le poids inverse de la fréquence de classe calculé sur Train. Le Random Forest utilise 50 arbres, une profondeur maximale de 8 et la graine 42. Les régressions logistiques sont multinomiales et plafonnées à 60 itérations. [Export Zeppelin FinBERT](../../notebooks/zeppelin/03_FinBERT_SparkML_Transfer_Learning.zpln)

| Configuration sur Validation | Pondération | Accuracy | Macro-F1 |
| --- | --- | ---: | ---: |
| `LR_unweighted` · régularisation 0,1 | Uniforme | **80,03 %** | **76,52 %** |
| `LR_0.01` | Classe × consensus | 76,03 % | 73,42 % |
| `LR_0.1` | Classe × consensus | 75,48 % | 73,16 % |
| `LR_0.3` | Classe × consensus | 75,07 % | 72,38 % |
| `RF` | Classe × consensus | 74,52 % | 65,56 % |

Le notebook assemble les transformations d’embedding, le classificateur `LR_unweighted` déjà ajusté et le décodeur de classe. L’export conserve le rechargement du pipeline à huit composants et les prédictions obtenues sur des exemples. Les métriques ci-dessous proviennent de l’évaluation sur Test enregistrée dans les notebooks. Le rechargement FinBERT a été contrôlé par inférence sur des exemples courts.

## Résultats de Test

| Approche · configuration retenue | Accuracy | Macro Precision | Macro Recall | Macro-F1 |
| --- | ---: | ---: | ---: | ---: |
| NLP classique · `FINAL_T9` | 78,54 % | 78,52 % | 70,42 % | 73,53 % |
| FinBERT · `LR_unweighted` | **81,71 %** | **80,69 %** | **76,40 %** | **78,26 %** |

Chaque matrice couvre les mêmes 727 observations. Les lignes correspondent aux classes réelles et les colonnes aux classes prédites.

| Classe réelle · `FINAL_T9` | negative | neutral | positive |
| --- | ---: | ---: | ---: |
| negative | 54 | 30 | 7 |
| neutral | 6 | 392 | 33 |
| positive | 7 | 73 | 125 |

| Classe réelle · `LR_unweighted` | negative | neutral | positive |
| --- | ---: | ---: | ---: |
| negative | 65 | 17 | 9 |
| neutral | 8 | 392 | 31 |
| positive | 7 | 61 | 137 |

FinBERT apporte 23 classifications correctes supplémentaires, soit **3,16 points d’accuracy** et **4,73 points de macro-F1**, calculés avant arrondi. Le rappel négatif passe de 59,34 % à 71,43 % et le rappel positif de 60,98 % à 66,83 %. Les erreurs qui ramènent un texte négatif ou positif à la classe neutre passent de 103 à 78.

## Artefacts vérifiés

| Artefact | Emplacement HDFS |
| --- | --- |
| Corpus préparé | `/datalake/ml/sentiment_training/sentiment_training.parquet` |
| Affectations Train, Validation et Test | `/datalake/ml/contextual_split/` |
| Checkpoint FinBERT préentraîné | `/datalake/ml/pretrained_cache/` |
| Embeddings de PhraseBank | `/datalake/ml/finbert_embeddings_v1/` |
| Pipeline classique | `/datalake/models/sentiment_classifier/` |
| Pipeline FinBERT complet | `/datalake/models/finbert_sparkml_v1/` |
| Métriques et métadonnées classiques | `/datalake/ml/experiments/FINAL_T9/` |
| Comparaison des deux approches | `/datalake/ml/finbert_comparison_v1/` |

Les deux exports de référence sont des documents JSON au format `.zpln` avec des sorties enregistrées. La note classique correspond à l’identifiant `2NBCNA2G9`. L’export FinBERT correspond à `2N8RJJ9Z7`, visible sur les captures. Un export FinBERT redondant reste local. Les répertoires de métadonnées et les neuf et huit composants des pipelines ont été retrouvés lors d’un contrôle HDFS en lecture seule.

## Décision pour Gold et limites

FinBERT avec `LR_unweighted` est le modèle retenu pour la prédiction qui alimentera Gold. Le meilleur macro-F1 sur Validation et les résultats sur le Test commun soutiennent cette décision. `FINAL_T9` reste le modèle de référence. Le traitement Scala autonome charge le pipeline sauvegardé et fournit les titres Silver dans sa colonne `text`. Le premier lot de prédictions sur Silver reste à valider. [Contrat des prédictions](data_contracts.md#4-contrat-des-prédictions-du-sentiment-sentiment-prediction) · [Procédure d’inférence](sentiment_prediction.md)

Le Test comprend 431 observations neutres et 91 négatives. Les scores sont des estimations ponctuelles issues d’une seule répartition de Financial PhraseBank. Le Test commun a été consulté pour comparer les approches, ce qui donne à leur comparaison un caractère exploratoire. La performance de FinBERT sur les titres FNSPID reste à mesurer sur un échantillon annoté indépendamment. Les probabilités des classificateurs sont non calibrées. Les tests qualitatifs illustrent encore des inversions sur des phrases de pertes. Ces erreurs peuvent modifier les agrégats journaliers et justifient un contrôle par classe sur les actualités cibles.
