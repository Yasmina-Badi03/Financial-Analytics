# Rejeu historique des prix FNSPID

Le rejeu des CSV locaux reste dans le périmètre définitif. Le pilote associera les prix et les actualités du seul export External. Les notes ci-dessous décrivent le prototype. Le [README](../../README.md#producers-historiques-kafka) donne les commandes de `market_producer.py` et les validations de la version actuelle.

## Mise en œuvre

Le notebook EDA relève deux variantes d’en-tête sur les 7 693 fichiers. Le champ `volume` est en deuxième position dans 5 705 fichiers et en dernière position dans 1 988 fichiers. Le module utilise le lecteur CSV de Python, vérifie les noms d’en-tête et associe chaque cellule au nom de sa colonne. Les fichiers sont lus en UTF‑8, avec prise en charge d’un BOM. Seule la liste des chemins est chargée au démarrage. La lecture des données se fait un enregistrement à la fois et conserve l’ordre des lignes de chaque fichier.

Le symbole provient du nom du CSV. Le sérialiseur commun l’encode en clé Kafka et prépare une enveloppe pour `market-data`. Le message contient la source, un horodatage d’ingestion UTC, le nom du fichier, le numéro de la première ligne physique de l’enregistrement et `raw_payload`. Les prix, le volume et la date sont conservés sous forme de chaînes si la cellule existe. Les conversions et contrôles métier seront faits en Silver. [EDA des prix](../../notebooks/EDA%20Jupyter/01_stock_price_eda.ipynb) · [Source FNSPID](../references/stock_price_source.txt) · [Références techniques](../references/kafka_producers.md)

## Difficultés et traitement

- **Période.** Seules les dates ISO valides sont comparées à la période demandée. Les dates absentes ou illisibles sont incluses et comptées dans `date_indeterminee` lorsqu’un filtre temporel est actif. Le plafond `--limit` porte sur toutes les observations sélectionnées, dont celles à date indéterminée.
- **Erreurs de lecture et de structure.** Une cellule vide et une cellule finale absente sont des données à conserver. Une cellule sans nom de colonne correspondant est signalée avec le fichier et la ligne. Si le lecteur CSV ne peut pas reprendre ou si l’en-tête est incompatible, l’exécution signale le fichier concerné et poursuit avec le suivant. Les sources restent consultables pour un rejeu.
- **Erreurs de publication.** Un message non sérialisable ou trop volumineux est signalé avec le fichier et la ligne. Les erreurs Kafka qui interrompent l’envoi arrêtent la lecture. Les échecs de livraison confirmés par Kafka sont liés à leur origine dans les journaux. Le producer attend en fin de run les confirmations déjà en cours. Il remonte un code de sortie non nul si une erreur technique subsiste. Un rejeu complet d’une sélection peut produire des doublons. La déduplication revient à Silver.
- **Compteurs.** `lues` compte les enregistrements retournés par le lecteur hors en-tête. `selectionnees` compte ceux retenus après les filtres. `publiees` compte les messages remis à la file du client Kafka et `confirmees` ceux acquittés. Le total `erreurs_techniques` inclut les erreurs de lecture, de structure ou d’envoi ainsi que les livraisons échouées et les messages encore en attente à la fin. En dry-run, les compteurs Kafka restent à zéro.

## Résultats et preuves

- **Exécuté sous Python 3.11.9.** Les tests unitaires couvrent les deux ordres de colonnes, la préservation des anomalies, la provenance des cellules multilignes, les filtres, le plafond, les erreurs techniques et le dry-run. Le dry-run réel sur deux observations AAPL des 27 et 28 décembre 2023 a retourné deux lignes lues, deux sélectionnées et zéro erreur technique.
- **Validations ultérieures.** Le pilote puis le lot de développement ont confirmé le rejeu des prix, la livraison Kafka et la relecture Bronze. Les commandes utilisent le producteur issu de la refactorisation. [Commandes des producteurs historiques](../../README.md#producers-historiques-kafka) · [Résultats du pilote](../report/journal_realisation.md#résultats-du-pilote-confirmés-par-le-binôme)
- **Capture utile après publication validée.** Une seule capture montrant le bilan du rejeu limité et la clé avec un extrait de `raw_payload` côté consommateur. Les preuves d’installation Kafka existantes peuvent être réutilisées.
- **Vidéo.** Montrer la sélection bornée, les compteurs Kafka et un message relu. Expliquer sur ce message la différence entre la provenance, les cellules source et la future projection Silver.
