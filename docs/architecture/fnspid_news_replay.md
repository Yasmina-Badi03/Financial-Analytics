# Rejeu des actualités historiques FNSPID

Ce document décrit le prototype de rejeu des deux échantillons locaux. Les commandes et les mesures sont conservées comme preuves préliminaires. Le script actuel `news_producer.py` lit progressivement le seul fichier distant `All_external.csv` et la couverture du pilote sera recalculée sur External.

## Mise en œuvre

Le producer lit les exports External et Nasdaq un enregistrement CSV à la fois, dans cet ordre. Il utilise `Stock_symbol` comme clé Kafka. Chaque message envoyé à `financial-news` contient le symbole, la source (`fnspid_external` ou `fnspid_nasdaq`), l’horodatage d’ingestion, le nom du fichier, la première ligne physique et `raw_payload`. Le lecteur accepte les colonnes supplémentaires, dont l’index de l’export Nasdaq. Toutes les cellules lisibles sont conservées, y compris l’article complet, les variantes des résumés, les cellules vides et les sauts de ligne.

Le lecteur CSV, le filtre, la sérialisation et le bilan d’exécution sont partagés avec le rejeu des prix. Le module Market sélectionne toujours tous les fichiers par défaut. Les deux producers utilisent la même limite du sérialiseur et les mêmes confirmations Kafka. [Contrats de données](data_contracts.md) · [Sources FNSPID](../references/stock_news_source.txt) · [Références techniques](../references/kafka_producers.md)

## Difficultés et traitement

- **Dates d’export.** Le suffixe `UTC` est interprété uniquement pendant la sélection. Le filtre compare les dates civiles inscrites dans l’export avec des bornes inclusives. Les dates manquantes ou illisibles restent sélectionnées et sont comptées séparément. Silver traite la signification des horaires à minuit et l’alignement des séances.
- **Articles multilignes et taille Kafka.** Le compteur `source_line` référence la première ligne physique. Après encodage du message, le plafond clé et valeur est de 900 000 octets. Un article trop volumineux est signalé au niveau de l’enregistrement. Le rejeu reprend à la ligne suivante si la lecture CSV peut continuer et le processus renvoie un échec. Un champ au-delà du plafond de sécurité du lecteur CSV (16 777 216 caractères) interrompt la lecture du fichier avec sa provenance. Le fichier source permet de retrouver les données sans troncature.
- **Symbole absent ou inutilisable.** Le producer signale une erreur technique avec la source et la ligne, même si un filtre de symboles est actif. Les anomalies titre, publication, contenu et résumé restent dans les messages sérialisables et relèvent de Silver.
- **Périmètre exploré sur les deux échantillons.** Les deux échantillons donnent ensemble 30 symboles. L’intersection avec les noms de fichiers du dossier `full_history` en donne 21, représentant 127 982 prix sans filtre de date. Neuf symboles des actualités ne disposent pas d’un CSV de prix local. Recalculer l’intersection sur les données disponibles avant de fournir la sélection à `market_producer --symbols`. Les 20 000 actualités restent le périmètre des échantillons.

## Résultats et preuves

- **Exécuté sous Python 3.11.9.** Les 19 tests unitaires passent, dont six nouveaux tests du producer d’actualités. Les dry-runs limités à deux enregistrements ont réussi pour chacun des exports réels. Le dry-run de deux prix AAPL a aussi réussi après la mutualisation. Aucun de ces essais n’a ouvert de connexion Kafka.
- **À vérifier après autorisation.** Exécuter la commande Docker limitée du README. Vérifier les confirmations et relire un message de chaque origine après deux rejeux limités. Le traitement des messages dans Bronze et Silver reste à implémenter.
- **Capture utile.** Une fois Kafka validé, une capture du bilan et d’un message relu montrant la clé, la provenance et les noms des champs de `raw_payload`. Un extrait suffit pour illustrer la conservation du contenu.
- **Vidéo.** Montrer une sélection bornée par export, le bilan Kafka et la présence des différents résumés dans le message source. Expliquer que la projection Silver choisira et nettoiera les champs métier.
