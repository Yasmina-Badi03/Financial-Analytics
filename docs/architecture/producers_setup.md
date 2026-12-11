# Socle commun des producers Kafka

Ce document consigne les essais du socle commun. Le périmètre définitif est historique, avec les prix FNSPID locaux et External distant. Les références aux API concernent les options étudiées pendant cette étape.

## Étape réalisée

Le service dédié utilise une seule image Python 3.11.9 et les deux topics déjà créés par `kafka-init`. Le profil `producers` s’active en complément d’`ingestion`. Le broker doit être sain et l’initialisation des topics doit se terminer avec succès. Les données et le code sont montés en lecture seule. Les variables API sont injectées à l’exécution. Les futures collectes historiques ne nécessiteront aucune clé API.

Le client `confluent-kafka==2.16.2` est épinglé et l’image requiert des wheels précompilées. La file du client est limitée à 16 Mio et la livraison à 60 secondes. Le client tente de rétablir la connexion avec un délai progressif. Le publisher sert les confirmations pendant l’envoi. Le futur module appelant doit exécuter `finish()` à l’arrêt, y compris en cas d’erreur, pour attendre les messages en attente et remonter un échec de livraison au processus. Les journaux contiennent des compteurs et les métadonnées de livraison.

## Difficulté et solution appliquée

Les exports FNSPID peuvent contenir le texte intégral et plusieurs résumés pour un seul article. Le contrat de transport conserve ces contenus dans `raw_payload` et réserve la normalisation à Silver. Un article très volumineux peut néanmoins dépasser la limite Kafka. Le sérialiseur vérifie la taille UTF‑8 clé et valeur comprises et lève `MessageTooLargeError` au-delà de 900 000 octets. La limite est inférieure à la limite Kafka 3.7 par défaut de 1 048 588 octets par lot d’enregistrements et laisse de la place à son encapsulation. Les limites effectives des topics devront être vérifiées sur le broker avant un rejeu réel.

Lors de l’implémentation du rejeu, un dépassement devra donner lieu à un échec explicite ou à un rejet comptabilisé avec le fichier et le numéro de ligne pour pouvoir reprendre depuis le CSV. Il est interdit de tronquer l’article ou de l’écarter silencieusement. Mesurer le nombre de dépassements sur les données réelles avant de décider si une évolution du traitement est nécessaire.

## Résultats observés et validation à venir

- **Exécuté localement** : six tests sous Python 3.11.9 couvrent la clé et le JSON UTF‑8, les champs nuls, les symboles invalides, les nombres non finis, le type de `raw_payload` et les tailles à la limite et un octet au-delà. La configuration a été validée statiquement sous Docker Compose v5.1.2 avec les paramètres d’exemple. Le modèle confirme les dépendances, le réseau et les deux montages en lecture seule.
- **Vérifié sur les références** : PyPI publie des wheels Linux CPython 3.11 pour la version 2.16.2. Confluent documente la compatibilité du client avec Kafka 3.7.2. Voir [les références](../references/kafka_producers.md).
- **À vérifier après autorisation** : construction de l’image, import réel du client dans le conteneur et accès aux deux topics. Tester ensuite la livraison et la relecture d’un message de démonstration sur un topic de test préparé à cet effet. Aucun test de données réelles, de reconnexion au broker ou d’ingestion Bronze n’a été exécuté à cette étape.

Les commandes actuelles de validation Docker figurent dans le [README](../../README.md#validation-dans-docker-après-autorisation). Les essais décrits ci-dessus précèdent la refactorisation. Le module actuel `kafka_producer.py` centralise la configuration, la publication et la vidange de la file.

## Captures et vidéo

- **Captures** : aucune capture supplémentaire pour le contrôle statique. Après validation Docker, une capture unique affichant la version du client et les deux topics suffit pour illustrer la configuration du socle. Exclure les variables privées et les contenus bruts.
- **Vidéo** : après implémentation de la collecte, montrer la commande de lancement d’un producer, la confirmation de livraison puis un exemple de clé et de valeur consommées. Faire apparaître le symbole, la source et la présence de `raw_payload` sans afficher tout le contenu d’un article.
