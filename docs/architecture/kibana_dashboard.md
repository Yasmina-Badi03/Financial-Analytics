# Dashboard Kibana Financial Analytics

Les deux pages Développement réutilisent la Data View `Financial Analytics - Development`, limitée à l’alias `financial-daily-analysis-development`. Le sélecteur temporel porte sur `date` et enregistre la période du 29 décembre 2017 au 31 décembre 2019. Les contrôles Company et Has News filtrent respectivement `symbol` et `has_news`. [Vue principale](http://localhost:5601/app/dashboards#/view/3f79cdfa-431d-512a-98c7-154dc028dddc) · [Détail par entreprise](http://localhost:5601/app/dashboards#/view/ada410b3-a028-51ab-99c9-cefa9c8d9e50) · [Filtres Kibana 8.17](https://www.elastic.co/guide/en/kibana/8.17/add-controls.html)

Sur un poste vierge, suivre le [guide de préparation des images Elasticsearch et Kibana 8.17.3](elasticsearch_indexing.md#préparer-les-images-sur-un-poste-vierge).

## Panneaux et conventions

La vue principale aligne quatre cartes KPI sur fond neutre au-dessus de trois rangées de graphiques. Les quantités s’affichent en entiers et le KPI de couverture conserve deux décimales. Le lien **Company details** ouvre le tableau récapitulatif. Le lien **Dashboard overview** revient aux graphiques. Le plein écran intégré à Kibana masque le sélecteur temporel. Pour ajuster les dates pendant une présentation, utiliser le plein écran de Chrome en conservant la barre Kibana. [Panneaux Links](https://www.elastic.co/guide/en/kibana/8.17/dashboard-links.html)

| Panneau | Technique | Calcul |
| --- | --- | --- |
| Total Financial Observations | Lens | Nombre de séances par entreprise, une ligne Gold par clé. |
| Companies Analyzed | Lens | Cardinalité de `symbol`. |
| Total Financial News | Lens | Somme de `news_count`. |
| News Coverage (%) | Lens | Observations avec `has_news = true` divisées par toutes les observations sélectionnées. |
| Stock Price Evolution | Lens | Clôture par entreprise et jour. |
| Daily Return Evolution | Lens | Rendement journalier en %, en gardant les valeurs indisponibles hors de la moyenne. |
| Market Direction Distribution | Vega | Comptage des directions `up`, `stable`, `down`. |
| Sentiment Distribution | Vega | Donut des sommes de `positive_count`, `neutral_count`, `negative_count`. |
| News Volume by Company | Lens | Somme de `news_count` par entreprise. |
| Sentiment Evolution | Lens | Moyenne hebdomadaire des scores de séance par entreprise, avec `has_news = true`. |
| Sentiment vs. Daily Return | Vega | Rendement moyen par tranche de score de largeur 0,2, sur les seules séances avec les deux mesures. La taille du point correspond au nombre de séances. |
| Company Summary | Lens | Observations, clôture moyenne, rendement moyen, volume, actualités, sentiment et confiance par entreprise. |

Les distributions utilisent le vert pour les valeurs positives ou haussières, le gris pour les neutres ou stables et le rouge pour les négatives ou baissières. Les parts larges affichent leur pourcentage. Le survol précise toutes les parts visibles, même très fines. Les graphiques par entreprise utilisent une palette commune pour `A`, `AAL`, `AAOI`, `AAP` et `ABBV`. Les cinq directions et rendements indisponibles restent distincts d’un rendement zéro ou d’une séance stable. Les scores de sentiment restent à `NULL` sur les séances sans actualité. Les moyennes de sentiment agrègent les scores de séance. La vue sentiment–rendement présente une association descriptive et agrège les données dans Elasticsearch sans plafonner le nombre de paires. Les panneaux par entreprise affichent au plus 15 symboles et le contrôle Company permet de restreindre le périmètre. [Lens 8.17](https://www.elastic.co/guide/en/kibana/8.17/lens.html) · [Vega 8.17](https://www.elastic.co/guide/en/kibana/8.17/vega.html)

Les trois panneaux Vega conservent une hauteur SVG fixe de 188 pixels et une largeur liée à leur conteneur. Cette marge évite les barres internes constatées avec le redimensionnement automatique de Kibana. L’option Vega `hideWarnings` retire l’avertissement de dimensionnement de ces panneaux. [Dimensionnement Vega dans Kibana](https://www.elastic.co/guide/en/kibana/8.17/vega.html)

## Créer ou exporter

Exécuter les commandes à la racine du dépôt. Le script utilise uniquement la bibliothèque standard de Python et les API HTTP locales. Les identifiants sont stables par contexte. Une relance complète réexporte l’existant. L’option `--update-layout` applique explicitement la refonte aux objets autorisés du projet. Le script contrôle les identifiants et les titres avant l’import. [Script](../../scripts/create_kibana_dashboard.py) · [Export NDJSON Développement](../../dashboards/kibana/financial-analytics-development.ndjson)

```powershell
# Créer les objets de Développement ou réexporter ceux qui sont déjà présents.
python -B .\scripts\create_kibana_dashboard.py --context development
if ($LASTEXITCODE -ne 0) { throw 'Création ou export du dashboard en échec.' }

# Appliquer la présentation compacte à une installation existante après autorisation.
python -B .\scripts\create_kibana_dashboard.py --context development --update-layout
if ($LASTEXITCODE -ne 0) { throw 'Mise à jour du dashboard en échec.' }

# Exporter les deux dashboards déjà enregistrés et leurs dépendances.
python -B .\scripts\create_kibana_dashboard.py --context development --export-only
if ($LASTEXITCODE -ne 0) { throw 'Export du dashboard en échec.' }
```

### Final et Démonstration

Publier et vérifier l’alias du contexte, puis disposer d’une Data View dont le titre d’index correspond exactement à l’alias et dont le champ temporel est `date`. Passer `--context final` ou `--context demo` au même script. Il déduit la période des données du contexte et génère des objets de titres et d’identifiants distincts. Exécuter les commandes du contexte choisi après sa validation.

### Importer le NDJSON de sauvegarde

Le fichier contient 17 objets. Il réunit les deux dashboards, neuf panneaux Lens, trois panneaux Vega, deux panneaux de navigation et la Data View exportée par Kibana. L’import complet vise un espace où ces identifiants sont disponibles et où l’alias Elasticsearch de Développement est prêt. Si la Data View existe déjà, utiliser le script de création pour la réutiliser par son identifiant courant. [API d’import Saved Objects](https://www.elastic.co/docs/api/kibana/v8/operation/operation-importsavedobjectsdefault) · [API d’export](https://www.elastic.co/docs/api/kibana/v8/operation/operation-exportsavedobjectsdefault)

```powershell
# Restaurer le bundle dans un espace sans collision, avec protection des objets en place.
$bundle = 'dashboards/kibana/financial-analytics-development.ndjson'
$reply = curl.exe --silent --show-error --fail-with-body -X POST 'http://localhost:5601/api/saved_objects/_import?overwrite=false' -H 'kbn-xsrf: financial-analytics' -F "file=@$bundle"
if ($LASTEXITCODE -ne 0) { throw "Appel HTTP d’import Kibana en échec." }
$imported = ($reply -join "`n") | ConvertFrom-Json
if (-not $imported.success) { $imported.errors | ConvertTo-Json -Depth 8; throw 'Import Kibana incomplet.' }
$imported | Select-Object success, successCount
```

## Contrôles du lot Développement

Les agrégations Elasticsearch donnent 2 520 séances pour cinq entreprises et 965 actualités. La couverture affichée est de 20,56 %, soit 518 séances sur 2 520. Le marché compte 1 294 séances haussières, 1 211 baissières et 10 stables. La distribution des actualités donne 69 positives, 864 neutres et 32 négatives. Les 518 séances avec actualités disposent d’un rendement pour la vue par tranche de sentiment.

Les quatre KPI ont été rapprochés avec des agrégations Elasticsearch indépendantes.

La refonte a été inspectée dans Chrome à 1 920 × 1 080 avec un profil temporaire. Les cartes mesurent 104 pixels de haut et les sept graphiques restent dans le cadre, sans défilement de page ni défilement interne. Le dernier panneau se termine à 909 pixels en mode plein écran Kibana et à 1 061 pixels avec la barre Kibana. Les valeurs `2,520`, `5`, `965` et `20.56%`, les axes, les cinq libellés d’entreprise et les légendes Vega sont visibles.

| Filtre vérifié | Observations | Entreprises | Actualités | Couverture |
| --- | ---: | ---: | ---: | ---: |
| Période historique complète | 2 520 | 5 | 965 | 20,56 % |
| Company `AAL` | 504 | 1 | 176 | 22,82 % |
| Company `AAL` et Has News `true` | 115 | 1 | 176 | 100,00 % |
| 2 janvier 2018 | 5 | 5 | 0 | 0,00 % |

Sur le 2 janvier 2018, l’absence d’article correspond à zéro actualité et à des mesures de sentiment absentes. Development est validé jusqu’aux dashboards. Final et Demo restent à valider.

La navigation aller-retour a été testée avec `AAL` et `Has News = true`. Le tableau et la vue principale ont conservé les 115 séances et 176 actualités filtrées.

Les captures locales de la vue principale et de la page de détail figurent dans `docs/captures/Pipeline ELK Screens/07_kibana_dashboard_overview.png` et `docs/captures/Pipeline ELK Screens/08_kibana_company_details.png`. `docs/captures/Pipeline ELK Screens/09_kibana_interactive_filter.png` illustre le filtrage. Pour la vidéo, montrer le changement simultané des KPI et des courbes au filtrage, puis ouvrir le détail par entreprise.
