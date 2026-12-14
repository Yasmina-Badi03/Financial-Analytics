"""Créer et exporter le dashboard Financial Analytics avec les API Kibana 8.17."""

import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener
from uuid import NAMESPACE_URL, uuid4, uuid5


CONTEXTS = ("development", "final", "demo")
PROJECT = Path(__file__).resolve().parents[1]
EXPORTS = PROJECT / "dashboards" / "kibana"
OPENER = build_opener(ProxyHandler({}))
QUERY = {"query": "", "language": "kuery"}
GREEN, GRAY, RED, BLUE = "#158060", "#747F90", "#C5444D", "#2365A7"
CARD = "#F4F6F9"
COMPANY_COLORS = {"A": "#26598D", "AAL": "#B46324", "AAOI": "#7761A5", "AAP": "#238B86", "ABBV": "#AA5479"}


def compact(data):
    """Encoder les attributs JSON sérialisés des Saved Objects."""
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"))


def api(base, path, method="GET", body=None, content_type="application/json"):
    # Partager le délai HTTP et l'en-tête anti-CSRF pour les API locales.
    if body is not None and not isinstance(body, bytes):
        body = compact(body).encode("utf-8")
    req = Request(base + path, method=method, data=body, headers={"kbn-xsrf": "financial-analytics", "Content-Type": content_type})
    try:
        with OPENER.open(req, timeout=35) as response:
            return response.read()
    except HTTPError as error:
        detail = error.read(1600).decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {path}, HTTP {error.code} : {detail}") from error


def saved_id(context, name):
    """Garder une identité stable par contexte et par panneau pour éviter les copies."""
    return str(uuid5(NAMESPACE_URL, f"ensaj:financial-analytics:kibana:{context}:{name}"))


def view_reference(name, view_id):
    return {"type": "index-pattern", "name": name, "id": view_id}


def inspect_sources(kibana, elastic, alias):
    # Réutiliser uniquement la Data View exacte du contexte et vérifier le schéma réel.
    status = json.loads(api(kibana, "/api/status"))
    version = status["version"]["number"]
    if not version.startswith("8.17.") or status["status"]["overall"]["level"] != "available":
        raise RuntimeError(f"Kibana 8.17 disponible requis, version constatée {version}.")
    views = json.loads(api(kibana, "/api/data_views"))["data_view"]
    matches = [view for view in views if view["title"] == alias]
    if len(matches) != 1:
        raise RuntimeError(f"Une Data View existante pour le titre exact {alias} est requise.")
    view_id = matches[0]["id"]
    view = json.loads(api(kibana, f"/api/data_views/data_view/{view_id}"))["data_view"]
    if view["timeFieldName"] != "date":
        raise RuntimeError("Le champ temporel de la Data View doit être date.")

    mappings = json.loads(api(elastic, f"/{alias}/_mapping"))
    required = {
        "date": "date", "symbol": "keyword", "market_direction": "keyword", "has_news": "boolean",
        "close": "double", "daily_return_pct": "double", "avg_sentiment_score": "double", "avg_confidence": "double",
        **{name: "long" for name in ("volume", "news_count", "positive_count", "neutral_count", "negative_count")},
    }
    for index in mappings.values():
        properties = index["mappings"]["properties"]
        if any(properties.get(field, {}).get("type") != kind for field, kind in required.items()):
            raise RuntimeError(f"Mapping incompatible pour {alias}.")

    # Enregistrer les dates réellement présentes et vérifier les agrégations utilisées.
    result = json.loads(api(elastic, f"/{alias}/_search?allow_partial_search_results=false", "POST", {
        "size": 0, "track_total_hits": True,
        "aggs": {
            "start": {"min": {"field": "date", "format": "yyyy-MM-dd"}},
            "end": {"max": {"field": "date", "format": "yyyy-MM-dd"}},
            "companies": {"terms": {"field": "symbol", "size": 20}},
            "directions": {"terms": {"field": "market_direction", "size": 3}},
            "with_news": {"filter": {"term": {"has_news": True}}},
            **{name: {"sum": {"field": name}} for name in ("news_count", "positive_count", "neutral_count", "negative_count")},
        },
    }))
    total, stats = result["hits"]["total"], result["aggregations"]
    if not total["value"] or total["relation"] != "eq" or result["timed_out"]:
        raise RuntimeError(f"Agrégats incomplets ou alias vide : {alias}.")
    start = stats["start"]["value_as_string"] + "T00:00:00.000Z"
    end = stats["end"]["value_as_string"] + "T23:59:59.999Z"
    print(f"{view['name']} | {total['value']} observations | {int(stats['news_count']['value'])} actualités")
    print(f"Période : {start} au {end}")
    return view_id, start, end


def numeric(operation, field, label, decimals=0):
    # Les rendements Gold sont déjà en pourcentage. Le format ne multiplie pas la valeur.
    spec = {
        "operationType": operation, "sourceField": field, "label": label, "customLabel": True,
        "dataType": "number", "isBucketed": False, "scale": "ratio",
        "params": {"format": {"id": "number", "params": {"decimals": decimals}}},
    }
    if operation == "average":
        spec["params"]["emptyAsNull"] = True
    return spec


def company_dimension(sort_column, size=15):
    return {
        "operationType": "terms", "sourceField": "symbol", "label": "Company", "dataType": "string",
        "isBucketed": True, "scale": "ordinal", "customLabel": True,
        "params": {"size": size, "orderBy": {"type": "column", "columnId": sort_column},
                   "orderDirection": "desc", "otherBucket": False, "missingBucket": False},
    }


def lens(context, key, title, view_id, kind, columns, visualization, description, query=""):
    # Construire un panneau Lens par référence vers la Data View existante.
    layer = "finance"
    return {
        "type": "lens", "id": saved_id(context, key), "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "8.9.0",
        "attributes": {
            "title": title, "description": description, "visualizationType": kind,
            "state": {
                "datasourceStates": {"formBased": {"layers": {layer: {
                    "columnOrder": list(columns), "columns": columns, "incompleteColumns": {}, "sampling": 1,
                }}}, "textBased": {"layers": {}}},
                "adHocDataViews": {}, "internalReferences": [], "filters": [],
                "query": {"language": "kuery", "query": query}, "visualization": visualization,
            },
        },
        "references": [view_reference(f"indexpattern-datasource-layer-{layer}", view_id)],
    }


def metric(context, key, title, view_id, operation, field, description):
    return lens(context, key, title, view_id, "lnsMetric", {"value": numeric(operation, field, " ")}, {
        "layerId": "finance", "layerType": "data", "metricAccessor": "value", "color": CARD,
        "valuesTextAlign": "left",
    }, description)


def xy(context, key, title, view_id, field, label, description, query="", bar=False, interval="1d"):
    # Utiliser les séances effectives pour les prix et les valeurs disponibles pour les moyennes.
    columns = {"company": company_dimension("value")}
    if not bar:
        columns["session"] = {
            "operationType": "date_histogram", "sourceField": "date", "label": "Trading date", "customLabel": True,
            "dataType": "date", "isBucketed": True, "scale": "interval",
            "params": {"interval": interval, "includeEmptyRows": False, "dropPartials": False},
        }
    columns["value"] = numeric("sum" if bar else "average", field, label, 0 if bar else 2)
    series_type = "bar_stacked" if bar else "line"
    layer = {
        "layerId": "finance", "layerType": "data", "seriesType": series_type,
        "xAccessor": "company" if bar else "session", "accessors": ["value"],
    }
    # Lens utilise la dimension de ventilation pour affecter une couleur à chaque symbole.
    layer["splitAccessor"] = "company"
    layer["colorMapping"] = {
        "paletteId": "eui_amsterdam_color_blind", "colorMode": {"type": "categorical"},
        "assignments": [{"rule": {"type": "matchExactly", "values": [symbol]},
                         "color": {"type": "colorCode", "colorCode": color}, "touched": True}
                        for symbol, color in COMPANY_COLORS.items()],
        "specialAssignments": [{"rule": {"type": "other"}, "color": {"type": "loop"}, "touched": False}],
    }
    state = {
        "layers": [layer], "preferredSeriesType": series_type, "fittingFunction": "None",
        "legend": {"isVisible": not bar, "position": "right", "legendSize": "medium"}, "valueLabels": "hide",
        "axisTitlesVisibilitySettings": {"x": not bar, "yLeft": True, "yRight": False},
    }
    return lens(context, key, title, view_id, "lnsXY", columns, state, description, query)


def table(context, view_id):
    columns = {
        "company": company_dimension("observations"),
        "observations": numeric("count", "___records___", "Observations"),
        "close": numeric("average", "close", "Avg. Close", 2),
        "return": numeric("average", "daily_return_pct", "Avg. Return (%)", 2),
        "volume": numeric("sum", "volume", "Traded Volume"),
        "news": numeric("sum", "news_count", "News"),
        "sentiment": numeric("average", "avg_sentiment_score", "Avg. Sentiment", 3),
        "confidence": numeric("average", "avg_confidence", "Avg. Confidence", 2),
    }
    return lens(context, "table", "Company Summary", view_id, "lnsDatatable", columns, {
        "layerId": "finance", "layerType": "data",
        "columns": [{"columnId": name, "isTransposed": False, "isMetric": name != "company"} for name in columns],
    }, "Return averages exclude unavailable returns. Sentiment and confidence average news-bearing sessions.")


def vega(context, key, title, alias, aggs, property_path, chart, description):
    # La requête intègre les filtres et le sélecteur temporel du dashboard Kibana.
    # Garder une marge verticale sous le SVG. Kibana 8.17 signale la largeur adaptative avec cette hauteur manuelle.
    spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "width": "container", "height": 188,
        "autosize": {"type": "none", "contains": "padding"},
        "padding": {"left": 10, "top": 4, "right": 10, "bottom": 25},
        "config": {"kibana": {"renderer": "svg", "hideWarnings": True}, "view": {"stroke": None},
                   "axis": {"labelFontSize": 11, "titleFontSize": 11, "gridColor": "#E8EDF3"},
                   "legend": {"labelFontSize": 11, "titleFontSize": 11}},
        "data": {"url": {"%context%": True, "%timefield%": "date", "index": alias,
                         "body": {"size": 0, "aggs": aggs}}, "format": {"property": property_path}},
        **chart,
    }
    return {
        "type": "visualization", "id": saved_id(context, key), "coreMigrationVersion": "8.8.0",
        "typeMigrationVersion": "8.0.0", "references": [],
        "attributes": {
            "title": title, "description": description, "version": 1, "uiStateJSON": "{}",
            "kibanaSavedObjectMeta": {"searchSourceJSON": "{}"},
            "visState": compact({"title": title, "type": "vega", "params": {"spec": compact(spec)}, "aggs": []}),
        },
    }


def coverage(context, view_id):
    # Le dénominateur est le nombre de séances, même lorsqu'elles ont plusieurs actualités.
    expression = "count(kql='has_news: true') / count()"
    dimensions = {"dataType": "number", "isBucketed": False, "scale": "ratio", "customLabel": True}
    columns = {
        "covered": {**numeric("count", "___records___", "With news"), "filter": {"language": "kuery", "query": "has_news: true"}},
        "total": numeric("count", "___records___", "Observations"),
        "fraction": {**dimensions, "operationType": "math", "label": "Coverage fraction", "references": ["covered", "total"],
                     "params": {"tinymathAst": {"type": "function", "name": "divide", "args": ["covered", "total"]}}},
        "value": {**dimensions, "operationType": "formula", "label": " ", "references": ["fraction"],
                  "params": {"formula": expression, "format": {"id": "percent", "params": {"decimals": 2}}}},
    }
    return lens(context, "coverage", "News Coverage (%)", view_id, "lnsMetric", columns,
                {"layerId": "finance", "layerType": "data", "metricAccessor": "value", "color": CARD,
                 "valuesTextAlign": "left"},
                "Share of financial observations with at least one news item.")


def donut_chart(category, measure, labels, transforms):
    # Garder les couleurs sémantiques et réserver les étiquettes aux parts assez larges.
    tooltip = [{"field": category, "type": "nominal"},
               {"field": measure, "type": "quantitative", "format": ",d"},
               {"field": "share", "type": "quantitative", "title": "Share", "format": ".1%"}]
    return {
        "transform": transforms + [
            {"joinaggregate": [{"op": "sum", "field": measure, "as": "total"}]},
            {"calculate": f"datum['{measure}'] / datum.total", "as": "share"},
            {"calculate": f"indexof({compact(labels)}, datum['{category}'])", "as": "slice_order"},
        ],
        "encoding": {
            "theta": {"field": measure, "type": "quantitative", "stack": True},
            "order": {"field": "slice_order", "type": "quantitative"}, "tooltip": tooltip,
        },
        "layer": [
            {"mark": {"type": "arc", "innerRadius": 29, "outerRadius": 68, "stroke": "white", "strokeWidth": 1},
             "encoding": {"color": {"field": category, "type": "nominal",
                                    "scale": {"domain": labels, "range": [GREEN, GRAY, RED]},
                                    "legend": {"orient": "bottom", "title": None, "columns": 3, "offset": 6}}}},
            {"mark": {"type": "text", "radius": 50, "fontSize": 11, "fontWeight": 600, "color": "white"},
             "encoding": {"text": {"condition": {"test": "datum.share >= 0.065", "field": "share",
                                                "type": "quantitative", "format": ".1%"}, "value": ""}}},
        ],
    }


def direction_donut(context, alias):
    aggs = {"directions": {"terms": {"field": "market_direction", "size": 3}}}
    return vega(context, "directions", "Market Direction Distribution", alias, aggs,
                "aggregations.directions.buckets", donut_chart("Direction", "Sessions", ["Up", "Stable", "Down"], [
                    {"calculate": "datum.key == 'up' ? 'Up' : datum.key == 'down' ? 'Down' : 'Stable'", "as": "Direction"},
                    {"calculate": "datum.doc_count", "as": "Sessions"},
                ]), "Trading sessions with an available market direction.")


def sentiment_donut(context, alias):
    labels = ["Positive", "Neutral", "Negative"]
    aggs = {"rows": {"filters": {"filters": [{"match_all": {}}]},
                     "aggs": {label: {"sum": {"field": f"{label.lower()}_count"}} for label in labels}}}
    transforms = [{"calculate": f"datum.{label}.value", "as": label} for label in labels]
    transforms += [{"fold": labels, "as": ["Sentiment", "News"]}, {"filter": "datum.News > 0"}]
    return vega(context, "sentiment-share", "Sentiment Distribution", alias, aggs, "aggregations.rows.buckets",
                donut_chart("Sentiment", "News", labels, transforms), "Sum of individual positive, neutral and negative news counts.")


def sentiment_vs_return(context, alias):
    # Rapprocher les mesures de la même séance et agréger toutes les paires, par tranche de score.
    aggs = {"paired": {"filter": {"bool": {"filter": [
        {"term": {"has_news": True}}, {"exists": {"field": "avg_sentiment_score"}},
        {"exists": {"field": "daily_return_pct"}},
    ]}}, "aggs": {"bins": {
        "histogram": {"field": "avg_sentiment_score", "interval": 0.2, "min_doc_count": 1},
        "aggs": {"mean_return": {"avg": {"field": "daily_return_pct"}}},
    }}}}
    return vega(context, "relationship", "Sentiment vs. Daily Return", alias, aggs, "aggregations.paired.bins.buckets", {
        "padding": {"left": 54, "top": 8, "right": 86, "bottom": 38},
        "mark": {"type": "circle", "color": BLUE, "opacity": 0.77},
        "encoding": {
            "x": {"field": "key", "type": "quantitative", "title": "Sentiment bin (width 0.2)",
                  "scale": {"domain": [-1.1, 1.1]}, "axis": {"format": ".1f", "tickCount": 9}},
            "y": {"field": "mean_return.value", "type": "quantitative", "title": "Mean daily return (%)"},
            "size": {"field": "doc_count", "type": "quantitative", "title": "Sessions", "scale": {"range": [45, 380]},
                     "legend": {"orient": "right", "tickCount": 3, "format": ",d", "offset": 9}},
            "tooltip": [
                {"field": "key", "type": "quantitative", "title": "Bin lower bound", "format": ".1f"},
                {"field": "mean_return.value", "type": "quantitative", "title": "Mean daily return (%)", "format": ".3f"},
                {"field": "doc_count", "type": "quantitative", "title": "Sessions", "format": ",d"},
            ],
        },
    }, "Descriptive association for matched sessions. Average return per sentiment bin, weighted visually by session count.")


def dashboard(context, view_id, start, end):
    # Réserver la vue principale aux KPI et aux graphiques, puis placer le tableau sur sa propre page.
    alias = f"financial-daily-analysis-{context}"
    suffix = "" if context == "development" else f" - {context.title()}"
    specs = [
        (metric(context, "observations", "Total Financial Observations", view_id, "count", "___records___", "One observation per company and trading session."), 0, 0, 10, 4),
        (metric(context, "companies", "Companies Analyzed", view_id, "unique_count", "symbol", "Distinct companies in the selected period."), 10, 0, 10, 4),
        (metric(context, "total-news", "Total Financial News", view_id, "sum", "news_count", "Sum of individual news items across the selected sessions."), 20, 0, 10, 4),
        (coverage(context, view_id), 30, 0, 10, 4),
        (dashboard_link(context, "company-details", "Company details" + suffix), 40, 0, 8, 4),
        (xy(context, "close", "Stock Price Evolution", view_id, "close", "Close (USD)", "Closing price per company and trading day."), 0, 4, 24, 9),
        (xy(context, "daily-return", "Daily Return Evolution", view_id, "daily_return_pct", "Return (%)", "Close-to-close return by company. Missing returns are omitted.", "daily_return_pct: *"), 24, 4, 24, 9),
        (direction_donut(context, alias), 0, 13, 14, 9),
        (sentiment_donut(context, alias), 14, 13, 14, 9),
        (xy(context, "news-company", "News Volume by Company", view_id, "news_count", "News items", "Total news count for each company.", bar=True), 28, 13, 20, 9),
        (xy(context, "sentiment-trend", "Sentiment Evolution", view_id, "avg_sentiment_score", "Sentiment", "Mean session sentiment by company and week.", "has_news: true", interval="1w"), 0, 22, 24, 9),
        (sentiment_vs_return(context, alias), 24, 22, 24, 9),
    ]
    details_specs = [(table(context, view_id), 0, 0, 48, 13),
                     (dashboard_link(context, "dashboard", "Dashboard overview" + suffix), 0, 13, 48, 2)]
    main = dashboard_page(context, "dashboard", "Financial Analytics Dashboard" + suffix, specs,
                          view_id, start, end)
    details = dashboard_page(context, "company-details", "Financial Analytics - Company Details" + suffix,
                             details_specs, view_id, start, end)
    return [main, details], [obj for obj, *_ in specs + details_specs] + [main, details]


def dashboard_link(context, target, title):
    # Utiliser la navigation native avec transmission de la période et des filtres.
    link_id = saved_id(context, f"link-{target}")
    name = f"link_{link_id}_dashboard"
    return {
        "type": "links", "id": link_id,
        "attributes": {"title": title, "layout": "horizontal", "links": [{
            "id": link_id, "type": "dashboardLink", "order": 0, "label": title, "destinationRefName": name,
            "options": {"useCurrentDateRange": True, "useCurrentFilters": True, "openInNewTab": False},
        }]},
        "references": [{"type": "dashboard", "id": saved_id(context, target), "name": name}],
    }


def dashboard_page(context, key, title, specs, view_id, start, end):
    # Conserver les références des visualisations et la grille native de Kibana.
    panels, references = [], []
    for obj, x, y, width, height in specs:
        panel_id = obj["id"]
        name = f"panel_{panel_id}"
        config = {"hidePanelTitles": True} if obj["type"] == "links" else {}
        panels.append({"type": obj["type"], "panelIndex": panel_id, "panelRefName": name, "embeddableConfig": config,
                       "gridData": {"x": x, "y": y, "w": width, "h": height, "i": panel_id}})
        references.append({"type": obj["type"], "id": obj["id"], "name": f"{panel_id}:{name}"})

    # Les sélections de société et de présence restent vides par défaut.
    controls = {}
    for order, (field, label) in enumerate((("symbol", "Company"), ("has_news", "Has News"))):
        control_id = saved_id(context, f"control-{field}")
        controls[control_id] = {
            "type": "optionsListControl", "order": order, "grow": False, "width": "medium",
            "explicitInput": {"fieldName": field, "title": label, "selectedOptions": [], "searchTechnique": "exact",
                              "singleSelect": field == "has_news", "sort": {"by": "_key", "direction": "asc"}},
        }
        references.append(view_reference(f"controlGroup_{control_id}:optionsListControlDataView", view_id))
    return {
        "type": "dashboard", "id": saved_id(context, key),
        "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "10.2.0", "references": references,
        "attributes": {
            "title": title, "description": f"Financial Analytics | {context.title()} | Trading sessions and financial news.",
            "timeRestore": True, "timeFrom": start, "timeTo": end,
            "refreshInterval": {"pause": True, "value": 0}, "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": compact({"query": QUERY, "filter": []})},
            "optionsJSON": compact({"useMargins": True, "hidePanelTitles": False, "syncColors": False,
                                    "syncCursor": True, "syncTooltips": False}),
            "panelsJSON": compact(panels),
            "controlGroupInput": {
                "chainingSystem": "HIERARCHICAL", "controlStyle": "oneLine", "showApplySelections": False,
                "ignoreParentSettingsJSON": compact({"ignoreFilters": False, "ignoreQuery": False,
                                                     "ignoreTimerange": False, "ignoreValidations": False}),
                "panelsJSON": compact(controls),
            },
        },
    }


def import_dashboard(kibana, definitions, objects, update_layout):
    # Vérifier les identifiants et ne remplacer que les objets du contexte explicitement demandé.
    keys = [{"type": obj["type"], "id": obj["id"]} for obj in objects]
    found = json.loads(api(kibana, "/api/saved_objects/_bulk_get", "POST", keys))["saved_objects"]
    errors = [obj for obj in found if "error" in obj and obj["error"].get("statusCode") != 404]
    if errors or len(found) != len(keys):
        raise RuntimeError(f"Impossible de vérifier les identifiants des Saved Objects : {errors}")
    existing = {(obj["type"], obj["id"]): obj for obj in found if "error" not in obj}
    planned = {(obj["type"], obj["id"]): obj["attributes"]["title"] for obj in objects}
    additions = {("dashboard", definitions[1]["id"])} | {key for key in planned if key[0] == "links"}
    if any(planned[key] != obj["attributes"]["title"] for key, obj in existing.items()):
        raise RuntimeError("Collision d’identifiants avec un Saved Object d’un autre titre.")
    if existing and set(existing) == set(planned) and not update_layout:
        print("Dashboards et panneaux déjà présents. Export de la version enregistrée.")
        return
    if existing and (not update_layout or set(planned) - additions - existing.keys()):
        raise RuntimeError("Ensemble de Saved Objects incomplet. La mise à jour requiert les objets d’origine.")

    # Garder la période, la recherche et l'état enregistré des contrôles lors d'une refonte.
    for definition in definitions:
        title = definition["attributes"]["title"]
        query = urlencode({"type": "dashboard", "search_fields": "title", "search": f'"{title}"', "per_page": 100})
        found_titles = json.loads(api(kibana, "/api/saved_objects/_find?" + query))["saved_objects"]
        if any(obj["id"] != definition["id"] and obj["attributes"]["title"].casefold() == title.casefold()
               for obj in found_titles):
            raise RuntimeError(f"Un autre dashboard porte déjà le titre {title}.")
        previous = existing.get(("dashboard", definition["id"]))
        if previous:
            for field in ("timeRestore", "timeFrom", "timeTo", "refreshInterval", "kibanaSavedObjectMeta", "controlGroupInput"):
                if field in previous["attributes"]:
                    definition["attributes"][field] = previous["attributes"][field]

    # Importer avec conservation des identifiants et écrasement limité au manifeste vérifié.
    ndjson = ("\n".join(compact(obj) for obj in objects) + "\n").encode("utf-8")
    boundary = uuid4().hex
    prefix = f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="financial-dashboard.ndjson"\r\nContent-Type: application/ndjson\r\n\r\n'
    body = prefix.encode("ascii") + ndjson + f"\r\n--{boundary}--\r\n".encode("ascii")
    overwrite = "true" if existing and update_layout else "false"
    result = json.loads(api(kibana, f"/api/saved_objects/_import?overwrite={overwrite}", "POST", body,
                            f"multipart/form-data; boundary={boundary}"))
    if result.get("success") is not True or result.get("successCount") != len(objects):
        raise RuntimeError(f"Import incomplet : {compact(result.get('errors', result))}")
    print(f"Import Kibana confirmé : {result['successCount']} Saved Objects.")


def export_dashboard(kibana, context, definitions, objects, view_id):
    # Exporter la version réellement enregistrée, avec les références résolues par Kibana.
    raw = api(kibana, "/api/saved_objects/_export", "POST", {
        "objects": [{"type": "dashboard", "id": obj["id"]} for obj in definitions],
        "includeReferencesDeep": True, "excludeExportDetails": True,
    })
    contents = [json.loads(line) for line in raw.splitlines() if line.strip()]
    expected = {(obj["type"], obj["id"]) for obj in objects} | {("index-pattern", view_id)}
    if expected != {(obj["type"], obj["id"]) for obj in contents}:
        raise RuntimeError("L’export Kibana ne contient pas les références attendues.")
    EXPORTS.mkdir(parents=True, exist_ok=True)
    target = EXPORTS / f"financial-analytics-{context}.ndjson"
    target.write_bytes(raw)
    print(f"Export : {target.relative_to(PROJECT)} ({len(contents)} objets)")
    for obj in definitions:
        print(f"{obj['attributes']['title']} : {kibana}/app/dashboards#/view/{obj['id']}")


def main():
    # Choisir un contexte indépendant et réutiliser les deux services locaux.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", choices=CONTEXTS, default="development")
    parser.add_argument("--kibana", default="http://localhost:5601")
    parser.add_argument("--elasticsearch", default="http://localhost:9200")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--export-only", action="store_true")
    mode.add_argument("--update-layout", action="store_true", help="Appliquer la présentation aux objets existants du projet.")
    args = parser.parse_args()
    context = args.context
    kibana, elastic = args.kibana.rstrip("/"), args.elasticsearch.rstrip("/")
    view_id, start, end = inspect_sources(kibana, elastic, f"financial-daily-analysis-{context}")
    definitions, objects = dashboard(context, view_id, start, end)
    if not args.export_only:
        import_dashboard(kibana, definitions, objects, args.update_layout)
    export_dashboard(kibana, context, definitions, objects, view_id)


if __name__ == "__main__":
    main()
