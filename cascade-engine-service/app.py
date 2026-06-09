"""
CascadeWatch — Cascade Engine Service

Modelo heurístico de propagação de efeitos em cadeia.
Consome: cascade.event.new
Produz:  cascade.depth.computed

Para cada evento, gera até 3 níveis de profundidade de efeitos.
Cada efeito tem: título, domínio, probabilidade, severidade estimada,
regiões impactadas e janela temporal.

A base de conhecimento (EFFECT_GRAPH) mapeia
(domain_origem, severity) → lista de efeitos possíveis.
"""

import os, json, threading, datetime, uuid
import pika
from flask import Flask, request, jsonify
from pymongo import MongoClient, DESCENDING
from bson import ObjectId

app = Flask(__name__)

MONGO_URI     = os.getenv("MONGO_URI",     "mongodb://cascade-db:27017/cascade")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))

mongo       = MongoClient(MONGO_URI)
db          = mongo["cascade"]
effects_col = db["effects"]

# ─── Base de Conhecimento de Efeitos ─────────────────────────────────────────
# Estrutura: domain → severity_tier → lista de efeitos possíveis
# Cada efeito: { title, domain, base_probability, regions, time_window_days }

EFFECT_GRAPH = {
    "geopolitical": {
        "high_critical": [
            {"title": "Aumento do preço do petróleo",
             "domain": "economic", "base_probability": 88,
             "regions": ["Global", "Western Europe", "East Asia"],
             "time_window_days": [1, 14]},
            {"title": "Interrupção de rotas marítimas comerciais",
             "domain": "economic", "base_probability": 75,
             "regions": ["Middle East", "South Asia", "East Asia"],
             "time_window_days": [1, 30]},
            {"title": "Crise de refugiados e deslocamento em massa",
             "domain": "humanitarian", "base_probability": 70,
             "regions": ["Eastern Europe", "Middle East", "Sub-Saharan Africa"],
             "time_window_days": [7, 90]},
            {"title": "Tensões diplomáticas entre grandes potências",
             "domain": "geopolitical", "base_probability": 65,
             "regions": ["Global"],
             "time_window_days": [1, 60]},
            {"title": "Sanções econômicas internacionais",
             "domain": "economic", "base_probability": 60,
             "regions": ["Global"],
             "time_window_days": [7, 45]},
            {"title": "Corrida armamentista regional",
             "domain": "geopolitical", "base_probability": 45,
             "regions": ["Middle East", "Eastern Europe", "East Asia"],
             "time_window_days": [30, 365]},
        ],
        "low_medium": [
            {"title": "Tensões diplomáticas bilaterais",
             "domain": "geopolitical", "base_probability": 55,
             "regions": ["Global"], "time_window_days": [1, 30]},
            {"title": "Volatilidade moderada nos mercados",
             "domain": "economic", "base_probability": 50,
             "regions": ["Global"], "time_window_days": [1, 7]},
        ],
    },
    "economic": {
        "high_critical": [
            {"title": "Crise de liquidez bancária",
             "domain": "economic", "base_probability": 72,
             "regions": ["North America", "Western Europe", "East Asia"],
             "time_window_days": [1, 30]},
            {"title": "Desvalorização de moedas emergentes",
             "domain": "economic", "base_probability": 80,
             "regions": ["South America", "Sub-Saharan Africa", "South Asia"],
             "time_window_days": [1, 60]},
            {"title": "Desemprego em massa e protestos sociais",
             "domain": "humanitarian", "base_probability": 65,
             "regions": ["Global"], "time_window_days": [30, 180]},
            {"title": "Colapso de cadeias de suprimento globais",
             "domain": "economic", "base_probability": 60,
             "regions": ["East Asia", "North America", "Western Europe"],
             "time_window_days": [7, 90]},
            {"title": "Instabilidade política em países devedores",
             "domain": "geopolitical", "base_probability": 55,
             "regions": ["South America", "Sub-Saharan Africa"],
             "time_window_days": [30, 365]},
        ],
        "low_medium": [
            {"title": "Ajuste das taxas de juros pelos bancos centrais",
             "domain": "economic", "base_probability": 70,
             "regions": ["Global"], "time_window_days": [1, 30]},
            {"title": "Queda moderada no consumo global",
             "domain": "economic", "base_probability": 55,
             "regions": ["Global"], "time_window_days": [7, 60]},
        ],
    },
    "environmental": {
        "high_critical": [
            {"title": "Escassez de alimentos e crise alimentar",
             "domain": "humanitarian", "base_probability": 78,
             "regions": ["Sub-Saharan Africa", "South Asia", "Middle East"],
             "time_window_days": [30, 180]},
            {"title": "Migrações climáticas em larga escala",
             "domain": "humanitarian", "base_probability": 70,
             "regions": ["Global"], "time_window_days": [90, 730]},
            {"title": "Colapso de infraestrutura energética",
             "domain": "economic", "base_probability": 65,
             "regions": ["North America", "Western Europe"],
             "time_window_days": [1, 30]},
            {"title": "Surtos de doenças infecciosas",
             "domain": "humanitarian", "base_probability": 60,
             "regions": ["South Asia", "Sub-Saharan Africa", "Southeast Asia"],
             "time_window_days": [14, 120]},
            {"title": "Tensões geopolíticas por recursos naturais",
             "domain": "geopolitical", "base_probability": 55,
             "regions": ["Middle East", "Central Asia", "Arctic"],
             "time_window_days": [60, 365]},
        ],
        "low_medium": [
            {"title": "Aumento dos custos de seguro climático",
             "domain": "economic", "base_probability": 65,
             "regions": ["Global"], "time_window_days": [30, 180]},
            {"title": "Pressão por acordos climáticos internacionais",
             "domain": "geopolitical", "base_probability": 50,
             "regions": ["Global"], "time_window_days": [60, 365]},
        ],
    },
    "humanitarian": {
        "high_critical": [
            {"title": "Sobrecarga dos sistemas de saúde",
             "domain": "humanitarian", "base_probability": 75,
             "regions": ["Global"], "time_window_days": [7, 90]},
            {"title": "Instabilidade política interna",
             "domain": "geopolitical", "base_probability": 65,
             "regions": ["Global"], "time_window_days": [30, 365]},
            {"title": "Colapso de serviços públicos essenciais",
             "domain": "humanitarian", "base_probability": 60,
             "regions": ["Sub-Saharan Africa", "South Asia"],
             "time_window_days": [7, 180]},
        ],
        "low_medium": [
            {"title": "Aumento da demanda por ajuda humanitária",
             "domain": "humanitarian", "base_probability": 70,
             "regions": ["Global"], "time_window_days": [1, 30]},
        ],
    },
    "technological": {
        "high_critical": [
            {"title": "Ataques cibernéticos a infraestrutura crítica",
             "domain": "technological", "base_probability": 70,
             "regions": ["Global"], "time_window_days": [1, 30]},
            {"title": "Interrupção de serviços financeiros digitais",
             "domain": "economic", "base_probability": 65,
             "regions": ["Global"], "time_window_days": [1, 14]},
            {"title": "Espionagem industrial e roubo de propriedade intelectual",
             "domain": "technological", "base_probability": 55,
             "regions": ["North America", "Western Europe", "East Asia"],
             "time_window_days": [30, 365]},
        ],
        "low_medium": [
            {"title": "Regulações emergenciais de tecnologia",
             "domain": "geopolitical", "base_probability": 60,
             "regions": ["Global"], "time_window_days": [7, 90]},
        ],
    },
}

# Efeitos de depth 2 e 3 derivam do domínio do efeito anterior
# com probabilidade decrescente por profundidade
DEPTH_DECAY = {1: 1.0, 2: 0.65, 3: 0.40}


def severity_tier(severity: str) -> str:
    return "high_critical" if severity in ("high", "critical") else "low_medium"


def generate_effects(domain: str, severity: str, depth: int, parent_id: str) -> list:
    """Gera lista de efeitos para um dado domínio/severidade no depth especificado."""
    tier    = severity_tier(severity)
    decay   = DEPTH_DECAY.get(depth, 0.3)
    effects = []

    candidates = EFFECT_GRAPH.get(domain, {}).get(tier, [])
    # Fallback: se domínio não tem mapeamento nesse tier, usa high_critical genérico
    if not candidates:
        candidates = EFFECT_GRAPH.get(domain, {}).get("high_critical", [])

    # Seleciona até 4 efeitos (depth 1), 3 (depth 2), 2 (depth 3)
    max_effects = {1: 4, 2: 3, 3: 2}.get(depth, 2)
    for candidate in candidates[:max_effects]:
        adjusted_prob = round(candidate["base_probability"] * decay)
        # Severidade propagada diminui por profundidade
        prop_severity = severity if depth == 1 else (
            "high" if severity == "critical" and depth == 2 else
            "medium" if depth == 2 else "low"
        )
        effects.append({
            "effect_id":       str(uuid.uuid4()),
            "parent_id":       parent_id,
            "depth":           depth,
            "title":           candidate["title"],
            "domain":          candidate["domain"],
            "probability":     adjusted_prob,
            "severity":        prop_severity,
            "regions_impacted": candidate["regions"],
            "time_window_days": candidate["time_window_days"],
        })
    return effects


def compute_cascade(event: dict) -> list:
    """
    Propaga a cadeia completa de efeitos para um evento.
    Retorna lista plana de todos os efeitos (depth 1, 2, 3).
    """
    all_effects = []

    # Depth 1: efeitos diretos do evento inicial
    d1_effects = generate_effects(
        event["domain"], event["severity"], depth=1, parent_id=event["event_id"]
    )
    all_effects.extend(d1_effects)

    # Depth 2: efeitos dos efeitos de depth 1
    for d1 in d1_effects:
        d2_effects = generate_effects(
            d1["domain"], d1["severity"], depth=2, parent_id=d1["effect_id"]
        )
        all_effects.extend(d2_effects)

        # Depth 3: efeitos terciários
        for d2 in d2_effects:
            d3_effects = generate_effects(
                d2["domain"], d2["severity"], depth=3, parent_id=d2["effect_id"]
            )
            all_effects.extend(d3_effects)

    return all_effects


# ─── RabbitMQ Consumer ────────────────────────────────────────────────────────
def publish(routing_key: str, payload: dict):
    try:
        conn = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
        ch = conn.channel()
        ch.exchange_declare(exchange="cascadewatch", exchange_type="topic", durable=True)
        ch.basic_publish(
            exchange="cascadewatch", routing_key=routing_key,
            body=json.dumps(payload),
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        )
        conn.close()
    except Exception as e:
        print(f"[WARN] RabbitMQ publish: {e}")


def start_consumer():
    try:
        conn = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
        ch = conn.channel()
        ch.exchange_declare(exchange="cascadewatch", exchange_type="topic", durable=True)
        q = ch.queue_declare(queue="cascade-engine-queue", durable=True)

        ch.queue_bind(exchange="cascadewatch", queue=q.method.queue,
                      routing_key="cascade.event.new")

        def callback(ch, method, properties, body):
            try:
                event  = json.loads(body)
                effects = compute_cascade(event)

                # Persiste todos os efeitos vinculados ao event_id
                docs = [{**e, "event_id": event["event_id"],
                          "computed_at": datetime.datetime.utcnow().isoformat()}
                        for e in effects]
                if docs:
                    effects_col.insert_many(docs)

                print(f"[CASCADE] event={event['event_id']} → {len(effects)} efeitos gerados")

                # Publica para Domain Analyzer
                publish("cascade.depth.computed", {
                    "event_id":      event["event_id"],
                    "event_title":   event["title"],
                    "event_domain":  event["domain"],
                    "event_severity": event["severity"],
                    "event_region":  event["region"],
                    "total_effects": len(effects),
                    "computed_at":   datetime.datetime.utcnow().isoformat(),
                })
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                print(f"[ERROR] Cascade consumer: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag)

        ch.basic_qos(prefetch_count=1)
        ch.basic_consume(queue=q.method.queue, on_message_callback=callback)
        print("[CASCADE] Consumer iniciado")
        ch.start_consuming()
    except Exception as e:
        print(f"[WARN] RabbitMQ consumer start: {e}")


# ─── REST API ─────────────────────────────────────────────────────────────────
def to_json(doc: dict) -> dict:
    doc["_id"] = str(doc["_id"])
    return doc


def ok(data, status=200):  return jsonify({"success": True,  "data": data}), status
def err(msg, status=400):  return jsonify({"success": False, "error": msg}),  status


@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "cascade-engine-service"})


@app.route("/cascade/<event_id>", methods=["GET"])
def get_cascade(event_id):
    """Retorna a cadeia completa de efeitos agrupados por profundidade."""
    docs = [to_json(d) for d in effects_col.find({"event_id": event_id})]
    if not docs:
        return err("Nenhum efeito encontrado para este evento", 404)

    # Agrupa por depth
    grouped = {1: [], 2: [], 3: []}
    for d in docs:
        depth = d.get("depth")
        if depth in grouped:
            grouped[depth].append(d)

    return ok({
        "event_id":     event_id,
        "total_effects": len(docs),
        "depth_1":      grouped[1],
        "depth_2":      grouped[2],
        "depth_3":      grouped[3],
    })


@app.route("/cascade/<event_id>/depth/<int:depth>", methods=["GET"])
def get_depth(event_id, depth):
    """Retorna efeitos de um nível específico."""
    if depth not in (1, 2, 3):
        return err("Depth deve ser 1, 2 ou 3", 422)
    docs = [to_json(d) for d in
            effects_col.find({"event_id": event_id, "depth": depth})
                       .sort("probability", DESCENDING)]
    if not docs:
        return err(f"Nenhum efeito de depth={depth} para este evento", 404)
    return ok({"event_id": event_id, "depth": depth, "effects": docs})


if __name__ == "__main__":
    t = threading.Thread(target=start_consumer, daemon=True)
    t.start()
    app.run(host="0.0.0.0", port=8083, debug=False)
