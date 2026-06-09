"""
CascadeWatch — Event Ingestion Service
Recebe o evento inicial (geopolítico, econômico ou ambiental),
valida, persiste e dispara a pipeline de análise via RabbitMQ.

Routing key publicada: cascade.event.new
"""

import os, json, datetime
import pika
from flask import Flask, request, jsonify
from pymongo import MongoClient, DESCENDING
from bson import ObjectId

app = Flask(__name__)

MONGO_URI     = os.getenv("MONGO_URI",     "mongodb://event-db:27017/events")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))

mongo     = MongoClient(MONGO_URI)
db        = mongo["events"]
events_col = db["events"]

VALID_DOMAINS    = ["geopolitical", "economic", "environmental", "humanitarian", "technological"]
VALID_SEVERITIES = ["low", "medium", "high", "critical"]

# Regiões globais reconhecidas
VALID_REGIONS = [
    "Middle East", "Eastern Europe", "Western Europe", "North America",
    "South America", "Sub-Saharan Africa", "North Africa", "East Asia",
    "South Asia", "Southeast Asia", "Central Asia", "Oceania", "Arctic", "Global"
]


def publish(routing_key: str, payload: dict):
    try:
        conn = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
        ch = conn.channel()
        ch.exchange_declare(exchange="cascadewatch", exchange_type="topic", durable=True)
        ch.basic_publish(
            exchange="cascadewatch",
            routing_key=routing_key,
            body=json.dumps(payload),
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        )
        conn.close()
    except Exception as e:
        print(f"[WARN] RabbitMQ: {e}")


def to_json(doc: dict) -> dict:
    doc["_id"] = str(doc["_id"])
    return doc


def ok(data, status=200):  return jsonify({"success": True,  "data": data}), status
def err(msg, status=400):  return jsonify({"success": False, "error": msg}),  status


@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "event-ingestion-service"})


@app.route("/events", methods=["POST"])
def create_event():
    """
    Submete um evento inicial e dispara a pipeline de análise em cadeia.

    Payload esperado:
    {
      "title":       "Fechamento do Estreito de Ormuz",
      "domain":      "geopolitical",
      "region":      "Middle East",
      "severity":    "critical",
      "description": "Tensões bloqueiam 20% do petróleo global",
      "tags":        ["energy", "trade", "iran"],
      "source":      "Reuters"
    }
    """
    b = request.get_json(silent=True) or {}

    # Validação
    required = ["title", "domain", "region", "severity"]
    if missing := [f for f in required if not b.get(f)]:
        return err(f"Campos obrigatórios: {missing}", 422)

    if b["domain"] not in VALID_DOMAINS:
        return err(f"domain inválido. Aceitos: {VALID_DOMAINS}", 422)

    if b["severity"] not in VALID_SEVERITIES:
        return err(f"severity inválido. Aceitos: {VALID_SEVERITIES}", 422)

    doc = {
        "title":       b["title"],
        "domain":      b["domain"],
        "region":      b["region"],
        "severity":    b["severity"],
        "description": b.get("description", ""),
        "tags":        b.get("tags", []),
        "source":      b.get("source", "manual"),
        "status":      "processing",   # processing → analyzed → completed
        "created_at":  datetime.datetime.utcnow().isoformat(),
    }

    result    = events_col.insert_one(doc)
    event_id  = str(result.inserted_id)
    doc["_id"] = event_id

    # Dispara pipeline assíncrona
    publish("cascade.event.new", {
        "event_id":    event_id,
        "title":       doc["title"],
        "domain":      doc["domain"],
        "region":      doc["region"],
        "severity":    doc["severity"],
        "description": doc["description"],
        "tags":        doc["tags"],
        "created_at":  doc["created_at"],
    })

    return ok({"event_id": event_id, "status": "processing",
               "message": "Evento recebido. Pipeline de análise iniciada."}, 202)


@app.route("/events", methods=["GET"])
def list_events():
    """
    Lista eventos com filtros opcionais.
    Query params: domain, severity, region, status
    """
    query = {}
    for field in ("domain", "severity", "region", "status"):
        val = request.args.get(field)
        if val:
            query[field] = val

    docs = [to_json(d) for d in
            events_col.find(query).sort("created_at", DESCENDING).limit(50)]
    return ok(docs)


@app.route("/events/<event_id>", methods=["GET"])
def get_event(event_id):
    try:
        doc = events_col.find_one({"_id": ObjectId(event_id)})
    except Exception:
        return err("event_id inválido", 400)
    if not doc:
        return err("Evento não encontrado", 404)
    return ok(to_json(doc))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8082, debug=False)
