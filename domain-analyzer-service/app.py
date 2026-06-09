"""
CascadeWatch — Domain Analyzer Service

Consome: cascade.depth.computed
Produz:  cascade.analysis.done

Para cada evento processado pelo Cascade Engine:
  - Agrega impactos por domínio (geopolitical / economic / environmental / humanitarian / technological)
  - Classifica regiões mais afetadas por probabilidade ponderada
  - Estima janelas temporais de cada domínio
  - Calcula índice de impacto por domínio (0–100)
"""

import os, json, threading, datetime
import pika
from flask import Flask, request, jsonify
from pymongo import MongoClient, DESCENDING
from bson import ObjectId

app = Flask(__name__)

MONGO_URI     = os.getenv("MONGO_URI",     "mongodb://domain-db:27017/domain_analysis")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))

mongo        = MongoClient(MONGO_URI)
db           = mongo["domain_analysis"]
analysis_col = db["analysis"]

DOMAIN_LABELS = {
    "geopolitical":  "Geopolítico",
    "economic":      "Econômico",
    "environmental": "Ambiental",
    "humanitarian":  "Humanitário",
    "technological": "Tecnológico",
}

DOMAIN_COLORS = {
    "geopolitical":  "#E74C3C",
    "economic":      "#F39C12",
    "environmental": "#27AE60",
    "humanitarian":  "#8E44AD",
    "technological": "#2980B9",
}


def analyze_effects(effects: list) -> dict:
    """
    Recebe lista de efeitos do Cascade Engine e produz análise por domínio.
    """
    domain_stats = {}

    for effect in effects:
        d    = effect.get("domain", "unknown")
        prob = effect.get("probability", 0)
        dep  = effect.get("depth", 1)
        regs = effect.get("regions_impacted", [])
        sev  = effect.get("severity", "low")
        tw   = effect.get("time_window_days", [1, 30])

        if d not in domain_stats:
            domain_stats[d] = {
                "domain":         d,
                "label":          DOMAIN_LABELS.get(d, d.title()),
                "color":          DOMAIN_COLORS.get(d, "#95A5A6"),
                "effect_count":   0,
                "total_prob":     0,
                "max_prob":       0,
                "regions":        {},
                "severities":     {"low": 0, "medium": 0, "high": 0, "critical": 0},
                "min_time_days":  tw[0],
                "max_time_days":  tw[1],
                "depths":         {1: 0, 2: 0, 3: 0},
            }

        s = domain_stats[d]
        s["effect_count"] += 1
        s["total_prob"]   += prob
        s["max_prob"]      = max(s["max_prob"], prob)
        s["depths"][dep]   = s["depths"].get(dep, 0) + 1
        s["min_time_days"] = min(s["min_time_days"], tw[0])
        s["max_time_days"] = max(s["max_time_days"], tw[1])

        if sev in s["severities"]:
            s["severities"][sev] += 1

        for reg in regs:
            s["regions"][reg] = s["regions"].get(reg, 0) + prob

    # Calcula índice de impacto por domínio (0–100)
    results = []
    for d, s in domain_stats.items():
        avg_prob = s["total_prob"] / max(s["effect_count"], 1)
        # Impact index: média ponderada de probabilidade × count, normalizada
        impact_index = min(round(avg_prob * 0.6 + (s["effect_count"] * 3)), 100)

        # Top 5 regiões por probabilidade acumulada
        top_regions = sorted(s["regions"].items(), key=lambda x: x[1], reverse=True)[:5]

        results.append({
            "domain":        d,
            "label":         s["label"],
            "color":         s["color"],
            "effect_count":  s["effect_count"],
            "avg_probability": round(avg_prob, 1),
            "max_probability": s["max_prob"],
            "impact_index":  impact_index,
            "top_regions":   [{"region": r, "weighted_prob": round(p, 1)} for r, p in top_regions],
            "severities":    s["severities"],
            "time_window":   {
                "earliest_days": s["min_time_days"],
                "latest_days":   s["max_time_days"],
                "label": f"{s['min_time_days']}–{s['max_time_days']} dias"
            },
            "depth_distribution": s["depths"],
        })

    # Ordena por impact_index decrescente
    results.sort(key=lambda x: x["impact_index"], reverse=True)
    return results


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


def get_effects_from_cascade(event_id: str) -> list:
    """
    Lê os efeitos diretamente do MongoDB do Cascade Engine.
    Em produção seria via REST ou compartilhamento de DB de leitura.
    Aqui usamos conexão direta ao cascade-db como simplificação.
    """
    cascade_db = MongoClient("mongodb://cascade-db:27017/cascade")["cascade"]["effects"]
    return list(cascade_db.find({"event_id": event_id}))


def start_consumer():
    try:
        conn = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
        ch = conn.channel()
        ch.exchange_declare(exchange="cascadewatch", exchange_type="topic", durable=True)
        q = ch.queue_declare(queue="domain-analyzer-queue", durable=True)
        ch.queue_bind(exchange="cascadewatch", queue=q.method.queue,
                      routing_key="cascade.depth.computed")

        def callback(ch, method, properties, body):
            try:
                msg      = json.loads(body)
                event_id = msg["event_id"]

                # Busca efeitos gerados pelo Cascade Engine
                effects = get_effects_from_cascade(event_id)
                domain_analysis = analyze_effects(effects)

                doc = {
                    "event_id":       event_id,
                    "event_title":    msg.get("event_title"),
                    "event_domain":   msg.get("event_domain"),
                    "event_severity": msg.get("event_severity"),
                    "event_region":   msg.get("event_region"),
                    "total_effects":  msg.get("total_effects", len(effects)),
                    "domain_analysis": domain_analysis,
                    "analyzed_at":    datetime.datetime.utcnow().isoformat(),
                }
                analysis_col.insert_one(doc)

                print(f"[ANALYZER] event={event_id} → {len(domain_analysis)} domínios analisados")

                # Publica para Prediction Service
                publish("cascade.analysis.done", {
                    "event_id":      event_id,
                    "event_title":   msg.get("event_title"),
                    "event_domain":  msg.get("event_domain"),
                    "event_severity": msg.get("event_severity"),
                    "event_region":  msg.get("event_region"),
                    "domains_count": len(domain_analysis),
                    "analyzed_at":   doc["analyzed_at"],
                })
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                print(f"[ERROR] Analyzer consumer: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag)

        ch.basic_qos(prefetch_count=1)
        ch.basic_consume(queue=q.method.queue, on_message_callback=callback)
        print("[ANALYZER] Consumer iniciado")
        ch.start_consuming()
    except Exception as e:
        print(f"[WARN] Consumer start: {e}")


# ─── REST API ─────────────────────────────────────────────────────────────────
def to_json(doc: dict) -> dict:
    doc["_id"] = str(doc["_id"])
    return doc


def ok(data, status=200):  return jsonify({"success": True,  "data": data}), status
def err(msg, status=400):  return jsonify({"success": False, "error": msg}),  status


@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "domain-analyzer-service"})


@app.route("/analysis/<event_id>", methods=["GET"])
def get_analysis(event_id):
    """Análise de impacto por domínio para um evento."""
    doc = analysis_col.find_one({"event_id": event_id})
    if not doc:
        return err("Análise ainda não disponível para este evento", 404)
    return ok(to_json(doc))


@app.route("/analysis/domain/<domain>", methods=["GET"])
def get_by_domain(domain):
    """Histórico de análises que afetaram um domínio específico."""
    docs = [to_json(d) for d in
            analysis_col.find(
                {"domain_analysis.domain": domain}
            ).sort("analyzed_at", DESCENDING).limit(20)]
    return ok(docs)


if __name__ == "__main__":
    t = threading.Thread(target=start_consumer, daemon=True)
    t.start()
    app.run(host="0.0.0.0", port=8084, debug=False)
