"""
CascadeWatch — Prediction Service

Consome: cascade.analysis.done
Produz:  cascade.prediction.done

Consolida toda a cadeia de efeitos em um relatório final:
  - Global Risk Score (0–100)
  - Nível de risco sistêmico
  - Timeline de efeitos esperados
  - Top ameaças por probabilidade
  - Regiões mais vulneráveis
  - Recomendações por perfil de usuário
"""

import os, json, threading, datetime
import pika
from flask import Flask, request, jsonify
from pymongo import MongoClient, DESCENDING

app = Flask(__name__)

MONGO_URI     = os.getenv("MONGO_URI",     "mongodb://prediction-db:27017/predictions")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))

mongo           = MongoClient(MONGO_URI)
db              = mongo["predictions"]
predictions_col = db["predictions"]

# Pesos por domínio no cálculo do Global Risk Score
DOMAIN_WEIGHTS = {
    "geopolitical":  0.30,
    "economic":      0.25,
    "humanitarian":  0.20,
    "environmental": 0.15,
    "technological": 0.10,
}

# Pesos por severidade do evento inicial
SEVERITY_MULTIPLIER = {
    "low":      0.70,
    "medium":   0.85,
    "high":     1.00,
    "critical": 1.15,
}

RISK_LEVELS = [
    (80, "catastrophic", "🔴", "Risco catastrófico — potencial de reconfiguração da ordem global"),
    (60, "critical",     "🟠", "Risco crítico — efeitos severos em múltiplas regiões e setores"),
    (40, "high",         "🟡", "Risco alto — efeitos significativos em setores-chave"),
    (20, "moderate",     "🔵", "Risco moderado — efeitos localizados e gerenciáveis"),
    (0,  "low",          "🟢", "Risco baixo — impacto contido e previsível"),
]

RECOMMENDATIONS = {
    "GOVERNMENT": [
        "Ativar protocolos de monitoramento de crise",
        "Convocar reunião de gabinete de segurança nacional",
        "Revisar estoques estratégicos e reservas de emergência",
        "Estabelecer canais de comunicação com parceiros internacionais",
    ],
    "ANALYST": [
        "Monitorar indicadores econômicos em tempo real",
        "Atualizar modelos de risco com dados emergentes",
        "Produzir relatório de cenários para as próximas 72h",
        "Identificar ativos e setores mais expostos",
    ],
    "RESEARCHER": [
        "Documentar o padrão de propagação para modelos futuros",
        "Coletar dados de baseline antes da escalada",
        "Mapear precedentes históricos de eventos similares",
    ],
}


def compute_global_risk_score(domain_analysis: list, event_severity: str) -> dict:
    """
    Calcula o Global Risk Score (0–100) ponderando impactos por domínio.
    """
    weighted_sum  = 0.0
    total_weight  = 0.0

    for domain_data in domain_analysis:
        domain  = domain_data.get("domain", "")
        weight  = DOMAIN_WEIGHTS.get(domain, 0.05)
        impact  = domain_data.get("impact_index", 0)
        weighted_sum  += impact * weight
        total_weight  += weight

    base_score  = (weighted_sum / total_weight) if total_weight > 0 else 0
    multiplier  = SEVERITY_MULTIPLIER.get(event_severity, 1.0)
    final_score = min(round(base_score * multiplier), 100)

    # Determina nível de risco
    for threshold, level, emoji, description in RISK_LEVELS:
        if final_score >= threshold:
            return {
                "score":       final_score,
                "level":       level,
                "emoji":       emoji,
                "description": description,
            }
    return {"score": final_score, "level": "low", "emoji": "🟢",
            "description": "Risco baixo — impacto contido e previsível"}


def build_timeline(effects: list) -> list:
    """
    Monta timeline de efeitos esperados ordenada por janela temporal.
    """
    timeline = []
    for e in effects:
        tw = e.get("time_window_days", [1, 30])
        timeline.append({
            "effect_id":   e.get("effect_id"),
            "title":       e.get("title"),
            "domain":      e.get("domain"),
            "probability": e.get("probability"),
            "severity":    e.get("severity"),
            "depth":       e.get("depth"),
            "start_days":  tw[0],
            "end_days":    tw[1],
            "window_label": f"D+{tw[0]} a D+{tw[1]}",
        })
    timeline.sort(key=lambda x: (x["start_days"], -x["probability"]))
    return timeline


def get_top_threats(effects: list, n: int = 5) -> list:
    """Top N ameaças por probabilidade."""
    depth1 = [e for e in effects if e.get("depth") == 1]
    depth1.sort(key=lambda x: x.get("probability", 0), reverse=True)
    return depth1[:n]


def get_vulnerable_regions(domain_analysis: list) -> list:
    """Agrega regiões mais afetadas em todos os domínios."""
    region_scores = {}
    for da in domain_analysis:
        for r in da.get("top_regions", []):
            reg  = r["region"]
            prob = r["weighted_prob"]
            region_scores[reg] = region_scores.get(reg, 0) + prob

    sorted_regions = sorted(region_scores.items(), key=lambda x: x[1], reverse=True)
    return [{"region": r, "aggregate_score": round(s, 1)} for r, s in sorted_regions[:8]]


def get_effects_from_cascade(event_id: str) -> list:
    cascade_db = MongoClient("mongodb://cascade-db:27017/cascade")["cascade"]["effects"]
    return list(cascade_db.find({"event_id": event_id}))


def get_domain_analysis(event_id: str) -> list:
    domain_db = MongoClient("mongodb://domain-db:27017/domain_analysis")["domain_analysis"]["analysis"]
    doc = domain_db.find_one({"event_id": event_id})
    return doc.get("domain_analysis", []) if doc else []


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
        q = ch.queue_declare(queue="prediction-queue", durable=True)
        ch.queue_bind(exchange="cascadewatch", queue=q.method.queue,
                      routing_key="cascade.analysis.done")

        def callback(ch, method, properties, body):
            try:
                msg      = json.loads(body)
                event_id = msg["event_id"]

                effects         = get_effects_from_cascade(event_id)
                domain_analysis = get_domain_analysis(event_id)

                risk = compute_global_risk_score(domain_analysis, msg.get("event_severity", "medium"))
                timeline     = build_timeline(effects)
                top_threats  = get_top_threats(effects)
                vuln_regions = get_vulnerable_regions(domain_analysis)

                doc = {
                    "event_id":           event_id,
                    "event_title":        msg.get("event_title"),
                    "event_domain":       msg.get("event_domain"),
                    "event_severity":     msg.get("event_severity"),
                    "event_region":       msg.get("event_region"),
                    "global_risk_score":  risk,
                    "total_effects":      len(effects),
                    "domains_affected":   len(domain_analysis),
                    "top_threats":        top_threats,
                    "vulnerable_regions": vuln_regions,
                    "timeline":           timeline,
                    "recommendations":    RECOMMENDATIONS,
                    "predicted_at":       datetime.datetime.utcnow().isoformat(),
                }
                predictions_col.insert_one(doc)

                print(f"[PREDICTION] event={event_id} → score={risk['score']} ({risk['level']})")

                # Publica para Alert Service
                publish("cascade.prediction.done", {
                    "event_id":    event_id,
                    "event_title": msg.get("event_title"),
                    "score":       risk["score"],
                    "level":       risk["level"],
                    "emoji":       risk["emoji"],
                    "event_region": msg.get("event_region"),
                    "predicted_at": doc["predicted_at"],
                })
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                print(f"[ERROR] Prediction consumer: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag)

        ch.basic_qos(prefetch_count=1)
        ch.basic_consume(queue=q.method.queue, on_message_callback=callback)
        print("[PREDICTION] Consumer iniciado")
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
    return jsonify({"status": "ok", "service": "prediction-service"})


@app.route("/predictions/<event_id>", methods=["GET"])
def get_prediction(event_id):
    """Relatório consolidado com Global Risk Score e análise completa."""
    doc = predictions_col.find_one({"event_id": event_id})
    if not doc:
        return err("Previsão ainda não disponível. Aguarde o processamento.", 404)
    return ok(to_json(doc))


@app.route("/predictions/<event_id>/timeline", methods=["GET"])
def get_timeline(event_id):
    """Timeline de efeitos esperados ordenada cronologicamente."""
    doc = predictions_col.find_one({"event_id": event_id}, {"timeline": 1})
    if not doc:
        return err("Previsão não encontrada", 404)
    return ok({"event_id": event_id, "timeline": doc.get("timeline", [])})


@app.route("/predictions/summary", methods=["GET"])
def get_summary():
    """Top eventos por Global Risk Score."""
    docs = [to_json(d) for d in
            predictions_col.find(
                {}, {"event_id": 1, "event_title": 1, "event_domain": 1,
                     "global_risk_score": 1, "domains_affected": 1,
                     "total_effects": 1, "predicted_at": 1}
            ).sort("global_risk_score.score", DESCENDING).limit(20)]
    return ok(docs)


if __name__ == "__main__":
    t = threading.Thread(target=start_consumer, daemon=True)
    t.start()
    app.run(host="0.0.0.0", port=8085, debug=False)
