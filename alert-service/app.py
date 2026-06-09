"""
CascadeWatch — Alert Service

Consome: cascade.prediction.done
Gera alertas automáticos quando o Global Risk Score ultrapassa thresholds.
Também serve alertas via REST.
"""

import os, json, threading, datetime
import psycopg2, psycopg2.extras
import pika
from flask import Flask, request, jsonify

app = Flask(__name__)

DATABASE_URL  = os.getenv("DATABASE_URL",  "postgresql://alertuser:alertpass@alert-db:5432/alerts")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))

# Thresholds de score para cada nível de alerta
ALERT_THRESHOLDS = {
    "catastrophic": 80,
    "critical":     60,
    "high":         40,
}

ALERT_MESSAGES = {
    "catastrophic": {
        "title": "🔴 ALERTA CATASTRÓFICO — Evento de nível global detectado",
        "body":  "O sistema detectou um evento com potencial de reconfiguração da ordem global. "
                 "Recomenda-se ativação imediata de protocolos de crise e coordenação internacional.",
    },
    "critical": {
        "title": "🟠 ALERTA CRÍTICO — Efeitos severos previstos em múltiplas regiões",
        "body":  "O modelo de cascata identificou efeitos críticos em múltiplos domínios. "
                 "Monitoramento intensivo e revisão de exposições recomendados.",
    },
    "high": {
        "title": "🟡 ALERTA ALTO — Efeitos significativos em setores-chave",
        "body":  "Efeitos de alta probabilidade foram identificados em setores estratégicos. "
                 "Equipes de análise devem ser acionadas.",
    },
}


def get_db():
    return psycopg2.connect(DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor)


def init_db():
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS alerts (
                    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                    event_id    VARCHAR(50) NOT NULL,
                    event_title VARCHAR(300),
                    event_region VARCHAR(100),
                    risk_score  INTEGER NOT NULL,
                    risk_level  VARCHAR(30) NOT NULL,
                    title       VARCHAR(300) NOT NULL,
                    body        TEXT NOT NULL,
                    status      VARCHAR(20) NOT NULL DEFAULT 'active',
                    created_at  TIMESTAMP DEFAULT NOW()
                );
            """)
        conn.commit()


def create_alert(event_id, event_title, event_region, score, level):
    template = ALERT_MESSAGES.get(level)
    if not template:
        return
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO alerts (event_id, event_title, event_region, risk_score, risk_level, title, body)
                   VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (event_id, event_title, event_region, score, level,
                 template["title"], template["body"])
            )
        conn.commit()
    print(f"[ALERT] {level.upper()} | score={score} | event={event_id}")


def start_consumer():
    try:
        conn = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT))
        ch = conn.channel()
        ch.exchange_declare(exchange="cascadewatch", exchange_type="topic", durable=True)
        q = ch.queue_declare(queue="alert-service-queue", durable=True)
        ch.queue_bind(exchange="cascadewatch", queue=q.method.queue,
                      routing_key="cascade.prediction.done")

        def callback(ch, method, properties, body):
            try:
                msg   = json.loads(body)
                score = msg.get("score", 0)
                level = msg.get("level", "low")

                if level in ALERT_THRESHOLDS:
                    create_alert(
                        event_id=msg.get("event_id"),
                        event_title=msg.get("event_title"),
                        event_region=msg.get("event_region"),
                        score=score,
                        level=level,
                    )
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                print(f"[ERROR] Alert consumer: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag)

        ch.basic_qos(prefetch_count=1)
        ch.basic_consume(queue=q.method.queue, on_message_callback=callback)
        print("[ALERT] Consumer iniciado")
        ch.start_consuming()
    except Exception as e:
        print(f"[WARN] Consumer start: {e}")


# ─── REST API ─────────────────────────────────────────────────────────────────
def ok(data, status=200):  return jsonify({"success": True,  "data": data}), status
def err(msg, status=400):  return jsonify({"success": False, "error": msg}),  status


@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "alert-service"})


@app.route("/alerts", methods=["GET"])
def list_alerts():
    """
    Lista alertas com filtros opcionais.
    Query params: status, risk_level, event_id
    """
    filters, params = [], []
    for f in ("status", "risk_level", "event_id"):
        v = request.args.get(f)
        if v:
            filters.append(f"{f} = %s")
            params.append(v)
    where = f"WHERE {' AND '.join(filters)}" if filters else ""
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM alerts {where} ORDER BY created_at DESC LIMIT 100",
                params
            )
            rows = [dict(r) for r in cur.fetchall()]
    return ok(rows)


@app.route("/alerts/<alert_id>", methods=["GET"])
def get_alert(alert_id):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM alerts WHERE id = %s", (alert_id,))
            row = cur.fetchone()
    if not row:
        return err("Alerta não encontrado", 404)
    return ok(dict(row))


@app.route("/alerts/<alert_id>", methods=["PUT"])
def update_alert(alert_id):
    b      = request.get_json(silent=True) or {}
    status = b.get("status")
    if status not in ("active", "acknowledged", "resolved"):
        return err("status inválido. Use: active | acknowledged | resolved", 422)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE alerts SET status = %s WHERE id = %s RETURNING *",
                (status, alert_id)
            )
            row = cur.fetchone()
        conn.commit()
    if not row:
        return err("Alerta não encontrado", 404)
    return ok(dict(row))


if __name__ == "__main__":
    try:
        init_db()
    except Exception as e:
        print(f"[WARN] DB init: {e}")
    t = threading.Thread(target=start_consumer, daemon=True)
    t.start()
    app.run(host="0.0.0.0", port=8086, debug=False)
