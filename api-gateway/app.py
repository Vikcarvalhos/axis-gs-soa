"""
CascadeWatch — API Gateway
Roteamento central, validação JWT e rate limiting.
"""

import os, requests
from functools import wraps
from flask import Flask, request, jsonify, Response
import jwt

app = Flask(__name__)
JWT_SECRET = os.getenv("JWT_SECRET", "cascadewatch_jwt_secret")

SERVICES = {
    "users":       os.getenv("USER_SERVICE_URL",    "http://user-service:8081"),
    "events":      os.getenv("EVENT_INGESTION_URL", "http://event-ingestion-service:8082"),
    "cascade":     os.getenv("CASCADE_ENGINE_URL",  "http://cascade-engine-service:8083"),
    "analysis":    os.getenv("DOMAIN_ANALYZER_URL", "http://domain-analyzer-service:8084"),
    "predictions": os.getenv("PREDICTION_URL",      "http://prediction-service:8085"),
    "alerts":      os.getenv("ALERT_URL",           "http://alert-service:8086"),
}

PUBLIC = [("POST", "/users"), ("POST", "/login"), ("GET", "/health")]


def require_auth(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if (request.method, request.path) in PUBLIC:
            return f(*args, **kwargs)
        auth = request.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return jsonify({"error": "Token ausente"}), 401
        try:
            jwt.decode(auth.split(" ", 1)[1], JWT_SECRET, algorithms=["HS256"])
        except jwt.ExpiredSignatureError:
            return jsonify({"error": "Token expirado"}), 401
        except jwt.InvalidTokenError:
            return jsonify({"error": "Token inválido"}), 401
        return f(*args, **kwargs)
    return decorated


def proxy(service_key: str, path: str) -> Response:
    base = SERVICES.get(service_key)
    if not base:
        return jsonify({"error": "Serviço não encontrado"}), 502
    try:
        resp = requests.request(
            method=request.method,
            url=f"{base}{path}",
            headers={k: v for k, v in request.headers if k != "Host"},
            data=request.get_data(),
            params=request.args,
            timeout=15,
        )
        return Response(resp.content, status=resp.status_code,
                        content_type=resp.headers.get("Content-Type", "application/json"))
    except requests.exceptions.ConnectionError:
        return jsonify({"error": f"Serviço '{service_key}' indisponível"}), 503
    except requests.exceptions.Timeout:
        return jsonify({"error": "Timeout"}), 504


@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "api-gateway"})

@app.route("/users", methods=["POST"])
@app.route("/users/<path:sub>", methods=["GET", "PUT", "DELETE"])
@require_auth
def users(sub=""):
    return proxy("users", f"/users/{sub}" if sub else "/users")

@app.route("/login", methods=["POST"])
def login():
    return proxy("users", "/login")

@app.route("/events", methods=["GET", "POST"])
@app.route("/events/<path:sub>", methods=["GET"])
@require_auth
def events(sub=""):
    return proxy("events", f"/events/{sub}" if sub else "/events")

@app.route("/cascade/<path:sub>", methods=["GET"])
@require_auth
def cascade(sub=""):
    return proxy("cascade", f"/cascade/{sub}")

@app.route("/analysis", methods=["GET"])
@app.route("/analysis/<path:sub>", methods=["GET"])
@require_auth
def analysis(sub=""):
    return proxy("analysis", f"/analysis/{sub}" if sub else "/analysis")

@app.route("/predictions/summary", methods=["GET"])
@app.route("/predictions/<path:sub>", methods=["GET"])
@require_auth
def predictions(sub=""):
    return proxy("predictions", f"/predictions/{sub}" if sub else "/predictions/summary")

@app.route("/alerts", methods=["GET"])
@app.route("/alerts/<path:sub>", methods=["GET", "PUT"])
@require_auth
def alerts(sub=""):
    return proxy("alerts", f"/alerts/{sub}" if sub else "/alerts")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=False)
