"""
CascadeWatch — User Service
Roles: ANALYST | GOVERNMENT | RESEARCHER | ADMIN
"""

import os, datetime
import psycopg2, psycopg2.extras
import jwt, bcrypt
from flask import Flask, request, jsonify

app = Flask(__name__)
JWT_SECRET   = os.getenv("JWT_SECRET", "cascadewatch_jwt_secret")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:password@user-db:5432/users")
VALID_ROLES  = {"ANALYST", "GOVERNMENT", "RESEARCHER", "ADMIN"}


def get_db():
    return psycopg2.connect(DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor)


def init_db():
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                    name       VARCHAR(120) NOT NULL,
                    email      VARCHAR(200) UNIQUE NOT NULL,
                    password   VARCHAR(255) NOT NULL,
                    role       VARCHAR(30)  NOT NULL DEFAULT 'ANALYST',
                    org        VARCHAR(120),
                    created_at TIMESTAMP DEFAULT NOW()
                );
            """)
        conn.commit()


def make_token(uid: str, role: str) -> str:
    return jwt.encode({
        "sub": uid, "role": role,
        "iat": datetime.datetime.utcnow(),
        "exp": datetime.datetime.utcnow() + datetime.timedelta(hours=24),
    }, JWT_SECRET, algorithm="HS256")


def ok(data, status=200):  return jsonify({"success": True,  "data": data}), status
def err(msg, status=400):  return jsonify({"success": False, "error": msg}),  status


@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "user-service"})


@app.route("/users", methods=["POST"])
def create_user():
    b = request.get_json(silent=True) or {}
    if not all([b.get("name"), b.get("email"), b.get("password")]):
        return err("name, email e password são obrigatórios", 422)
    role   = b.get("role", "ANALYST").upper()
    if role not in VALID_ROLES:
        role = "ANALYST"
    hashed = bcrypt.hashpw(b["password"].encode(), bcrypt.gensalt()).decode()
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO users (name, email, password, role, org)
                       VALUES (%s,%s,%s,%s,%s)
                       RETURNING id, name, email, role, org, created_at""",
                    (b["name"], b["email"], hashed, role, b.get("org"))
                )
                user = dict(cur.fetchone())
            conn.commit()
        return ok(user, 201)
    except psycopg2.errors.UniqueViolation:
        return err("E-mail já cadastrado", 409)


@app.route("/login", methods=["POST"])
def login():
    b = request.get_json(silent=True) or {}
    if not b.get("email") or not b.get("password"):
        return err("email e password obrigatórios", 422)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE email = %s", (b["email"],))
            user = cur.fetchone()
    if not user or not bcrypt.checkpw(b["password"].encode(), user["password"].encode()):
        return err("Credenciais inválidas", 401)
    token = make_token(str(user["id"]), user["role"])
    return ok({"token": token, "user_id": str(user["id"]), "role": user["role"]})


@app.route("/users/<uid>", methods=["GET"])
def get_user(uid):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, name, email, role, org, created_at FROM users WHERE id = %s", (uid,)
            )
            user = cur.fetchone()
    if not user:
        return err("Não encontrado", 404)
    return ok(dict(user))


if __name__ == "__main__":
    try:
        init_db()
    except Exception as e:
        print(f"[WARN] DB init: {e}")
    app.run(host="0.0.0.0", port=8081, debug=False)
