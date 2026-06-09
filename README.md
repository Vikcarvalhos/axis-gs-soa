## Integrantes

| Nome | RM |
| --- | --- |
| Diana Letícia de Souza Inocêncio | RM553562 |
| João Viktor Carvalho de Souza | RM552613 |
| Victor Augusto Pereira dos Santos | RM553518 |


# 🌐 CascadeWatch — Plataforma de Previsão de Eventos em Cadeia Globais

> Dado um evento inicial (guerra, crise financeira, desastre climático), o sistema
> propaga seus efeitos em múltiplos níveis de profundidade, calculando probabilidade
> e severidade de cada efeito derivado ao redor do globo.

---

## 📋 Descrição

O **CascadeWatch** modela **efeitos em cadeia (cascade effects)** de eventos globais multi-domínio.
Um único evento raramente fica isolado: ele perturba cadeias de suprimento, mercados financeiros,
fluxos migratórios, acordos diplomáticos e ecossistemas.

O sistema recebe o evento inicial e propaga efeitos em **níveis de profundidade**:
- **Depth 1** — impactos diretos e imediatos
- **Depth 2** — efeitos dos efeitos (consequências secundárias)
- **Depth 3** — efeitos terciários (ripple effects globais)

Para cada nó da cadeia calcula: **probabilidade** (0–100%), **severidade**, **domínio afetado** e **janela temporal**.

Alinhado ao **ODS 16 — Paz, Justiça e Instituições Eficazes** e **ODS 17 — Parcerias e Meios de Implementação**.

---

## 🏗️ Arquitetura

```
┌──────────────────────────────────────────────────────┐
│                      CLIENTES                         │
│  Analistas │ Governos │ Imprensa │ Pesquisadores      │
└─────────────────────┬────────────────────────────────┘
                      │ HTTPS
             ┌────────▼────────┐
             │   API GATEWAY   │ :8080
             │  JWT · Routing  │
             └──┬──┬──┬──┬──┬─┘
                │  │  │  │  │
     ┌──────────┘  │  │  │  └───────────────┐
     │             │  │  └──────────┐        │
┌────▼────┐  ┌─────▼──▼──────┐  ┌──▼──────┐ │
│  User   │  │    Event      │  │Prediction│ │
│ Service │  │  Ingestion    │  │ Service  │ │
│  :8081  │  │   :8082       │  │  :8085   │ │
│   PG    │  │   Mongo       │  │  Mongo   │ │
└─────────┘  └──────┬────────┘  └──────────┘ │
                    │ publica evento           │
            ┌───────▼──────────────────┐      │
            │        RabbitMQ          │      │
            │  exchange: cascadewatch  │      │
            │  cascade.event.new       │      │
            │  cascade.depth.computed  │      │
            │  cascade.analysis.done   │      │
            │  cascade.prediction.done │      │
            └──┬─────────────┬─────────┘      │
               │             │                │
     ┌─────────▼───┐  ┌──────▼──────────┐    │
     │   Cascade   │  │    Domain       │    │
     │   Engine    │  │   Analyzer      │    │
     │   :8083     │  │    :8084        │    │
     │   Mongo     │  │    Mongo        │    │
     └─────────────┘  └─────────────────┘    │
               │  eventos críticos            │
           ┌───▼──────────┐                  │
           │    Alert     │◄─────────────────┘
           │   Service    │  cascade.prediction.done
           │    :8086     │
           │      PG      │
           └──────────────┘
```

### Serviços

| Serviço | Porta | Responsabilidade | Banco |
|---|---|---|---|
| **api-gateway** | 8080 | Roteamento, autenticação JWT | — |
| **user-service** | 8081 | Usuários, login, roles | PostgreSQL |
| **event-ingestion-service** | 8082 | Recebe e valida evento inicial, dispara pipeline | MongoDB |
| **cascade-engine-service** | 8083 | Propaga efeitos em cadeia depth 1→2→3 (modelo heurístico) | MongoDB |
| **domain-analyzer-service** | 8084 | Classifica efeitos por domínio, região e janela temporal | MongoDB |
| **prediction-service** | 8085 | Consolida cadeia, calcula Global Risk Score, gera timeline | MongoDB |
| **alert-service** | 8086 | Alertas automáticos quando score ≥ threshold | PostgreSQL |

---

## 🔁 Fluxo Principal

```
POST /events
  └─► Event Ingestion Service
        ├─ valida e persiste evento
        └─ publica: cascade.event.new
               └─► Cascade Engine Service
                     ├─ gera depth=1 (impactos diretos)
                     ├─ gera depth=2 (consequências secundárias)
                     ├─ gera depth=3 (efeitos terciários)
                     └─ publica: cascade.depth.computed
                            └─► Domain Analyzer Service
                                  ├─ classifica por domínio
                                  ├─ mapeia regiões afetadas
                                  ├─ estima janela temporal
                                  └─ publica: cascade.analysis.done
                                         └─► Prediction Service
                                               ├─ consolida cadeia completa
                                               ├─ calcula Global Risk Score (0–100)
                                               └─ publica: cascade.prediction.done
                                                      └─► Alert Service
                                                            └─ emite alerta se score ≥ threshold
```

---

## 🚀 Como Executar

```bash
git clone https://github.com/lucas-reis-diniz/GS-SOA.git
cd GS-SOA
docker-compose up --build
```

### Exemplo rápido

```bash
# 1. Criar usuário
curl -X POST http://localhost:8080/users \
  -H "Content-Type: application/json" \
  -d '{"name":"Lucas","email":"lucas@fiap.br","password":"senha123","role":"ANALYST"}'

# 2. Login → obter token
TOKEN=$(curl -s -X POST http://localhost:8080/login \
  -H "Content-Type: application/json" \
  -d '{"email":"lucas@fiap.br","password":"senha123"}' | python3 -c "import sys,json; print(json.load(sys.stdin)['data']['token'])")

# 3. Submeter evento inicial
EVENT_ID=$(curl -s -X POST http://localhost:8080/events \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Fechamento do Estreito de Ormuz",
    "domain": "geopolitical",
    "region": "Middle East",
    "severity": "critical",
    "description": "Tensões entre potências regionais bloqueiam passagem de 20% do petróleo global"
  }' | python3 -c "import sys,json; print(json.load(sys.stdin)['data']['event_id'])")

# 4. Consultar cadeia de efeitos
curl http://localhost:8080/cascade/$EVENT_ID \
  -H "Authorization: Bearer $TOKEN"

# 5. Previsão consolidada com Global Risk Score
curl http://localhost:8080/predictions/$EVENT_ID \
  -H "Authorization: Bearer $TOKEN"
```

---

## 📡 Endpoints Principais

### Event Ingestion
| Método | Rota | Descrição |
|---|---|---|
| POST | `/events` | Submeter evento inicial e disparar pipeline |
| GET | `/events` | Listar eventos (filtros: domain, severity, region) |
| GET | `/events/{id}` | Detalhes de um evento |

### Cascade Engine
| Método | Rota | Descrição |
|---|---|---|
| GET | `/cascade/{event_id}` | Cadeia completa (todos os depths) |
| GET | `/cascade/{event_id}/depth/{n}` | Efeitos de um nível específico (1, 2 ou 3) |

### Domain Analyzer
| Método | Rota | Descrição |
|---|---|---|
| GET | `/analysis/{event_id}` | Análise de impacto por domínio |
| GET | `/analysis/domain/{domain}` | Histórico por domínio |

### Prediction
| Método | Rota | Descrição |
|---|---|---|
| GET | `/predictions/{event_id}` | Relatório consolidado + Global Risk Score |
| GET | `/predictions/{event_id}/timeline` | Timeline de efeitos esperados |
| GET | `/predictions/summary` | Top eventos por risco global |

### Alerts
| Método | Rota | Descrição |
|---|---|---|
| GET | `/alerts` | Listar alertas (filtros: severity, domain, status) |
| GET | `/alerts/{id}` | Detalhes |
| PUT | `/alerts/{id}` | Atualizar status (active/acknowledged/resolved) |

---

## 🔐 Segurança

- JWT HS256, validade 24h, gerado no User Service e validado no Gateway
- RBAC: `ANALYST` `GOVERNMENT` `RESEARCHER` `ADMIN`
- Rotas públicas: `POST /users`, `POST /login`, `GET /health`

---

## 🧰 Stack

| Camada | Tecnologia |
|---|---|
| Backend | Python 3.11 + Flask |
| Mensageria | RabbitMQ 3 (topic exchange `cascadewatch`) |
| Banco Relacional | PostgreSQL 13 |
| Banco de Documentos | MongoDB 4.4 |
| Logs | ELK Stack (ES 7.17 + Kibana) |
| Autenticação | PyJWT + bcrypt |
| Containerização | Docker + Docker Compose |

---

## 📐 Documentação

- [`docs/architectural_document.md`](./docs/architectural_document.md) — documento arquitetural completo
- [`docs/event_ingestion_swagger.yaml`](./docs/event_ingestion_swagger.yaml)
- [`docs/cascade_engine_swagger.yaml`](./docs/cascade_engine_swagger.yaml)
- [`docs/domain_analyzer_swagger.yaml`](./docs/domain_analyzer_swagger.yaml)
- [`docs/prediction_swagger.yaml`](./docs/prediction_swagger.yaml)
- [`docs/alert_swagger.yaml`](./docs/alert_swagger.yaml)
