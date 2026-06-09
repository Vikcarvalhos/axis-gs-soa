# CascadeWatch — Documento Arquitetural Completo

## 1. Visão Geral

O **CascadeWatch** é uma plataforma de inteligência global baseada em microsserviços
que modela **efeitos em cadeia (cascade effects)** de eventos geopolíticos, econômicos
e ambientais. Dado um evento inicial, o sistema propaga seus impactos em múltiplos
níveis de profundidade e gera um relatório consolidado com **Global Risk Score**,
**timeline de efeitos** e **análise por domínio**.

---

## 2. Problema e Motivação

Eventos globais raramente são isolados. Uma guerra no Oriente Médio bloqueia rotas
marítimas → eleva o preço do petróleo → desvaloriza moedas emergentes → gera
desemprego → instabilidade política. Esse padrão de propagação é previsível e
modelável, mas os dados hoje estão dispersos e não há ferramenta que integre
múltiplos domínios (geopolítico, econômico, ambiental, humanitário) em tempo real.

O CascadeWatch resolve isso com uma **pipeline assíncrona de análise em cascata**.

---

## 3. Arquitetura de Microsserviços

### 3.1 Visão de componentes

```
┌─────────────────────────────────────────────────────────────────────┐
│                         CLIENTES                                     │
│   Analistas │ Governos │ Imprensa │ Pesquisadores                   │
└─────────────────────────┬───────────────────────────────────────────┘
                          │ HTTPS / REST
                 ┌────────▼────────┐
                 │   API GATEWAY   │ :8080
                 │  JWT · Routing  │
                 └──┬──┬──┬──┬──┬─┘
                    │  │  │  │  │
        ┌───────────┘  │  │  │  └──────────────────┐
        │              │  │  └──────────┐           │
   ┌────▼────┐   ┌──────▼──▼──────┐  ┌──▼────────┐  │
   │  User   │   │    Event       │  │Prediction │  │
   │ Service │   │  Ingestion     │  │  Service  │  │
   │  :8081  │   │   :8082        │  │   :8085   │  │
   │PostgreSQL│   │   MongoDB      │  │  MongoDB  │  │
   └─────────┘   └──────┬─────────┘  └───────────┘  │
                        │ cascade.event.new           │
                ┌───────▼──────────────────────┐     │
                │    RabbitMQ                  │     │
                │  exchange: cascadewatch      │     │
                │  (topic)                     │     │
                └──┬──────────────┬────────────┘     │
                   │              │                   │
        ┌──────────▼──┐   ┌───────▼──────────┐       │
        │   Cascade   │   │    Domain        │       │
        │   Engine    │   │   Analyzer       │       │
        │   :8083     │   │    :8084         │       │
        │   MongoDB   │   │    MongoDB       │       │
        └─────────────┘   └──────────────────┘       │
                   │  cascade.prediction.done         │
               ┌───▼────────┐                        │
               │   Alert    │◄───────────────────────┘
               │  Service   │
               │   :8086    │
               │ PostgreSQL │
               └────────────┘
```

### 3.2 Padrões arquiteturais

| Padrão | Onde é aplicado |
|---|---|
| **API Gateway** | Ponto de entrada único; JWT, roteamento, rate limiting |
| **Event-Driven** | Pipeline assíncrona via RabbitMQ topic exchange |
| **CQRS simplificado** | Escrita via consumer RabbitMQ; leitura via REST |
| **Polyglot Persistence** | PostgreSQL (dados relacionais) + MongoDB (documentos/séries) |
| **Chain of Responsibility** | Ingestion → Cascade → Analyzer → Prediction → Alert |

---

## 4. Descrição dos Serviços

### 4.1 API Gateway (`:8080`)

- Validação de JWT (PyJWT HS256)
- Roteamento proxy para os microsserviços
- Rotas públicas: `POST /users`, `POST /login`, `GET /health`
- Timeout de 15s por chamada downstream

### 4.2 User Service (`:8081`) — PostgreSQL

```sql
users (
  id UUID PK, name, email UNIQUE, password (bcrypt),
  role  -- ANALYST | GOVERNMENT | RESEARCHER | ADMIN
  org, created_at
)
```

JWT com validade de 24h. Roles controlam acesso futuro a endpoints sensíveis.

### 4.3 Event Ingestion Service (`:8082`) — MongoDB

**Responsabilidade:** Porta de entrada do sistema. Valida o evento inicial,
persiste e publica `cascade.event.new`.

**Validações:**
- `domain` ∈ {geopolitical, economic, environmental, humanitarian, technological}
- `severity` ∈ {low, medium, high, critical}
- `region` livre (string)

**Evento publicado:**
```json
{
  "event_id": "...", "title": "...", "domain": "geopolitical",
  "severity": "critical", "region": "Middle East",
  "description": "...", "tags": [], "created_at": "..."
}
```

### 4.4 Cascade Engine Service (`:8083`) — MongoDB

**O serviço mais importante do sistema.** Implementa o modelo heurístico de
propagação de efeitos em cadeia.

**Base de Conhecimento (`EFFECT_GRAPH`):**
Mapeia `(domain, severity_tier)` → lista de efeitos possíveis com:
- `base_probability` (0–100)
- `domain` do efeito (pode ser diferente do domínio de origem)
- `regions_impacted`
- `time_window_days` [início, fim]

**Algoritmo de propagação:**
```
depth=1: efeitos diretos do evento (até 4 por domínio)
  decay=1.0 → probabilidade = base_probability × 1.0

depth=2: efeitos dos efeitos de depth=1 (até 3 por efeito)
  decay=0.65 → probabilidade = base_probability × 0.65

depth=3: efeitos terciários (até 2 por efeito de depth=2)
  decay=0.40 → probabilidade = base_probability × 0.40
```

**Exemplo — evento "Fechamento do Estreito de Ormuz" (geopolitical/critical):**

```
depth=1:
  ├─ Aumento do preço do petróleo          (88%, economic)
  ├─ Interrupção de rotas marítimas        (75%, economic)
  ├─ Crise de refugiados                   (70%, humanitarian)
  └─ Tensões diplomáticas                  (65%, geopolitical)

depth=2 (de "Aumento do preço do petróleo"):
  ├─ Crise de liquidez bancária            (47%, economic)
  ├─ Desvalorização de moedas emergentes   (52%, economic)
  └─ Desemprego em massa                   (42%, humanitarian)

depth=3 (de "Desvalorização de moedas emergentes"):
  ├─ Instabilidade política                (22%, geopolitical)
  └─ Ajuste de taxas de juros             (28%, economic)
```

**Publicação:** `cascade.depth.computed` com contagem de efeitos

### 4.5 Domain Analyzer Service (`:8084`) — MongoDB

Consome `cascade.depth.computed`, lê os efeitos gerados e produz
análise por domínio com:

- **Impact Index** (0–100): `avg_probability × 0.6 + effect_count × 3`
- **Top regiões** por probabilidade acumulada ponderada
- **Distribuição por severidade** e **depth**
- **Janela temporal** agregada

Publica: `cascade.analysis.done`

### 4.6 Prediction Service (`:8085`) — MongoDB

Consolida toda a cadeia em um relatório final.

**Global Risk Score (0–100):**

```
score_bruto = Σ (impact_index[domain] × weight[domain]) / Σ weights
score_final = min(score_bruto × severity_multiplier, 100)
```

Pesos por domínio:
| Domínio | Peso |
|---|---|
| geopolitical | 0.30 |
| economic | 0.25 |
| humanitarian | 0.20 |
| environmental | 0.15 |
| technological | 0.10 |

Multiplicador por severidade do evento:
| Severidade | Multiplicador |
|---|---|
| low | 0.70 |
| medium | 0.85 |
| high | 1.00 |
| critical | 1.15 |

**Níveis de risco:**
- 🔴 ≥80: Catastrófico
- 🟠 ≥60: Crítico
- 🟡 ≥40: Alto
- 🔵 ≥20: Moderado
- 🟢 <20:  Baixo

Publica: `cascade.prediction.done`

### 4.7 Alert Service (`:8086`) — PostgreSQL

Consome `cascade.prediction.done` e emite alerta se `level` ∈
{catastrophic, critical, high}.

```sql
alerts (
  id UUID PK, event_id, event_title, event_region,
  risk_score INT, risk_level VARCHAR,
  title, body TEXT,
  status -- active | acknowledged | resolved
  created_at TIMESTAMP
)
```

---

## 5. Fluxo de Eventos RabbitMQ

```
Exchange: cascadewatch (topic, durable)

cascade.event.new         →  cascade-engine-queue
cascade.depth.computed    →  domain-analyzer-queue
cascade.analysis.done     →  prediction-queue
cascade.prediction.done   →  alert-service-queue
```

Todas as filas são `durable=True` e os consumidores usam `basic_ack`
para garantia de entrega (at-least-once).

---

## 6. Segurança

- **JWT HS256**: expiração 24h, validado no API Gateway antes do proxy
- **bcrypt**: hash de senhas com salt aleatório
- **RBAC**: `ANALYST | GOVERNMENT | RESEARCHER | ADMIN`
- **Rate limiting**: por IP no Gateway (implementação futura: Redis)
- **HTTPS**: TLS obrigatório em produção no API Gateway

---

## 7. Observabilidade

- Logs estruturados em todos os serviços → ELK Stack
- Kibana Dashboards: Global Risk Score por evento, volume de alertas por nível
- Health endpoints em todos os serviços: `GET /health`

---

## 8. Decisões Arquiteturais

| Decisão | Alternativa | Justificativa |
|---|---|---|
| Modelo heurístico em vez de ML real | Regressão / LSTM | Permite entrega funcional sem dados históricos suficientes; o grafo de efeitos é auditável e interpretável |
| RabbitMQ topic exchange | Kafka | Volume de eventos baixo; latência de pipeline importa menos que simplicidade operacional |
| MongoDB para efeitos e análises | PostgreSQL | Schema variável por domínio; documentos aninhados simplificam queries de cadeia |
| Leitura cruzada entre DBs | API REST entre serviços | Simplifica a implementação de Proof of Concept; em produção seria substituído por eventos de read-model |
| Python + Flask | FastAPI | Consistência com projetos anteriores; overhead de performance irrelevante no contexto |

---

## 9. Roadmap Futuro

- **Modelo preditivo real**: substituir heurística por modelo treinado em dados históricos (GDELT, ACLED, World Bank)
- **Grafo de efeitos dinâmico**: API para analistas ajustarem probabilidades e relações
- **Streaming em tempo real**: Kafka + Spark Streaming para ingestão de feeds de notícias
- **Visualização de grafo**: frontend com D3.js ou Cytoscape exibindo a árvore de cascata interativamente
- **API de backtesting**: validar previsões contra eventos históricos
