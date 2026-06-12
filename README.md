# Arquitetura de Referência: MasterODD's
**Autor:** Engenheiro de Soluções e Arquiteto de Software (Especialista em iGaming & Big Data)  
**Versão:** 1.0  
**Data:** 12 de Junho de 2026  

---

Este repositório contém a arquitetura conceitual, a modelagem do fluxo de dados em tempo real, as réguas de automação de CRM e o esqueleto de infraestrutura para a viabilização da plataforma **MasterODD's**.

---

## 1. Arquitetura Conceitual do Sistema (Real-Time Big Data)

Para processar milhões de eventos de jogos em tempo real, calcular probabilidades comparativas e injetar palpites de valor em sistemas de CRM com baixíssima latência (< 500ms), desenhou-se uma arquitetura baseada em **Event-Driven Architecture (EDA)** e **Stream Processing**.

### 1.1. Diagrama de Fluxo de Dados (Mermaid)

```mermaid
graph TD
    %% Fontes de Dados (Camada de Ingestão)
    subgraph Ingestion_Layer [Camada de Ingestão]
        Opta["Opta API (Stats Perform)<br><i>Stats & Player Props</i>"]
        Sportradar["Sportradar / LSports<br><i>Live Event Feeds</i>"]
        Opticodds["Opticodds API<br><i>Odds Aggregator</i>"]
    end

    %% Camada de Enfileiramento e Buffer
    subgraph Message_Broker [Broker de Eventos]
        Kafka[["Apache Kafka / Redpanda<br><i>(Topic: live-stats & live-odds)</i>"]]
    end

    %% Camada de Processamento (Motor Antigravity)
    subgraph Processing_Layer [Motor de Métricas & Palpites]
        Flink[["Engine Flink / Node.js Stream<br><i>Stateful Stream Processing</i>"]]
        Redis[("Redis Enterprise<br><i>In-Memory Cache (Live State)</i>")]
        Postgres[("PostgreSQL / ClickHouse<br><i>Histórico & Stats Acumuladas</i>")]
        RulesEngine{"Motor de Regras<br><i>(Trigger Engine)</i>"}
    end

    %% Camada de CRM e Distribuição
    subgraph CRM_Distribution [Camada de CRM e Distribuição]
        FastTrack["Fast Track / Smartico.ai<br><i>CRM & Real-time Campaigns</i>"]
        OneSignal["OneSignal / Push & SMS<br><i>(Canais Diretos B2C)</i>"]
    end

    %% Fluxos de Dados
    Opta -->|Websockets / Pull| Kafka
    Sportradar -->|Websockets / SSE| Kafka
    Opticodds -->|Websockets / Pull| Kafka

    Kafka -->|Stream Consumption| Flink
    Flink <-->|Read/Write Session State| Redis
    Flink <-->|Read Historical baselines| Postgres
    Flink -->|Calculated Stats| RulesEngine

    RulesEngine -->|Value ODD Detected| FastTrack
    RulesEngine -->|Direct Notification| OneSignal
```

### 1.2. Detalhamento dos Componentes Tecnológicos

| Camada | Tecnologia Proposta | Função Principal | Justificativa Técnica |
| :--- | :--- | :--- | :--- |
| **Ingestão** | API Integration Gateway (Node.js/Go) | Normalizar payloads heterogêneos de diferentes provedores (Opta, Sportradar, Opticodds) em um esquema JSON único. | Mantém o acoplamento baixo. Se o provedor de dados mudar, apenas o gateway de ingestão é alterado. |
| **Streaming Broker** | Apache Kafka ou Redpanda | Enfileirar as atualizações de eventos segundo a segundo. | Garante tolerância a falhas, ordenação de eventos por partida e capacidade de lidar com picos massivos de carga (ex: rodada simultânea de Champions League). |
| **Processamento (Motor)** | Apache Flink ou Node.js Stateful Workers | Realizar computação de janelas de tempo deslizantes (ex: volume de finalizações dos últimos 10 minutos de jogo). | Baixa latência e gerenciamento nativo de estado in-memory para cruzamento complexo de dados. |
| **Armazenamento Rápido** | Redis Stack (Cache) | Manter o estado atual das odds e do jogo (placar, escanteios, cartões, minutagem). | Acesso em menos de 1 milissegundo para o motor de métricas validar se uma regra de palpite foi atendida. |
| **Armazenamento Analítico** | ClickHouse ou Postgres | Armazenar o histórico de partidas passadas, taxas de conversão de palpites e baseline de atletas. | ClickHouse é ideal para consultas analíticas rápidas de séries temporais de esportes. |
| **Motor de Regras** | Antigravity Matcher | Cruzar odds atuais do mercado contra a probabilidade real calculada pelo modelo. | Identifica as chamadas *Value Bets* (quando a odd do mercado é maior que a calculada matematicamente). |

---

## 2. Mapeamento de Funil e Réguas de CRM

Considerando o modelo de assinatura B2C de **R$ 9,90/mês**, a estratégia de engajamento do usuário baseia-se em velocidade de entrega, valor percebido imediato e relevância contextual.

### 2.1. Jornada do Usuário e Canais de Notificação

```
[ Cadastro / Assinatura R$ 9,90 ]
                │
                ▼
[ Onboarding (Preferências de Times/Ligas) ]
                │
                ▼
┌───────────────────────────────┴───────────────────────────────┐
▼                                                               ▼
[ Régua 1: Live Alert (In-Play) ]              [ Régua 2: Pré-Jogo Analítico ]
- Notificação push em tempo real                - Boletim diário (Morning Report)
- Gatilho: Odd ideal atingida                   - Insights baseados em histórico
```

### 2.2. Réguas de Automação Sugeridas (Triggers e Payloads)

#### Régua A: O Alerta In-Play (O Coração do Produto)
*   **Gatilho do Sistema:** A odd do mercado de "Over 1.5 Gols" em uma partida atinge `@valor_alvo` (ex: 1.85) aos 65 minutos de jogo, enquanto a inteligência do MasterODD's calcula que a probabilidade estatística de gol nos próximos 15 minutos é superior a 72% (devido à pressão de finalizações recente capturada pela Opta).
*   **Ação:** O motor envia um webhook para a Fast Track / Smartico ou OneSignal.
*   **Payload do Webhook para o CRM:**
    ```json
    {
      "event": "value_bet_trigger",
      "user_segment": "subscriber_active",
      "data": {
        "match": "Real Madrid vs Manchester City",
        "market": "Over 1.5 Gols",
        "current_odd": 1.87,
        "recommended_odd_limit": 1.80,
        "confidence_score": "Alta (74% de probabilidade)",
        "context_reason": "Manchester City realizou 5 finalizações nos últimos 8 minutos; Real Madrid recuou linhas.",
        "deep_link": "masterodds://partida/real-madrid-mancity"
      }
    }
    ```
*   **Canal Preferencial:** Push Notification (OneSignal/App) com alta prioridade ou bot dedicado do Telegram (muito forte no nicho de apostas).

#### Régua B: O Caçador de Escanteios (Live Corners Alert)
*   **Gatilho do Sistema:** Jogo empatado aos 80 minutos. Histórico mostra que ambos os times costumam ter alta taxa de escanteios nos minutos finais se o placar estiver igualado. Volume de ataques laterais recentes subiu 40%.
*   **Ação:** Envio automático de palpite via Push/Telegram.
*   **Mensagem Sugerida:** *"Pressão total em [Time A] vs [Time B]! Nosso modelo aponta 82% de probabilidade de sair mais um escanteio nos próximos minutos. A odd de 'Over 9.5 Corners' está pagando 1.95 agora. Aproveite!"*

#### Régua C: Retenção e Gamificação (D+1 de Perda)
*   **Gatilho do Sistema:** Usuário realizou um palpite sugerido que acabou não batendo (Red).
*   **Ação (Smartico/Fast Track):** Disparo de mensagem de incentivo com estatísticas do porquê o palpite era estatisticamente correto (variância do esporte) e entrega de um insight exclusivo pré-jogo para a rodada do dia seguinte.
*   **Objetivo:** Reduzir o churn (cancelamento da assinatura de R$ 9,90) aumentando a percepção de base estatística científica por trás das decisões, e não apenas sorte.

---

## 3. Estratégia de MVP (Produto Mínimo Viável)

Para um lançamento ágil (Time-to-Market de 4 a 6 semanas) com foco em eficiência financeira, recomenda-se a seguinte matriz de decisão sobre quais integrações priorizar:

### 3.1. Avaliação de Custo vs. Velocidade de Integração

| Provedor / API | Nível de Complexidade | Custo Estimado | Recomendação para MVP | Alternativa MVP (Foco em Custo) |
| :--- | :--- | :--- | :--- | :--- |
| **Opta (Stats Perform)** | Alta (Estruturas complexas de payloads) | Muito Alto (Faturamento corporativo) | **Não utilizar no MVP** | Substituir por **API-Football** ou **Sportmonks** (oferecem dados estatísticos de finalizações, desarmes e dados de jogadores por frações do preço de grandes provedores corporativos). |
| **Sportradar / LSports** | Alta | Alto | **Não utilizar no MVP** | Utilizar feeds em tempo real simplificados (Websockets da **Sportmonks** ou **LSports** em plano Starter) ou focar a inteligência em dados estruturados via APIs consolidadas mais em conta. |
| **Opticodds** | Média | Médio | **Sim (Se o foco for comparação de odds)** | Para um MVP focado no público brasileiro, a **The Odds API** oferece planos gratuitos e de baixíssimo custo para puxar odds consolidadas de casas de apostas locais rapidamente. |
| **Fast Track / Optimove** | Média-Alta (Exige infra de dados robusta) | Alto (Foco em operadores estabelecidos B2B) | **Não utilizar no MVP** | Para um produto B2C de R$ 9,90/mês, o ideal é usar **OneSignal (Push e E-mail)** + **Telegram Bot API** gerenciados por um backend central em Node.js. O custo é quase zero no início e a agilidade de entrega do Push é imediata. |

### 3.2. Escopo Funcional do MVP (Fase 1)

1.  **Foco em Esporte Único:** Lançar apenas para **Futebol** (principais campeonatos: Série A/B do Brasileirão, Champions League, Premier League, LaLiga).
2.  **Motor de Regras Simples (Métricas-Chave):**
    *   *Mercados:* Over/Under Gols (In-play), Over/Under Escanteios (In-play) e Ambos Marcam.
    *   *Fórmula do Palpite de Valor:* `(Odd da Casa de Apostas * Probabilidade Calculada pelo Modelo) > 1.10`.
3.  **Monetização e Gateway:** Integração direta com **Stripe** ou **Asaas** para gerenciar a assinatura recorrente de R$ 9,90/mês via Pix e Cartão de Crédito.
4.  **Entrega do Palpite:**
    *   **Canal Principal B2C:** Grupo VIP/Canal do Telegram automatizado via Bot. Os usuários que assinam a plataforma vinculam sua conta do Telegram e são adicionados automaticamente ao canal de palpites em tempo real.
    *   **Canal Secundário:** Notificações Push via OneSignal para o WebApp (PWA) da plataforma MasterODD's.

### 3.3. Roadmap de Escala (Fase 2)

*   **Ingestão:** Substituição das APIs de baixo custo por **Opta** (para incluir Player Props profundos como "Atleta X dará mais de 1.5 chutes ao gol") e **Sportradar** (para cobertura global e menor latência de eventos in-play).
*   **CRM:** Migração das notificações push genéricas para **Smartico.ai** ou **Fast Track**, permitindo segmentações automáticas avançadas de marketing comportamental, programas de fidelidade in-app e gamificação.
