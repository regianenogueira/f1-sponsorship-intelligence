# F1 Sponsorship Intelligence Platform

> Pipeline Medalhão (Bronze → Silver → Gold) orquestrado com **Apache Airflow** para apoiar a decisão: *qual equipe de Fórmula 1 patrocinar?*

🎥 **Vídeo (pitch):** _(link e instruções de acesso — preencher no Dia 7)_

> 🚧 **Status:** em construção para entrega em 22/12/2026. Seções marcadas com _(a preencher)_ são completadas ao longo do cronograma (`cronograma.html`). O desenho completo da solução está em `arquitetura.html`.

## Início rápido

```bash
git clone <URL_DO_REPO> && cd f1-sponsorship-intelligence
cp .env.example .env
docker compose up -d --build        # 1–3 min na primeira vez
# Airflow: http://localhost:8080  (admin / admin)
docker compose exec postgres psql -U airflow -d f1 -c '\dn'   # bronze, silver, gold, ops
```

Requisitos: Docker ≥ 24 com Compose v2 e ~4 GB de RAM livres. Derrubar: `docker compose down -v`.

## 1. Problema de negócio

Contratos de patrocínio na Fórmula 1 movimentam dezenas de milhões de dólares por temporada e funcionam como plataformas globais de expansão de marca, aquisição de clientes e relacionamento B2B. Mesmo assim, empresas que avaliam entrar na categoria costumam decidir por prestígio histórico, sem cruzar de forma sistemática (i) a **consistência esportiva** das equipes, (ii) a **presença geográfica do calendário** nos mercados que a marca quer atingir e (iii) a **saturação de concorrentes do mesmo setor** no grid.

**Pergunta central de negócio:** *como uma empresa em expansão internacional pode usar um pipeline automatizado de dados públicos para comparar equipes, identificar espaços comerciais livres de concorrentes diretos e priorizar oportunidades de patrocínio alinhadas aos seus territórios estratégicos?*

**Exemplo de uso:** uma fintech que quer entrar na Europa e na Ásia escolhe seu setor (*Financial Services & Fintech*) e seus mercados-alvo; a plataforma devolve um ranking de equipes (0–100) e mostra, para cada uma, desempenho, aderência aos mercados, concorrentes do setor já presentes e maturidade do portfólio comercial.

**Inspiração conceitual:** em relatos públicos de liderança executiva, o Nubank disse ter avaliado cerca de 40 territórios e o perfil demográfico global dos fãs antes de fechar a parceria com a Mercedes-AMG na F1 como alavanca de internacionalização. Este projeto usa esse movimento apenas como **referência conceitual de inteligência pré-investimento**. Ele **não estima valores de contratos nem ROI**: entrega um motor auditável de apoio à decisão, com critérios explícitos e pesos ajustáveis.

> **Escopo honesto:** o score é um apoio à análise (calibração ilustrativa), não uma recomendação validada. Limitações em `arquitetura.html` §11.

## 2. Solução em uma imagem
_(a preencher no Dia 4 — diagrama; versão detalhada em `arquitetura.html`)_

## 3. Arquitetura
_(a preencher no Dia 3 — camadas Bronze/Silver/Gold, DAG e score)_

## 4. Fontes de dados validadas

Cada fonte foi testada ao vivo com `scripts/validate_sources.py` (contrato do JSON, não só o HTTP 200). O pipeline só **depende** das APIs e dos CSVs; os portais das equipes são apenas informativos.

| Fonte | Formato | Alimenta | Risco → mitigação |
|---|---|---|---|
| **Jolpica F1 API** (`api.jolpi.ca/ergast/f1`) — sucessora da Ergast | JSON `MRData`, paginado (`limit=100`) | `silver.dim_teams`, `dim_circuits`, `dim_races`, `fact_race_results` | Rate limit → `sleep` entre chamadas, User-Agent explícito, retries do Airflow e modo snapshot |
| **World Bank API v2** (`NY.GDP.MKTP.CD`, `SP.POP.TOTL`) | JSON lista `[metadata, registros]` | `silver.dim_markets` | Valor nulo no ano mais recente → `mrv=5` e uso do último valor não nulo |
| **CSV curado de patrocinadores** (`data/curated/team_sponsors.csv`) | CSV, 155 linhas, 11 equipes | `bronze.raw_sponsors` → `silver.dim_sponsors`, `bridge_team_sponsors` | Sites das equipes têm proteção anti-bot → CSV versionado com `source_url`, `collected_at` e `evidence_level` |
| **CSVs de referência** (`data/reference/`) | CSV | `silver.ref_country_iso3`, `ref_regional_audience` | Audiência regional sem fonte pública → premissa neutra declarada, ajustável no dashboard |
| Portais das equipes | HTML | — (só informativo) | Bloqueio anti-bot (ex.: Ferrari devolve 403) → não entram na DAG |

**Proveniência dos patrocinadores (`evidence_level`):** `page_extract` = marcas lidas do HTML da página oficial da equipe em 16/12/2026 (Mercedes, Red Bull, Aston Martin, Haas, RB e Williams); `knowledge_unverified` = marcas de conhecimento público cuja página não pôde ser lida (McLaren, Ferrari, Alpine, Audi e Cadillac). A cobertura é declarada, não escondida.

**Modo offline:** `data/snapshots/` guarda os 28 JSONs das APIs (calendário, construtores, classificação, 23 rodadas e 2 indicadores do World Bank). Com `F1_USE_SNAPSHOT=1` no `.env`, a DAG roda sem internet. O snapshot é uma chave **manual**, não um fallback automático, para que o retry do Airflow seja exercitado de verdade.

Saída real do pré-flight (16/12/2026):

```text
=== 1. VALIDAÇÃO DE CONTRATO DAS APIS REST (JSON) ===
[OK] Jolpica - Calendário 2026 | HTTP 200 | Schema válido: True
[OK] Jolpica - Construtores 2026 | HTTP 200 | Schema válido: True
[OK] Jolpica - Classificação 2026 | HTTP 200 | Schema válido: True
[OK] Jolpica - Resultados rodada 1 (2026) | HTTP 200 | Schema válido: True
[OK] World Bank - PIB (NY.GDP.MKTP.CD) | HTTP 200 | Schema válido: True
[OK] World Bank - População (SP.POP.TOTL) | HTTP 200 | Schema válido: True

=== 2. ACESSIBILIDADE DOS PORTAIS DE PATROCINADORES (informativo) ===
[OK] Mercedes | HTTP 200 | URL final: https://www.mercedesamgf1.com/partners
[OK] Red Bull | HTTP 200 | URL final: https://www.redbullracing.com/int-en/partners
[OK] McLaren | HTTP 200 | URL final: https://www.mclaren.com/racing/
[NOTA] Ferrari (https://www.ferrari.com/en-EN/formula1/partners) bloqueio anti-bot/redirect (HTTP Error 403: Forbidden) -> usar CSV curado.
[OK] Aston Martin | HTTP 200 | URL final: https://www.astonmartinf1.com/en-GB/partners
[OK] Williams | HTTP 200 | URL final: https://www.williamsf1.com/partners
[OK] Haas | HTTP 200 | URL final: https://www.haasf1team.com/partners
[OK] RB (Visa Cash App) | HTTP 200 | URL final: https://www.visacashapprb.com/int-en/partners

Resumo: 0 falha(s) em APIs (portais de equipes são apenas informativos).
```

## 5. Ferramentas e justificativas

| Ferramenta | Papel | Por que esta escolha |
|---|---|---|
| **Apache Airflow 2.10** (LocalExecutor) | Orquestração, agendamento, retries, observabilidade | O caso é **batch semanal pós-corrida**: o cron declarativo (`0 6 * * 1`), os TaskGroups que espelham o Medalhão e o backfill por temporada (`Param season`) encaixam direto. LocalExecutor evita Celery/Redis e cabe em máquina de avaliação |
| **PostgreSQL 16** | Camadas Bronze/Silver/Gold e tabelas operacionais | Relacional, com integridade referencial, `jsonb` para o payload bruto, `ON CONFLICT` para idempotência e SQL como linguagem de transformação (ELT dentro do banco) |
| **Docker Compose** | Empacotamento | `docker compose up` sobe tudo do zero; reprodutível para quem avalia |
| **Streamlit** _(Dia 5)_ | Dashboard executivo | Simulação interativa (setor, mercados, pesos) com pouco código e sobe junto no compose |
| **Python + SQL** | Extração (`src/`) e transformação (`sql/`) | Lógica fora das DAGs: `dags/` só orquestra |

**Por que não Prefect?** O fluxo é cron-driven e batch, sem necessidade de eventos ou execução dinâmica; o Airflow oferece a visão em grafo/grade que demonstra as camadas e o histórico de tentativas.
**Por que não MLflow?** O score é um modelo multicritério **explícito e auditável**, não um modelo treinado. O edital torna o MLflow opcional; a prioridade aqui é engenharia de dados, qualidade e idempotência.
**Por que não scraping dentro da DAG?** Os sites das equipes têm proteção anti-bot e mudam de layout; um CSV curado e versionado (com `source_url`, `collected_at` e `evidence_level`) preserva a reprodutibilidade.

## 6. Como executar do zero
_(a preencher no Dia 6, após o teste do zero — o início rápido acima já funciona para subir a infraestrutura)_

## 7. Requisitos do edital → onde está
_(a preencher no Dia 6)_

## 8. Decisões técnicas
_(a preencher ao longo dos Dias 3–6)_

## 9. Testes e evidências
_(a preencher nos Dias 5–6)_

## 10. Estrutura do repositório
_(a preencher no Dia 4; ver árvore em `arquitetura.html` §9)_

## 11. Limitações e próximos passos
_(a preencher no Dia 6)_
