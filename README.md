## Hi, I'm Jaewon Lee (`vvjeffvv3`)

신뢰할 수 있는 **데이터 파이프라인(Streaming · CDC · Lakehouse)**을 설계하고, 이를 **백엔드·프론트엔드 UI·AI/ML 시스템**까지 엔드투엔드로 연결해 실제 운영 환경에 올리는 엔지니어입니다.

> **Web Portfolio (Interactive & PDF Print):** [**https://vvjeffvv3.github.io**](https://vvjeffvv3.github.io)

단순히 동작하는 프로토타입에 그치지 않고, **스키마 계약(Data Contract) · 멱등성/중복 제거 · 장애 복구 및 정합성 검증**을 통해 운영 중 문제가 재발하지 않는 구조를 만드는 데 집중합니다.

---

### Featured Projects

#### 1. Real-Time E-Commerce Recommendation, Multimodal AI Chatbot & MLOps Platform
* **Repository:** [`encore-ai-campus/MLO01-FINAL-5TEAM`](https://github.com/encore-ai-campus/MLO01-FINAL-5TEAM) · **핵심 코드:** [`data-pipeline/` (`dev`)](https://github.com/encore-ai-campus/MLO01-FINAL-5TEAM/tree/dev/data-pipeline)
* **Role:** **Data Pipeline 전담** · **중반 이후 Backend/AI 서빙 개발 병행 & Backend CODEOWNER** *(PR 75건 병합)*
* **Architecture:** `Web/Replay → Kafka → [Live Direct Decision (Kafka Tx) & Spark Streaming] → Redis & Delta Lake (History / Rejected)` + PostgreSQL(`pgvector`) + BGE-M3/SigLIP AI Shopping Assistant + Airflow / MLflow
* **Key Engineering:**
  * **파이프라인 성능 최적화:** Spark 교차 키 불필요 상태 조회 제거(**Kafka→Redis p95 3.10s→2.09s, 2.5초 내 98.7%**), 480만 행 Delta MERGE 범위 축소(**75.8s→19.3s, 74.5%↓**), 긴 재생 처리량 **172→432건/초**, Spark RocksDB RustFS 340초 지연 `BoundedCheckpoint` 해결 및 실시간 `Kafka 직접 판정(read_committed)` 분리
  * **멀티모달 AI 쇼핑 도우미(챗봇 & 사진 유사도 검색):** **BGE-M3 명칭 벡터**(`pgvector`, 상품 200,458개·속성 1,068,824행 0오차) + **SigLIP 768차원 사진 유사도 검색**(색상·예산 후속 필터, 원본 사진 미저장), 서버 숫자 치환·PII 마스킹·3.047초 폴백(**API 테스트 303건 통과**)
  * **백엔드·서빙 최적화:** Redis 왕복 4→2회 통합으로 **상세 추천 p95 51.7ms→25.3ms(51%↓)**, 동시 노출 503 방지, 토스 테스트 결제·쿠폰 72시간·상품 사진 2,000종 WebP 리뉴얼 구현

#### 2. Playdata Metaverse Series (Vanilla → Pepero Day → Christmas) & CDC Pipeline
* **Series Repositories:**
  * **Vanilla Mode:** [`encore-ai-campus/mlo-01-p3-team2`](https://github.com/encore-ai-campus/mlo-01-p3-team2) — 메타버스 기반 플랫폼 & Track A Transactional Outbox
  * **Pepero Day Event:** [`encore-ai-campus/mlo-01-p4-team2`](https://github.com/encore-ai-campus/mlo-01-p4-team2) — 빼빼로데이 이벤트 맵 · 타겟 광고 & Outbox CDC 파이프라인
  * **Pepero Day Ops Dashboard:** [`playdatametaverse/playdatametaverse-dashboard`](https://github.com/playdatametaverse/playdatametaverse-dashboard) — 이벤트용 매니저 계정 발급 및 미션·보상 관리 대시보드
  * **Christmas Event:** [`playdatametaverse/playdatametaverse-christmas`](https://github.com/playdatametaverse/playdatametaverse-christmas) — 크리스마스 시즌 이벤트 맵 확장 및 운영
  * **Portfolio Showcase:** [`vvjeffvv3/metaverse-for-portfolio`](https://github.com/vvjeffvv3/metaverse-for-portfolio) · **엔코아 공식 블로그 소개:** [Playdata 네이버 블로그](https://blog.naver.com/encore_playdata/224507002013)
* **Role:** **3개 시즌 전체 맵·UI 100% 전담** · Outbox/CDC 데이터 파이프라인 · 이벤트 백엔드/운영 대시보드 구축
* **Architecture:** `PostgreSQL/MySQL Transactional Outbox → Debezium CDC → Kafka → Spark → Delta Lake (Bronze / Silver / Gold)` + Django / WebSocket
* **Verified Impact:**
  * Outbox–Kafka 시간창 정합성 검증: **54,713건 0손실 · 0중복**, 장애 복구 테스트 **715,498건 16초 내 무손실 복구**
  * 실제 라이브 이벤트(70~120명 동시 접속) 운영 및 리소스 최적화: 초기 로딩 **23.4s (51.6MB) → 6.6s (11.4MB, WebP)** 단축, 20유저 이동 P95 **2,197ms → 7ms**

#### 3. Kakao AI TOP 100 — Function Calling AI Agent
* **Repository:** [`vvjeffvv3/kakao-ai-top100`](https://github.com/vvjeffvv3/kakao-ai-top100)
* **Role:** Solo Developer
* **Stack:** `Node.js` · `Google Gemini API (Function Calling)` · `OpenAPI Schema`
* **Key Engineering:**
  * OpenAPI 스키마 기반 동적 툴 생성, 로컬 지식 검색, 결정적(deterministic) 연산 툴 분리로 LLM 환각 최소화
  * 주문 정보 PII 보호 가드레일, 테스트 케이스별 세션 격리, 타임아웃/응답 길이 가드 및 모의/스모크 테스트 하네스 구축

#### 4. Personal Data Engineering Projects & Labs
* [**`convenience-dashboard`**](https://github.com/vvjeffvv3/convenience-dashboard) — 일일 수집 데이터를 `Raw → Silver → Gold → MySQL → Django`로 적재·서빙하는 E2E 파이프라인(운영/테스트 가이드 포함)
* [**`pipeline_simulator`**](https://github.com/vvjeffvv3/pipeline_simulator) & [**`data_engineer_stack`**](https://github.com/vvjeffvv3/data_engineer_stack) — 120개 데이터 플랫폼 도구 간 의존성 검증 시뮬레이터 및 8개 레이어 DE 기술 스택 트레이드오프 아틀라스

---

### Core Stack

| Area | Technologies |
| :--- | :--- |
| **Data Engineering** | `Apache Kafka` · `Apache Spark` · `Delta Lake` · `Debezium (CDC)` · `Apache Airflow` · `Soda` · `Parquet` |
| **Backend & Product** | `Python` · `Django` · `PostgreSQL` · `MySQL` · `Redis` · `JavaScript/HTML/CSS` · `Docker` · `Kubernetes` · `S3 (RustFS)` |
| **AI Systems & MLOps** | `MLflow` · `Conversational Search & Vector Retrieval` · `LLM Function Calling (Gemini)` · `Guardrails & Test Harness` |

---

### Engineering Principles
* **Contract First:** 수집·변환·적재 경계에 스키마와 품질 계약을 두고, 결함 데이터는 침묵하지 않고 격리(Quarantine/Rejected)합니다.
* **Verify Under Failure:** 정상 동작보다 중복·지연·장애 복구 시나리오에서 데이터가 깨지지 않는지 수치로 검증합니다.
* **End-to-End Ownership:** 데이터 파이프라인에 머물지 않고, 실제 사용자가 쓰는 UI·백엔드·운영 대시보드와 AI 소비 지점까지 끝까지 책임집니다.
