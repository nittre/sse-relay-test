# SSE 중계 시스템

SSE(Server-Sent Events)를 통한 실시간 데이터 스트리밍 중계 시스템입니다. 이 프로젝트는 세 개의 컴포넌트로 구성되어 있으며, 서버 간 데이터를 중계하고 최종적으로 프론트엔드에 실시간으로 전달하는 역할을 수행합니다.

## 📋 목차

- [프로젝트 개요](#프로젝트-개요)
- [시스템 아키텍처](#시스템-아키텍처)
- [컴포넌트별 역할 및 기술](#컴포넌트별-역할-및-기술)
- [데이터 흐름](#데이터-흐름)
- [API 엔드포인트](#api-엔드포인트)
- [실행 방법](#실행-방법)
- [테스트 방법](#테스트-방법)
- [Simple 프로젝트 (WebFlux 없이 구현)](#simple-프로젝트-webflux-없이-구현)

## 🎯 프로젝트 개요

이 프로젝트는 SSE를 활용하여 서버 간 실시간 데이터 스트리밍을 중계하는 시스템입니다. 메시지를 통채로 전송하거나 청크 단위로 분할하여 스트리밍 방식으로 전송할 수 있습니다.

### 주요 기능

- **통채 메시지 전송**: 전체 메시지를 한 번에 전송
- **청크 단위 스트리밍**: 메시지를 작은 단위로 분할하여 순차적으로 전송 (첫 번째 청크부터 즉시 전송)
- **실시간 스트리밍**: SSE를 통한 실시간 데이터 전달
- **서버 간 중계**: api-server-01이 api-server-02와 sse-client-fr 사이의 중계 역할

## 🏗️ 시스템 아키텍처

```
┌─────────────┐         ┌─────────────┐         ┌─────────────┐
│             │         │             │         │             │
│ api-server- │   SSE   │ api-server- │   SSE   │ sse-client- │
│     -02     │ ──────> │     -01     │ ──────> │     -fr     │
│             │         │             │         │             │
│  (포트:8082)│         │  (포트:8081)│         │  (포트:5173)│
└─────────────┘         └─────────────┘         └─────────────┘
```

### 컴포넌트 역할

1. **api-server-02**: 메시지 수신 및 SSE 서버 역할 (SSE 스트림 제공)
2. **api-server-01**: SSE 클라이언트 및 중계 서버 (api-server-02의 SSE 스트림에 연결하여 데이터 수신, sse-client-fr에 SSE 스트림 제공)
3. **sse-client-fr**: 최종 메시지 수신 및 화면 표시 (프론트엔드)

## 🔧 컴포넌트별 역할 및 기술

### api-server-02 (메시지 발신 서버)

**포트**: 8082

#### 역할

- 외부로부터 메시지를 수신하는 REST API 제공
- 메시지를 통채 또는 청크 단위로 분할하여 처리
- SSE 서버 역할: api-server-01이 연결할 수 있는 SSE 스트림 제공
- POST 요청을 받으면 SSE 스트림을 통해 api-server-01에 데이터 전송
- 청크 단위 전송 시 스트리밍 방식으로 첫 번째 청크부터 즉시 전송
- JSON 인코딩: 메시지를 JSON 문자열로 변환하여 SSE 스트림으로 전송

#### 주요 기술

**Spring Boot 3.5.8**

- 웹 애플리케이션 프레임워크
- REST API 엔드포인트 제공

**Spring WebFlux**

- 리액티브 프로그래밍 지원
- `WebClient`: 비동기 HTTP 클라이언트로 api-server-01과 통신
- `Flux`, `Mono`: 리액티브 스트림 타입으로 비동기 처리

**Project Reactor**

- `Sinks.Many`: SSE 스트림 소스 생성 (멀티캐스트)
- `Flux.fromIterable()`: 컬렉션을 리액티브 스트림으로 변환
- `delayElements()`: 청크 간 시간 지연 설정 (100ms)
- `doOnNext()`: 각 청크를 SSE 스트림으로 전송

**Jackson ObjectMapper**

- `writeValueAsString()`: 문자열을 JSON 문자열로 변환 (이스케이프 처리 포함)
- SSE의 data 필드를 JSON 형식으로 전송하여 Spring이 자동 디코딩 가능하도록 함

#### 동작 원리

**통채 메시지 전송 (`POST /sse/test`)**:

1. 요청 바디의 전체 메시지를 수신
2. `ObjectMapper`를 사용하여 메시지를 JSON 문자열로 변환
3. `SseServerService.sendMessage()`로 SSE 스트림에 이벤트 발행
4. api-server-01이 연결된 SSE 스트림을 통해 데이터 수신

**청크 단위 스트리밍 (`POST /sse/test/chunk`)**:

1. 요청 바디의 메시지를 5자 단위로 분할 (`splitIntoChunks()`)
2. `Flux.fromIterable()`로 청크 리스트를 리액티브 스트림으로 변환
3. `delayElements(100ms)`로 청크 간 지연 설정
4. `doOnNext()`를 사용하여 각 청크를 SSE 스트림으로 전송
5. **첫 번째 청크부터 즉시 전송**되어 스트리밍 효과 달성
6. 각 청크는 JSON 문자열로 변환되어 SSE 스트림으로 전송
7. api-server-01이 연결된 SSE 스트림을 통해 순차적으로 데이터 수신

#### 주요 클래스

- **`SseController`**: REST API 엔드포인트 제공

  - `sendSseMessage()`: 통채 메시지를 SSE 스트림으로 전송
  - `sendSseMessageChunked()`: 청크 단위 스트리밍 전송
  - `splitIntoChunks()`: 메시지 청크 분할 로직

- **`SseStreamController`**: SSE 스트림 엔드포인트 제공

  - `streamEvents()`: api-server-01이 연결하는 SSE 엔드포인트 (`GET /sse/stream`)

- **`SseServerService`**: SSE 스트림 관리 및 메시지 전송
  - `sendMessage()`: 통채 메시지를 JSON 문자열로 변환하여 SSE 스트림으로 전송
  - `sendChunk()`: 청크를 JSON 문자열로 변환하여 SSE 스트림으로 전송
  - `toJsonString()`: 문자열을 JSON 문자열로 안전하게 변환 (이스케이프 처리)
  - `getEventStream()`: SSE 스트림 제공

---

### api-server-01 (SSE 중계 서버)

**포트**: 8081

#### 역할

- **SSE 클라이언트**: WebClient를 사용하여 api-server-02의 SSE 스트림에 연결
- **SSE 서버**: sse-client-fr에 SSE 스트림 제공
- api-server-02로부터 SSE 스트림을 통해 메시지 수신
- 수신한 메시지를 SSE 스트림을 통해 sse-client-fr에 실시간 전달
- 통채 메시지와 청크 메시지를 구분하여 처리
- 여러 클라이언트가 동시에 연결할 수 있는 멀티캐스트 스트림 제공

#### 주요 기술

**Spring Boot 3.5.8**

- 웹 애플리케이션 프레임워크
- REST API 및 SSE 엔드포인트 제공

**Spring WebFlux**

- 리액티브 프로그래밍 지원
- `WebClient`: api-server-02의 SSE 스트림에 연결하는 클라이언트
- `ServerSentEvent`: SSE 이벤트 모델
- `Flux`: 여러 클라이언트에 동시에 스트림 제공
- `ParameterizedTypeReference`: 제네릭 타입을 명시하여 SSE 스트림 수신

**Project Reactor - Sinks**

- `Sinks.Many`: 멀티캐스트 스트림 소스 생성
  - `multicast()`: 여러 구독자가 동시에 연결 가능
  - `onBackpressureBuffer()`: 백프레셔 처리로 메모리 안전성 보장
- `tryEmitNext()`: 이벤트를 스트림에 발행

#### 동작 원리

**SSE 스트림 관리**:

1. `SseRelayService`에서 `Sinks.Many`를 사용하여 스트림 소스 생성
2. `clientSink`: sse-client-fr용 스트림 (멀티캐스트)

**SSE 클라이언트 연결** (`SseClientService`):

1. 서버 시작 시 `@PostConstruct`에서 자동으로 api-server-02의 SSE 스트림에 연결
2. `WebClient.get()`으로 `http://localhost:8082/sse/stream`에 연결
3. `ParameterizedTypeReference<ServerSentEvent<String>>`로 타입 명시
4. `accept(MediaType.TEXT_EVENT_STREAM)`으로 SSE 스트림 요청
5. 수신한 이벤트를 `SseRelayService.relayFromServer()`로 전달

**메시지 수신 및 전달**:

1. api-server-02로부터 SSE 스트림을 통해 이벤트 수신
   - `event("message")`: 통채 메시지
   - `event("chunk")`: 청크 메시지
2. Spring이 자동으로 JSON 디코딩하여 원래 텍스트로 변환
3. 수신한 이벤트를 `clientSink.tryEmitNext()`로 스트림에 발행
4. 연결된 모든 클라이언트(sse-client-fr)에 자동으로 전달

**SSE 스트림 제공 (`GET /sse/stream`)**:

1. 클라이언트가 SSE 연결 요청
2. `clientSink.asFlux()`로 스트림 반환
3. `Content-Type: text/event-stream`으로 설정
4. 이벤트가 발행될 때마다 자동으로 클라이언트에 전송

#### 주요 클래스

- **`SseController`**: SSE 엔드포인트 제공

  - `streamEvents()`: sse-client-fr이 연결하는 SSE 스트림 제공

- **`SseClientService`**: api-server-02의 SSE 스트림에 연결하는 클라이언트

  - `connectToServer()`: 서버 시작 시 api-server-02의 SSE 스트림에 자동 연결
  - `WebClient`를 사용하여 SSE 스트림 구독
  - 수신한 이벤트를 `SseRelayService`로 전달

- **`SseRelayService`**: SSE 스트림 관리 및 메시지 중계

  - `relayFromServer()`: api-server-02로부터 받은 SSE 이벤트를 클라이언트에 전달
  - `getEventStream()`: sse-client-fr용 스트림 반환

- **`WebClientConfig`**: WebClient 빈 설정
  - `webClient()`: api-server-02의 SSE 스트림에 연결하기 위한 WebClient 빈 제공

---

### sse-client-fr (프론트엔드 클라이언트)

**포트**: 5173 (Vite 기본 포트)

#### 역할

- api-server-01의 SSE 스트림에 연결
- 실시간으로 수신한 메시지를 화면에 표시
- 통채 메시지와 청크 메시지를 구분하여 처리
- 청크 메시지는 누적하여 표시

#### 주요 기술

**React 19.2.0**

- UI 라이브러리
- 함수형 컴포넌트 및 Hooks 사용
- `useState`: 메시지 상태 관리
- `useEffect`: SSE 연결 및 정리
- `useRef`: EventSource 인스턴스 참조 관리

**TypeScript**

- 타입 안전성 제공
- 컴파일 타임 오류 검출

**Vite 7.2.4**

- 빠른 개발 서버 및 빌드 도구
- HMR(Hot Module Replacement) 지원

**EventSource API (브라우저 네이티브)**

- SSE 클라이언트 구현
- `new EventSource(url)`: SSE 연결 생성
- `addEventListener()`: 이벤트 타입별 처리
  - `"message"`: 통채 메시지
  - `"chunk"`: 청크 메시지
- 자동 재연결 지원

#### 동작 원리

**SSE 연결**:

1. 컴포넌트 마운트 시 `useEffect`에서 `EventSource` 생성
2. `http://localhost:8081/sse/stream`에 연결
3. `onopen`: 연결 성공 시 상태 업데이트
4. `onerror`: 연결 오류 시 상태 업데이트

**메시지 수신 및 처리**:

1. **통채 메시지** (`addEventListener("message")`):

   - `event.data`를 받아서 `messages` 배열에 추가
   - 개별 메시지 항목으로 화면에 표시

2. **청크 메시지** (`addEventListener("chunk")`):
   - `event.data`를 받아서 `currentChunkMessage`에 누적
   - `prev + event.data`로 문자열 연결
   - 실시간으로 업데이트되어 화면에 표시

**UI 렌더링**:

- 통채 메시지: 파란색 테두리, 개별 항목으로 표시
- 청크 메시지: 녹색 테두리, 누적된 문자열로 표시
- 연결 상태 표시 및 메시지 지우기 기능

#### 주요 컴포넌트

- **`App.tsx`**: 메인 컴포넌트

  - SSE 연결 관리
  - 메시지 상태 관리
  - UI 렌더링

- **`App.css`**: 스타일링
  - 메시지 항목 스타일
  - 통채/청크 메시지 구분 스타일
  - 애니메이션 효과

---

## 🔄 데이터 흐름

### 통채 메시지 전송 흐름

```
1. 클라이언트 → api-server-02: POST /sse/test
   Body: "안녕하세요 이것은 테스트 메시지입니다"

2. api-server-02: SseServerService.sendMessage() 호출
   → ObjectMapper로 JSON 문자열 변환: "\"안녕하세요 이것은 테스트 메시지입니다\""
   → ServerSentEvent 생성 (event: "message", data: JSON 문자열)
   → sink에 이벤트 발행

3. api-server-02 → api-server-01: SSE Event (text/event-stream)
   event: message
   data: "안녕하세요 이것은 테스트 메시지입니다" (JSON 문자열)

4. api-server-01: SseClientService가 SSE 스트림에서 이벤트 수신
   → Spring이 자동으로 JSON 디코딩: "안녕하세요 이것은 테스트 메시지입니다"
   → SseRelayService.relayFromServer() 호출
   → clientSink에 이벤트 발행

5. api-server-01 → sse-client-fr: SSE Event
   event: message
   data: 안녕하세요 이것은 테스트 메시지입니다

6. sse-client-fr: addEventListener("message")로 수신
   → messages 배열에 추가
   → 화면에 파란색 테두리로 표시
```

### 청크 단위 스트리밍 흐름

```
1. 클라이언트 → api-server-02: POST /sse/test/chunk
   Body: "안녕하세요 이것은 테스트 메시지입니다"

2. api-server-02: 메시지를 5자씩 분할
   ["안녕하세", "요 이것", "은 테스", "트 메시", "지입니다"]

3. api-server-02: Flux.fromIterable()로 스트림 생성
   → delayElements(100ms)로 시간 지연 설정
   → doOnNext()로 각 청크를 SSE 스트림으로 전송

4. 첫 번째 청크 "안녕하세" 즉시 전송
   api-server-02: SseServerService.sendChunk() 호출
   → ObjectMapper로 JSON 문자열 변환: "\"안녕하세\""
   → ServerSentEvent 생성 (event: "chunk", data: JSON 문자열)
   → sink에 이벤트 발행

   api-server-02 → api-server-01: SSE Event (text/event-stream)
   event: chunk
   data: "안녕하세" (JSON 문자열)

   api-server-01: SseClientService가 SSE 스트림에서 이벤트 수신
   → Spring이 자동으로 JSON 디코딩: "안녕하세"
   → SseRelayService.relayFromServer() 호출
   → clientSink에 이벤트 발행

   api-server-01 → sse-client-fr: SSE Event
   event: chunk
   data: 안녕하세

   sse-client-fr: addEventListener("chunk")로 수신
   → currentChunkMessage = "안녕하세"
   → 화면에 녹색 테두리로 표시

5. 100ms 후 두 번째 청크 "요 이것" 전송
   → 동일한 과정 반복
   → currentChunkMessage = "안녕하세요 이것"
   → 화면 업데이트

6. ... (순차적으로 모든 청크 전송)
```

## 🔌 API 엔드포인트

### api-server-02

#### POST /sse/test

통채 메시지 전송 (SSE 스트림으로 전송)

**Request**:

```http
POST /sse/test
Content-Type: text/plain

안녕하세요 이것은 테스트 메시지입니다
```

**Response**:

```
Message sent via SSE
```

#### POST /sse/test/chunk

청크 단위 메시지 전송 (SSE 스트리밍)

**Request**:

```http
POST /sse/test/chunk
Content-Type: text/plain

안녕하세요 이것은 테스트 메시지입니다
```

**Response**:

```
All chunks sent successfully via SSE streaming
```

#### GET /sse/stream

SSE 스트림 연결 (api-server-01이 연결)

**Response**:

```
Content-Type: text/event-stream

event: message
data: "안녕하세요"

event: chunk
data: "안녕하세"

event: chunk
data: "요 이것"
```

### api-server-01

#### GET /sse/stream

SSE 스트림 연결 (sse-client-fr에서 연결)

**Response**:

```
Content-Type: text/event-stream

event: message
data: 안녕하세요

event: chunk
data: 안녕하세

event: chunk
data: 요 이것
```

## 🚀 실행 방법

### 사전 요구사항

- Java 17 이상
- Node.js 18 이상 (프론트엔드용)
- Gradle (또는 Gradle Wrapper)

### 1. api-server-01 실행

```bash
cd api-server-01
./gradlew bootRun
```

서버가 `http://localhost:8081`에서 실행됩니다.

### 2. api-server-02 실행

```bash
cd api-server-02
./gradlew bootRun
```

서버가 `http://localhost:8082`에서 실행됩니다.

### 3. sse-client-fr 실행

```bash
cd sse-client-fr
yarn install  # 또는 npm install
yarn dev      # 또는 npm run dev
```

클라이언트가 `http://localhost:5173`에서 실행됩니다.

**주의**: 실행 순서는 api-server-01 → api-server-02 → sse-client-fr 순서로 실행하는 것을 권장합니다.

## 🧪 테스트 방법

### 통채 메시지 전송 테스트

```bash
curl -X POST http://localhost:8082/sse/test \
  -H "Content-Type: text/plain" \
  -d "안녕하세요 이것은 테스트 메시지입니다"
```

**예상 결과**:

- sse-client-fr 화면에 완전한 메시지가 파란색 테두리로 표시됨
- 개별 메시지 항목으로 추가됨

### 청크 단위 메시지 전송 테스트

```bash
curl -X POST http://localhost:8082/sse/test/chunk \
  -H "Content-Type: text/plain" \
  -d "안녕하세요 이것은 테스트 메시지입니다"
```

**예상 결과**:

- sse-client-fr 화면에 청크가 순차적으로 누적되어 표시됨
- 녹색 테두리로 표시됨
- "안녕하세" → "안녕하세요 이것" → "안녕하세요 이것은 테스" → ... 순서로 업데이트됨
- 각 청크는 약 100ms 간격으로 전송됨

### 브라우저에서 확인

1. 브라우저에서 `http://localhost:5173` 접속
2. 개발자 도구 콘솔에서 SSE 연결 상태 확인
3. 위의 curl 명령어 실행
4. 화면에서 메시지 수신 확인

## 📝 주요 구현 세부사항

### SSE 이벤트 타입

- **`message`**: 통채 메시지

  - 클라이언트에서 `addEventListener('message')`로 수신
  - 개별 메시지로 처리

- **`chunk`**: 청크 메시지
  - 클라이언트에서 `addEventListener('chunk')`로 수신
  - 누적하여 표시

### 리액티브 스트림 처리

- **Flux**: 여러 데이터를 비동기적으로 처리
- **Mono**: 단일 데이터를 비동기적으로 처리
- **Sinks.Many**: 멀티캐스트 스트림 소스 생성
  - 여러 구독자가 동시에 연결 가능
  - 백프레셔 처리로 메모리 안전성 보장

### 스트리밍 최적화

- **첫 청크부터 즉시 전송**: 전체 데이터를 기다리지 않고 첫 번째 청크가 준비되는 즉시 전송
- **비동기 순차 처리**: `doOnNext()`를 사용하여 각 청크를 순차적으로 SSE 스트림으로 전송
- **백프레셔 처리**: `onBackpressureBuffer()`로 메모리 안전성 보장

### JSON 인코딩/디코딩

- **api-server-02**: `ObjectMapper.writeValueAsString()`으로 문자열을 JSON 문자열로 변환
  - 예: `"Lorem"` → `"\"Lorem\""`
  - 이스케이프 문자 자동 처리
- **api-server-01**: Spring이 자동으로 JSON 디코딩하여 원래 텍스트로 변환
  - 예: `"\"Lorem\""` → `"Lorem"`
  - `ParameterizedTypeReference<ServerSentEvent<String>>`로 타입 명시

### CORS 설정

- api-server-01에 `@CrossOrigin(origins = "*")` 설정
- 프론트엔드에서 SSE 연결 허용

## 🔍 로그 확인

각 서버의 콘솔에서 다음 로그를 확인할 수 있습니다:

- **api-server-02**: 메시지 수신, 청크 분할, JSON 변환, SSE 스트림 발행 로그
- **api-server-01**: SSE 스트림 연결, 이벤트 수신, JSON 디코딩, 클라이언트에 전달 로그
- **sse-client-fr**: 브라우저 콘솔에서 SSE 이벤트 수신 로그

## 📚 참고 자료

- [Server-Sent Events (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events)
- [Spring WebFlux Documentation](https://docs.spring.io/spring-framework/reference/web/webflux.html)
- [Project Reactor Documentation](https://projectreactor.io/docs/core/release/reference/)
- [React Hooks Documentation](https://react.dev/reference/react)

---

# Simple 프로젝트 (WebFlux 없이 구현)

Simple 프로젝트는 WebFlux 없이 순수 Spring MVC만 사용하여 구현한 간단한 SSE 중계 시스템입니다. 기존 프로젝트보다 더 단순한 구조로, HTTP POST와 SSE만을 사용합니다.

## 🎯 Simple 프로젝트 개요

Simple 프로젝트는 WebFlux 의존성 없이 Spring MVC의 `SseEmitter`와 `RestTemplate`만을 사용하여 구현되었습니다. 더 단순하고 이해하기 쉬운 구조를 제공합니다.

### 주요 특징

- **WebFlux 없음**: 순수 Spring MVC만 사용
- **단순한 HTTP 통신**: api-server-simple-02 → api-server-simple-01은 HTTP POST 사용
- **SseEmitter 사용**: Spring MVC의 표준 SSE 구현 사용
- **RestTemplate**: 동기 방식의 HTTP 클라이언트 사용

## 🏗️ Simple 시스템 아키텍처

```
┌─────────────┐         ┌─────────────┐         ┌─────────────┐
│             │         │             │         │             │
│ api-server- │  HTTP   │ api-server- │   SSE   │ sse-client- │
│ simple-02   │  POST   │ simple-01   │ ──────> │ fr-simple   │
│             │ ──────> │             │         │             │
│  (포트:8084)│         │  (포트:8083)│         │  (포트:5173)│
└─────────────┘         └─────────────┘         └─────────────┘
```

### 컴포넌트 역할

1. **api-server-simple-02**: 메시지 수신 및 HTTP POST로 api-server-simple-01에 전달
2. **api-server-simple-01**: HTTP POST로 메시지 수신, SSE로 sse-client-fr-simple에 전달
3. **sse-client-fr-simple**: 최종 메시지 수신 및 화면 표시 (프론트엔드)

## 🔧 Simple 컴포넌트별 역할 및 기술

### api-server-simple-02 (메시지 발신 서버)

**포트**: 8084

#### 역할

- 외부로부터 메시지를 수신하는 REST API 제공
- HTTP POST로 api-server-simple-01에 메시지 전달
- 여러 서버와 HTTP 통신 가능 (RestTemplate 사용)

#### 주요 기술

**Spring Boot 3.5.8**

- 웹 애플리케이션 프레임워크
- REST API 엔드포인트 제공

**RestTemplate**

- 동기 방식의 HTTP 클라이언트
- `postForEntity()`: HTTP POST 요청 전송
- Thread-safe하여 여러 서버와 동시 통신 가능
- Connection pooling 지원

#### 동작 원리

**메시지 전송 (`POST /sse/test`)**:

1. 요청 바디의 메시지를 수신
2. `RestTemplate`을 사용하여 api-server-simple-01에 HTTP POST 전송
3. `Content-Type: text/plain`으로 설정
4. api-server-simple-01이 메시지 수신 후 SSE로 클라이언트에 전달

#### 주요 클래스

- **`SseController`**: REST API 엔드포인트 제공

  - `sendMessage()`: 메시지를 HTTP POST로 api-server-simple-01에 전달

- **`RestTemplateConfig`**: RestTemplate 빈 설정
  - `restTemplate()`: RestTemplate 빈 등록 (타임아웃 설정 포함)

---

### api-server-simple-01 (SSE 중계 서버)

**포트**: 8083

#### 역할

- HTTP POST로 api-server-simple-02로부터 메시지 수신
- SSE 서버 역할: sse-client-fr-simple에 SSE 스트림 제공
- 수신한 메시지를 SSE 스트림을 통해 클라이언트에 실시간 전달
- 여러 클라이언트가 동시에 연결할 수 있는 멀티캐스트 스트림 제공

#### 주요 기술

**Spring Boot 3.5.8**

- 웹 애플리케이션 프레임워크
- REST API 및 SSE 엔드포인트 제공

**SseEmitter (Spring MVC)**

- Spring MVC의 표준 SSE 구현
- `SseEmitter`: SSE 연결을 나타내는 객체
- `send()`: 이벤트 전송
- `onCompletion()`, `onTimeout()`, `onError()`: 생명주기 콜백

**CopyOnWriteArrayList**

- Thread-safe한 리스트
- 여러 클라이언트의 SseEmitter를 안전하게 관리

#### 동작 원리

**HTTP POST 수신 (`POST /sse/receive`)**:

1. api-server-simple-02로부터 HTTP POST 요청 수신
2. 요청 바디의 메시지를 추출
3. `SseService.sendMessage()` 호출
4. 연결된 모든 클라이언트에 SSE 이벤트 전송

**SSE 스트림 제공 (`GET /sse/stream`)**:

1. 클라이언트가 SSE 연결 요청
2. `SseEmitter` 생성 (타임아웃 없음)
3. `CopyOnWriteArrayList`에 추가
4. 연결 해제 시 자동으로 리스트에서 제거
5. 메시지 수신 시 모든 클라이언트에 브로드캐스트

#### 주요 클래스

- **`SseController`**: REST API 및 SSE 엔드포인트 제공

  - `receiveMessage()`: HTTP POST로 메시지 수신
  - `streamEvents()`: SSE 스트림 제공

- **`SseService`**: SSE 스트림 관리 및 메시지 전송
  - `createEmitter()`: 새로운 SSE 연결 생성
  - `sendMessage()`: 모든 클라이언트에 메시지 브로드캐스트

---

### sse-client-fr-simple (프론트엔드 클라이언트)

**포트**: 5173 (Vite 기본 포트)

#### 역할

- api-server-simple-01의 SSE 스트림에 연결
- 실시간으로 수신한 메시지를 화면에 표시

#### 주요 기술

**React 19.2.0**

- UI 라이브러리
- 함수형 컴포넌트 및 Hooks 사용
- `useState`: 메시지 상태 관리
- `useEffect`: SSE 연결 및 정리
- `useRef`: EventSource 인스턴스 참조 관리

**TypeScript**

- 타입 안전성 제공
- 컴파일 타임 오류 검출

**Vite 7.2.4**

- 빠른 개발 서버 및 빌드 도구
- HMR(Hot Module Replacement) 지원

**EventSource API (브라우저 네이티브)**

- SSE 클라이언트 구현
- `new EventSource(url)`: SSE 연결 생성
- `addEventListener("message")`: 메시지 이벤트 처리
- 자동 재연결 지원

#### 동작 원리

**SSE 연결**:

1. 컴포넌트 마운트 시 `useEffect`에서 `EventSource` 생성
2. `http://localhost:8083/sse/stream`에 연결
3. `onopen`: 연결 성공 시 상태 업데이트
4. `onerror`: 연결 오류 시 상태 업데이트

**메시지 수신 및 처리**:

1. `addEventListener("message")`로 메시지 수신
2. `event.data`를 받아서 `messages` 배열에 추가
3. 화면에 메시지 표시

**UI 렌더링**:

- 메시지 목록 표시
- 연결 상태 표시
- 메시지 지우기 기능

#### 주요 컴포넌트

- **`App.tsx`**: 메인 컴포넌트

  - SSE 연결 관리
  - 메시지 상태 관리
  - UI 렌더링

- **`App.css`**: 스타일링
  - 메시지 항목 스타일
  - 애니메이션 효과

---

## 🔄 Simple 데이터 흐름

```
1. 클라이언트 → api-server-simple-02: POST /sse/test
   Body: "안녕하세요 이것은 테스트 메시지입니다"

2. api-server-simple-02: RestTemplate.postForEntity() 호출
   → HTTP POST 요청 생성
   → Content-Type: text/plain

3. api-server-simple-02 → api-server-simple-01: HTTP POST
   POST /sse/receive
   Body: "안녕하세요 이것은 테스트 메시지입니다"

4. api-server-simple-01: SseController.receiveMessage() 수신
   → SseService.sendMessage() 호출
   → 모든 클라이언트의 SseEmitter에 이벤트 전송

5. api-server-simple-01 → sse-client-fr-simple: SSE Event
   event: message
   data: 안녕하세요 이것은 테스트 메시지입니다

6. sse-client-fr-simple: addEventListener("message")로 수신
   → messages 배열에 추가
   → 화면에 표시
```

## 🔌 Simple API 엔드포인트

### api-server-simple-02

#### POST /sse/test

메시지를 api-server-simple-01에 HTTP POST로 전달

**Request**:

```http
POST /sse/test
Content-Type: text/plain

안녕하세요 이것은 테스트 메시지입니다
```

**Response**:

```
Message forwarded successfully
```

### api-server-simple-01

#### POST /sse/receive

api-server-simple-02로부터 HTTP POST로 메시지 수신

**Request**:

```http
POST /sse/receive
Content-Type: text/plain

안녕하세요 이것은 테스트 메시지입니다
```

**Response**:

```
Message received and forwarded via SSE
```

#### GET /sse/stream

SSE 스트림 연결 (sse-client-fr-simple에서 연결)

**Response**:

```
Content-Type: text/event-stream

event: message
data: 안녕하세요 이것은 테스트 메시지입니다
```

## 🚀 Simple 실행 방법

### 사전 요구사항

- Java 17 이상
- Node.js 18 이상 (프론트엔드용)
- Gradle (또는 Gradle Wrapper)

### 1. api-server-simple-01 실행

```bash
cd api-server-simple-01
./gradlew bootRun
```

서버가 `http://localhost:8083`에서 실행됩니다.

### 2. api-server-simple-02 실행

```bash
cd api-server-simple-02
./gradlew bootRun
```

서버가 `http://localhost:8084`에서 실행됩니다.

### 3. sse-client-fr-simple 실행

```bash
cd sse-client-fr-simple
yarn install  # 또는 npm install
yarn dev      # 또는 npm run dev
```

클라이언트가 `http://localhost:5173`에서 실행됩니다.

**주의**: 실행 순서는 api-server-simple-01 → api-server-simple-02 → sse-client-fr-simple 순서로 실행하는 것을 권장합니다.

## 🧪 Simple 테스트 방법

### 메시지 전송 테스트

```bash
curl -X POST http://localhost:8084/sse/test \
  -H "Content-Type: text/plain" \
  -d "안녕하세요 이것은 테스트 메시지입니다"
```

**예상 결과**:

- sse-client-fr-simple 화면에 메시지가 표시됨
- 메시지 목록에 추가됨

### 브라우저에서 확인

1. 브라우저에서 `http://localhost:5173` 접속
2. 개발자 도구 콘솔에서 SSE 연결 상태 확인
3. 위의 curl 명령어 실행
4. 화면에서 메시지 수신 확인

## 📝 Simple 주요 구현 세부사항

### SseEmitter 사용

- **생성**: `new SseEmitter(Long.MAX_VALUE)` - 타임아웃 없음
- **이벤트 전송**: `emitter.send(SseEmitter.event().name("message").data(message))`
- **생명주기 관리**: `onCompletion()`, `onTimeout()`, `onError()` 콜백

### RestTemplate 설정

- **타임아웃 설정**: 연결 타임아웃 5초, 읽기 타임아웃 5초
- **Thread-safe**: 여러 서버와 동시 통신 가능
- **Connection pooling**: 효율적인 연결 관리

### 멀티캐스트 스트림

- **CopyOnWriteArrayList**: Thread-safe한 클라이언트 관리
- **브로드캐스트**: 모든 연결된 클라이언트에 동시 전송
- **자동 정리**: 연결 해제 시 자동으로 리스트에서 제거

### CORS 설정

- api-server-simple-01에 `@CrossOrigin(origins = "*")` 설정
- 프론트엔드에서 SSE 연결 허용

## 🔍 Simple 로그 확인

각 서버의 콘솔에서 다음 로그를 확인할 수 있습니다:

- **api-server-simple-02**: 메시지 수신, HTTP POST 전송 로그
- **api-server-simple-01**: HTTP POST 수신, SSE 클라이언트 연결, 메시지 전송 로그
- **sse-client-fr-simple**: 브라우저 콘솔에서 SSE 이벤트 수신 로그

## 📊 기존 프로젝트 vs Simple 프로젝트 비교

| 항목                | 기존 프로젝트               | Simple 프로젝트           |
| ------------------- | --------------------------- | ------------------------- |
| **WebFlux**         | 사용 (SSE 클라이언트/서버)  | 사용 안 함                |
| **서버 간 통신**    | SSE 스트리밍                | HTTP POST                 |
| **SSE 구현**        | Flux<ServerSentEvent>       | SseEmitter                |
| **HTTP 클라이언트** | WebClient (비동기)          | RestTemplate (동기)       |
| **복잡도**          | 높음 (리액티브 프로그래밍)  | 낮음 (동기 방식)          |
| **의존성**          | spring-boot-starter-webflux | spring-boot-starter-web만 |
| **학습 곡선**       | 높음                        | 낮음                      |
| **성능**            | 비동기 처리로 높음          | 동기 처리로 적절함        |

## 📚 참고 자료

- [Server-Sent Events (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events)
- [Spring MVC SseEmitter Documentation](https://docs.spring.io/spring-framework/reference/web/servlet.html#mvc-ann-async-sse)
- [RestTemplate Documentation](https://docs.spring.io/spring-framework/reference/integration/rest-clients.html#rest-resttemplate)
- [React Hooks Documentation](https://react.dev/reference/react)
