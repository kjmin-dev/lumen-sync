# Lumen Sync

[English](README.md)

별도의 무거운 PostgreSQL 논리 복제 클러스터나 상용 클라우드 종속 없이 SQLite와 엣지 런타임 위에서 동작하는 로컬 퍼스트(Local-First) 델타 동기화 · 서버 권위형 Mutator · 바이너리 Presence 엔진입니다.

클라이언트는 오프라인 상태에서도 즉시 낙관적(Optimistic) 쓰기를 반영하고 큐에 보관하며, 서버(`lumen-sync-server` 단일 바이너리 또는 Cloudflare Durable Objects 코디네이터)는 클라이언트별 단조 증가 `last_mutation_id` 워터마크와 경계 설정된 Hybrid Logical Clock(HLC)으로 중복 재전송을 제거하고 비즈니스 불변식을 검증합니다.

- [설계 문서](docs/design.md) — 순수 CRDT 및 Postgres 논리 복제 대비 설계 판정, HLC 드리프트 상한, `LS` 바이너리 프레임 명세, 리베이스 불변식
- [로드맵 및 검증 기준](ROADMAP.md) — 마일스톤 완료 조건과 수렴 테스트 게이트
- [작업 규칙](AGENTS.md) — 크레이트·패키지 경계 및 `mise` 명령어

## 구성

| 경로                       | 스택                                               | 역할                                                                                               |
| -------------------------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `crates/lumen-sync-core`   | Rust 1.100, SQLite WAL                             | HLC 시계, `LS` 바이너리 프레임 코덱, 멱등성 워터마크 기반 `SqliteAuthorityEngine`                  |
| `crates/lumen-sync-server` | Rust 1.100, Hyper, Tokio                           | 독립 실행형 동기화 데몬 (`lumen-sync-server`, HTTP `/v1/sync` · WebSocket `/v1/ws`)                |
| `crates/lumen-sync-client` | Rust 1.100, Tokio, rustls                          | 네이티브 replica: 낙관적 `SyncEngine`, 상태 기계로 분리된 WebSocket 세션, 소켓 스레드              |
| `crates/lumen-sync-gpui`   | Rust 1.100, GPUI                                   | `@xds` 등 GPUI 데스크톱 앱용 `SyncStore`·`Query` 엔티티                                            |
| `packages/core`            | TypeScript 7.1 (`tsrs`)                            | `@lumen-sync/core` 낙관적 `SyncEngine`, 리베이스 상태 머신, `PresenceRoom`, HTTP·WebSocket 전송    |
| `packages/edge`            | Cloudflare Workers, Durable Objects SQLite, D1     | `@lumen-sync/edge` Hibernation-safe WebSocket Presence 지원 `EdgeSyncCoordinator` 및 `D1Authority` |
| `packages/opfs`            | SQLite WASM, OPFS, Web Worker                      | `@lumen-sync/opfs` 브라우저 영속화: 탭을 닫거나 새로고침해도 replica와 오프라인 큐 유지            |
| `packages/react`           | React 19, TypeScript 7.1                           | `@lumen-sync/react` 훅 (`SyncProvider`, `useQuery`, `useMutate`, `useSyncStatus`)                  |
| `packages/solid`           | Solid 2, TypeScript 7.1                            | `@lumen-sync/solid`: 같은 API를 accessor로 제공                                                    |
| `packages/vue`             | Vue 3.5, TypeScript 7.1                            | `@lumen-sync/vue`: 같은 API를 shallow ref로 제공                                                   |
| `packages/svelte`          | Svelte 5, TypeScript 7.1                           | `@lumen-sync/svelte`: 같은 API를 `{ current }` 값으로 제공                                         |
| `apps/console`             | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | 분할 화면 네트워크 파티션 · 리베이스 시뮬레이션 콘솔                                               |

## 문서

[lumen-sync.studiocyf.app](https://lumen-sync.studiocyf.app)에서 모두 볼 수 있고, 브라우저에서 바로 써 보는 데모와 코딩 에이전트용 [llms.txt](https://lumen-sync.studiocyf.app/llms.txt)도 있습니다. 문서는 영어로 되어 있습니다.

- [시작하기](docs/getting-started.md): 오프라인에서도 동작하는 공유 할 일 목록을 React로 만듭니다.
- [Shape, 인증, 권한](docs/authorization.md): 누가 어떤 행을 받고 수정할 수 있는지 정합니다.
- [배포와 운영](docs/operations.md): 직접 운영하는 서버와 Cloudflare, 백업, 제한, 문제 해결을 다룹니다.
- [API 레퍼런스](docs/api.md): TypeScript 패키지의 API입니다.
- [설계](docs/design.md): 일관성 모델과 통신 프로토콜입니다.

## 설치

아직 알파 단계라 버전이 올라가면서 API, 통신 프로토콜, 저장 스키마가 바뀔 수 있습니다.

```sh
npm install @lumen-sync/core @lumen-sync/react # 또는 @lumen-sync/solid, @lumen-sync/svelte, @lumen-sync/vue
npm install @lumen-sync/opfs                   # 브라우저에 replica 저장
npm install @lumen-sync/edge                   # Cloudflare Workers용 서버(authority)
```

`lumen-sync-server` 실행 파일은 [릴리스 페이지](https://github.com/kjmin-dev/lumen-sync/releases)에서 받을 수 있습니다. Rust 크레이트는 crates.io에 없으므로 git 의존성으로 사용합니다.

## 시작하기

이 저장소에서 개발하려면:

```sh
mise trust
mise install
mise run check
```

동기화 서버와 분할 화면 콘솔 실행(Vite가 `/v1`, `/healthz`를 `127.0.0.1:4480`으로 프록시하며, `LUMEN_SYNC_SERVER`로 변경 가능):

```sh
cargo run -p lumen-sync-server -- --db :memory: --listen 127.0.0.1:4480
pnpm dev:console
```

콘솔의 두 replica는 WebSocket(`/v1/ws`)으로 실시간 동기화되며, 행에 마우스를 올리면 다른 replica에 선택 상태(presence)가 표시됩니다. 두 replica는 OPFS에 저장되므로 오프라인 쓰기 후 새로고침해도 큐가 그대로 복원됩니다.

localhost 밖으로 노출할 때는 토큰과 허용할 브라우저 origin을 지정합니다(전체 제한·타임아웃 옵션은 `--help`):

```sh
LUMEN_SYNC_AUTH_TOKEN=change-me-to-a-long-random-token \
  cargo run -p lumen-sync-server -- --db lumen-sync.db --listen 0.0.0.0:4480 \
  --cors-origin https://app.example
```

## 프레임워크 바인딩

React, Solid, Vue, Svelte 바인딩은 provider 아래에서 같은 API(`useQuery`, `useMutate`, `useSyncStatus`, `useConnection`, `useSyncEngine`)를 씁니다. `tasks`를 읽는 컴포넌트는 다른 테이블에 쓰거나, replica 상태가 바뀌거나, 이미 화면에 있는 행을 서버가 확정해도 다시 렌더링되지 않습니다. 네 프레임워크 모두 [하나의 공용 테스트](packages/core/test/bindings.suite.ts)로 이를 검증합니다.

| 프레임워크 | 엔진 제공                                                             | 행 읽기                                          |
| ---------- | --------------------------------------------------------------------- | ------------------------------------------------ |
| React 19   | `<SyncProvider engine={engine}>`                                      | `const rows = useQuery('tasks')`                 |
| Solid 2    | `<SyncProvider engine={engine}>`                                      | `const rows = useQuery('tasks')`, `rows()`       |
| Vue 3.5    | `provideSyncEngine(engine)` 또는 `app.provide(syncEngineKey, engine)` | `const rows = useQuery('tasks')`, `rows.value`   |
| Svelte 5   | `provideSyncEngine(engine)`                                           | `const rows = useQuery('tasks')`, `rows.current` |

GPUI 데스크톱 앱은 `lumen-sync-gpui`를 씁니다. `store.query("tasks", cx)`가 돌려주는 엔티티는 그 테이블의 행이 바뀔 때만 알림을 보냅니다. 네이티브 replica는 메모리에만 있으므로, 앱을 종료할 때 큐에 남아 있던 변경은 사라집니다.

## 부분 동기화와 권한

replica는 필요한 행만 구독하는 *shape*를 지정할 수 있고, 언제든 바꿀 수 있습니다.

```ts
engine.setShape({
  tables: [{ table: 'issues', where: [{ field: 'done', op: 'eq', value: false }] }],
});
engine.onRejected(({ table, rowId, reason }) => toast(`${table}/${rowId}: ${reason}`));
```

서버의 정책(policy)은 사용자마다 무엇을 쓰고 읽을 수 있는지 정합니다. 각 변경을 허용, 수정, 거부할 수 있습니다. 거부된 변경은 만든 replica에서 롤백되고, 그 뒤에 쌓인 쓰기는 그대로 적용됩니다.

- **Edge:** `EdgeSyncCoordinator`를 상속해 `policy()`와 `authenticate()`를 재정의하거나, `createD1Handler`에 `policy`와 `authenticate`를 넘깁니다.
- **Rust:** `lumen-sync-server`를 라이브러리로 씁니다. 전체 예제는 [`examples/policy_server.rs`](crates/lumen-sync-server/examples/policy_server.rs)입니다. 빌드된 바이너리는 공유 토큰만 지원합니다.

정확한 규칙과 정책이 다루지 않는 범위는 [설계 문서 §8](docs/design.md#8-shapes-and-authorization)을 참고하세요.

## 영속화

브라우저에서는 `@lumen-sync/opfs`가 replica를 Origin Private File System의 SQLite에 저장합니다. 저장은 전용 Worker에서 수행됩니다. replica를 다시 열면 네트워크 왕복 없이 client id, 기본 행, 대기 큐, 시계가 바로 복원됩니다. 쓰기는 디스크에 확정된 뒤에만 push되며, 한 replica는 한 번에 한 탭에서만 열 수 있습니다.

```ts
import { WebSocketSyncClient } from '@lumen-sync/core';
import { openOpfsReplica } from '@lumen-sync/opfs';

const replica = await openOpfsReplica('issues');
replica.engine.mutate('issues', 'iss-2', { title: '탭을 닫아도 유지' });
new WebSocketSyncClient(replica.engine, { url: 'wss://sync.example/v1/ws' }).start();
```

서버는 `--tombstone-retention-ms`로 오래된 삭제 tombstone을 정리할 수 있습니다. 정리 시점보다 오래 오프라인이었던 replica는 기본 상태를 자동으로 다시 구성합니다. 모든 push는 디스크에 기록된 뒤에 확인됩니다. `--durability normal`은 더 빠르지만 정전 시 이미 확인된 쓰기를 잃을 수 있습니다([상세](docs/design.md#durability)). 백업에서 데이터베이스를 복원한 뒤에는 서버를 `--rotate-authority-id`로 한 번 실행하세요([상세](docs/design.md#resync)).

## Cloudflare Edge 호스트

동일한 동기화·Presence 프로토콜을 Cloudflare Workers 위에서 Durable Object SQLite(`EdgeSyncCoordinator`, Hibernation-safe WebSocket) 또는 Cloudflare D1(`createD1Handler`)으로 실행할 수 있습니다.

```ts
import { createEdgeHandler, EdgeSyncCoordinator } from '@lumen-sync/edge';

export { EdgeSyncCoordinator };
export default createEdgeHandler({
  resolveCoordinatorName: (req) => new URL(req.url).searchParams.get('workspace') ?? 'default',
});
```

Durable Object SQLite 마이그레이션(`new_sqlite_classes`)과 선택적 D1·인증·컴팩션 환경 변수 예시는 [packages/edge/wrangler.jsonc](packages/edge/wrangler.jsonc)를 참고하세요.

## 라이선스

[MIT](LICENSE)
