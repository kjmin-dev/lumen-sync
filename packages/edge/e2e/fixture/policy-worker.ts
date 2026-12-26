import {
  bearerToken,
  createD1Handler,
  createEdgeHandler,
  type EdgeEnv,
  EdgeSyncCoordinator as BaseCoordinator,
  type Principal,
  type SyncPolicy,
} from '../../src/index.js';

/** The policy of `crates/lumen-sync-server/examples/policy_server.rs`. */
const teamTasks: SyncPolicy = {
  revision: 'team-tasks-1',
  authorize({ subject, claims }, { table, patch, current }) {
    const team = claims['team'];
    if (subject === null || typeof team !== 'string') {
      return { action: 'reject', reason: 'sign in to write' };
    }
    if (table !== 'tasks') return { action: 'reject', reason: `table \`${table}\` is read-only` };
    if (current === null) {
      if (patch === null) return { action: 'accept' };
      return { action: 'rewrite', patch: { ...patch, team, author: subject } };
    }
    if (current['team'] !== team) {
      return { action: 'reject', reason: 'the task belongs to another team' };
    }
    if (patch === null) {
      return current['author'] === subject
        ? { action: 'accept' }
        : { action: 'reject', reason: 'only the author may delete a task' };
    }
    return 'team' in patch || 'author' in patch
      ? { action: 'reject', reason: 'team and author cannot be changed' }
      : { action: 'accept' };
  },
  audience: (_table, _rowId, fields) =>
    fields['public'] === true ? 'everyone' : [String(fields['team'])],
  scopes: ({ claims }) => (typeof claims['team'] === 'string' ? [claims['team']] : []),
};

function authenticate(request: Request): Principal | null {
  const [user, team, secret] = bearerToken(request.headers)?.split('.') ?? [];
  return user && team && secret === 'demo-secret' ? { subject: user, claims: { team } } : null;
}

export class EdgeSyncCoordinator extends BaseCoordinator {
  protected override policy(): SyncPolicy {
    return teamTasks;
  }

  protected override authenticate(request: Request): Principal | null {
    return authenticate(request);
  }
}

const durable = createEdgeHandler();
const d1 = createD1Handler({ policy: teamTasks, authenticate });

export default {
  fetch(request, env, ctx) {
    const { fetch } = env.SYNC_COORDINATOR ? durable : d1;
    return fetch ? fetch(request, env, ctx) : new Response(null, { status: 500 });
  },
} satisfies ExportedHandler<EdgeEnv>;
