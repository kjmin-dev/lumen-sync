import { createEdgeHandler, EdgeSyncCoordinator as BaseCoordinator } from '../../src/index.js';

/** Reports the time of the pending alarm at `GET /alarm`. */
export class EdgeSyncCoordinator extends BaseCoordinator {
  override async fetch(request: Request): Promise<Response> {
    if (new URL(request.url).pathname !== '/alarm') return super.fetch(request);
    return Response.json(await this.ctx.storage.getAlarm());
  }
}

export default createEdgeHandler();
