import { inject } from 'vitest';
import { registerWebSocketSuite } from './websocket.suite.js';

registerWebSocketSuite('lumen-sync-server', () => ({
  authorityUrl: inject('authorityUrl'),
  securedAuthorityUrl: inject('securedAuthorityUrl'),
  authToken: inject('authToken'),
}));
