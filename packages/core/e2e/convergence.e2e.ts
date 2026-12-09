import { inject } from 'vitest';
import { registerConvergenceSuite } from './convergence.suite.js';

registerConvergenceSuite('lumen-sync-server', () => inject('authorityUrl'));
