import { SyncEngine } from '@lumen-sync/core';
import { describe, expect, it } from 'vitest';
import { SyncProvider } from '../src/index.js';

describe('@lumen-sync/react exports', () => {
  it('constructs SyncProvider element cleanly without DOM mount overhead', () => {
    const engine = new SyncEngine('c-test', 1);
    const element = SyncProvider({ engine, children: null });
    expect(element).toBeTruthy();
  });
});
