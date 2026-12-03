import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { App } from './App.js';
import { openReplicas } from './replicas.js';
import './styles.css';

const root = document.getElementById('root');
if (root) {
  // Replicas are opened once, outside React, so StrictMode's double effects never race for the
  // OPFS lock. Hydration from OPFS finishes before the first render.
  const replicas = await openReplicas();
  createRoot(root).render(
    <StrictMode>
      <App replicas={replicas} />
    </StrictMode>,
  );
}
