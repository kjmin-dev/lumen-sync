import { describe, expect, it } from 'vitest';
import { createModel, TABLE } from '../src/demo/model.js';

async function setup() {
  const model = await createModel(0);
  const [laptop, phone] = model.devices;
  laptop.engine.mutate(TABLE, 'a', { title: 'Book the venue', done: false });
  await model.settled();
  return { model, laptop, phone };
}

describe('the demo on the landing page', () => {
  it('shows a write of one device on the other', async () => {
    const { model, phone } = await setup();
    const expected = { title: 'Book the venue', done: false };
    expect(phone.engine.queryTable(TABLE)).toEqual([{ id: 'a', ...expected }]);
    expect(model.stored()).toMatchObject([{ id: 'a', data: expected }]);
  });

  it('merges what both devices changed offline', async () => {
    const { model, laptop, phone } = await setup();
    laptop.setOnline(false);
    phone.setOnline(false);
    laptop.engine.mutate(TABLE, 'a', { title: 'Book the rooftop' });
    phone.engine.mutate(TABLE, 'a', { done: true });
    await model.settled();
    expect(model.stored()[0]?.data).toEqual({ title: 'Book the venue', done: false });
    expect(laptop.engine.getStatus().pendingCount).toBe(1);

    laptop.setOnline(true);
    phone.setOnline(true);
    await model.settled();
    const merged = { title: 'Book the rooftop', done: true };
    expect(model.stored()[0]?.data).toEqual(merged);
    for (const { engine } of model.devices) {
      expect(engine.queryTable(TABLE)).toEqual([{ id: 'a', ...merged }]);
      expect(engine.getStatus().pendingCount).toBe(0);
    }
  });

  it('keeps writes when the connection drops while they are sent', async () => {
    const { model, laptop, phone } = await setup();
    laptop.engine.mutate(TABLE, 'a', { done: true });
    laptop.setOnline(false);
    await model.settled();
    expect(laptop.engine.getStatus().pendingCount).toBe(1);

    laptop.setOnline(true);
    laptop.engine.mutate(TABLE, 'a', null);
    await model.settled();
    expect(model.stored()).toEqual([]);
    expect(phone.engine.queryTable(TABLE)).toEqual([]);
  });
});
