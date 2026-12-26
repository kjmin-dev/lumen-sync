import type { SyncEngine } from '@lumen-sync/core';
import type { Device, DemoModel } from './model.js';

const LATENCY_MS = 180;
const TASKS = ['Book the venue', 'Send the invitations', 'Order the cake'];

const wait = (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

/** Restarts the animation that points out a value which arrived from elsewhere. */
function flash(element: HTMLElement): void {
  element.classList.remove('arrived');
  void element.offsetWidth;
  element.classList.add('arrived');
}

interface TaskView {
  readonly item: HTMLLIElement;
  readonly done: HTMLInputElement;
  readonly title: HTMLInputElement;
}

/** One device: its tasks, its switch, and its unsent writes. */
class DeviceView {
  readonly device: Device;
  private readonly root: HTMLElement;
  private readonly name: string;
  private readonly table: string;
  private readonly tasks = new Map<string, TaskView>();
  /** The device is applying a write of its own, which needs no pointing out. */
  private writing = false;

  constructor(root: HTMLElement, device: Device, table: string) {
    this.root = root;
    this.device = device;
    this.table = table;
    this.name = root.dataset['device'] ?? '';
    const online = this.find<HTMLInputElement>('[data-online]');
    online.addEventListener('change', () => device.setOnline(online.checked));
    const form = this.find<HTMLFormElement>('form');
    form.addEventListener('submit', (event) => {
      event.preventDefault();
      const input = this.find<HTMLInputElement>('form input');
      const title = input.value.trim();
      if (title) this.write(newId(), { title, done: false });
      input.value = '';
    });
  }

  write(id: string, patch: Parameters<SyncEngine['mutate']>[2]): void {
    this.writing = true;
    this.device.engine.mutate(this.table, id, patch);
    this.writing = false;
  }

  titleOf(id: string): string {
    const row = this.device.engine.queryTable(this.table).find((task) => task.id === id);
    return String(row?.['title'] ?? '');
  }

  render(): void {
    const { engine } = this.device;
    const { online, pendingCount } = engine.getStatus();
    this.root.classList.toggle('offline', !online);
    this.find<HTMLInputElement>('[data-online]').checked = online;
    this.find('[data-state]').textContent = online ? 'Online' : 'Offline';
    this.find('[data-unsent]').textContent =
      pendingCount > 0 ? `${pendingCount} unsent ${pendingCount === 1 ? 'write' : 'writes'}` : '';

    const list = this.find('ul');
    const unsent = new Set(engine.pendingMutations().map(({ rowId }) => rowId));
    const rows = engine.queryTable(this.table);
    const present = new Set(rows.map(({ id }) => id));
    for (const [id, { item }] of this.tasks) {
      if (present.has(id)) continue;
      item.remove();
      this.tasks.delete(id);
    }
    rows.forEach((row, index) => {
      const known = this.tasks.get(row.id);
      const view = known ?? this.addTask(row.id);
      if (list.children[index] !== view.item) list.insertBefore(view.item, list.children[index]!);
      const title = String(row['title'] ?? '');
      const done = row['done'] === true;
      if (view.title.value !== title) {
        view.title.value = title;
        if (known && !this.writing) flash(view.title);
      }
      if (view.done.checked !== done) {
        view.done.checked = done;
        if (known && !this.writing) flash(view.done);
      }
      view.done.setAttribute('aria-label', `${title}: done, on the ${this.name}`);
      view.item.classList.toggle('done', done);
      view.item.classList.toggle('unsent', unsent.has(row.id));
    });
  }

  private addTask(id: string): TaskView {
    const item = document.createElement('li');
    const done = document.createElement('input');
    done.type = 'checkbox';
    done.addEventListener('change', () => this.write(id, { done: done.checked }));
    const title = document.createElement('input');
    title.type = 'text';
    title.maxLength = 60;
    title.setAttribute('aria-label', `Title on the ${this.name}`);
    title.addEventListener('input', () => this.write(id, { title: title.value }));
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.textContent = '×';
    remove.setAttribute('aria-label', `Delete on the ${this.name}`);
    remove.addEventListener('click', () => this.write(id, null));
    item.append(done, title, remove);
    const view = { item, done, title };
    this.tasks.set(id, view);
    return view;
  }

  private find<T extends HTMLElement = HTMLElement>(selector: string): T {
    const found = this.root.querySelector<T>(selector);
    if (!found) throw new Error(`the demo has no ${selector}`);
    return found;
  }
}

/** Ids that sort by the time they were created, since rows are listed by id. */
let created = 0;
function newId(): string {
  created += 1;
  return `${Date.now().toString(36)}-${String(created).padStart(4, '0')}`;
}

function renderStored(body: HTMLElement, model: DemoModel): void {
  const rows = model.stored().map(({ version, data }) => {
    const row = document.createElement('tr');
    for (const value of [data['title'], data['done'], version]) {
      const cell = document.createElement('td');
      cell.textContent = String(value ?? '');
      row.append(cell);
    }
    return row;
  });
  const previous = [...body.children].map((row) => row.textContent);
  body.replaceChildren(...rows);
  rows.forEach((row, index) => {
    if (previous.length > 0 && previous[index] !== row.textContent) flash(row);
  });
}

async function type(view: DeviceView, id: string, title: string): Promise<void> {
  for (let length = 1; length <= title.length; length += 1) {
    view.write(id, { title: title.slice(0, length) });
    // Typing is one key after another.
    // oxlint-disable-next-line no-await-in-loop
    await wait(45);
  }
}

/** Plays the case that sync is hard for: both devices change one task while they are offline. */
async function play(
  model: DemoModel,
  [laptop, phone]: readonly [DeviceView, DeviceView],
  table: string,
  say: (text: string) => void,
): Promise<void> {
  for (const { device } of [laptop, phone]) device.setOnline(true);
  await model.settled();
  let id = laptop.device.engine.queryTable(table)[0]?.id;
  if (id === undefined) {
    id = newId();
    laptop.write(id, { title: TASKS[0]!, done: false });
    await model.settled();
  }
  const title = laptop.titleOf(id) === 'Book the rooftop' ? 'Book the garden' : 'Book the rooftop';

  say('Both devices lose their connection.');
  for (const { device } of [laptop, phone]) device.setOnline(false);
  await wait(1_400);
  say('The laptop renames the first task …');
  await type(laptop, id, title);
  await wait(900);
  const done = phone.device.engine.queryTable(table)[0]?.['done'] !== true;
  say(`… and the phone, which cannot know, ${done ? 'checks it off' : 'reopens it'}.`);
  phone.write(id, { done });
  await wait(1_800);
  say('Both reconnect and send what they have.');
  for (const { device } of [laptop, phone]) device.setOnline(true);
  await wait(500);
  await model.settled();
  await wait(700);
  say('Both changes survive, because writes merge field by field. Now try it yourself.');
}

/** Brings the static markup of `LumenDemo.astro` to life. */
export async function start(root: HTMLElement): Promise<void> {
  const { createModel, TABLE } = await import('./model.js');
  const model = await createModel(LATENCY_MS);
  const [first, second] = root.querySelectorAll<HTMLElement>('[data-device]');
  const stored = root.querySelector<HTMLElement>('[data-stored]');
  const button = root.querySelector<HTMLButtonElement>('[data-play]');
  const status = root.querySelector<HTMLElement>('[data-status]');
  if (!first || !second || !stored || !button || !status) throw new Error('incomplete demo');

  for (const title of TASKS) {
    model.devices[0].engine.mutate(TABLE, newId(), { title, done: false });
  }
  await model.settled();

  const views = [
    new DeviceView(first, model.devices[0], TABLE),
    new DeviceView(second, model.devices[1], TABLE),
  ] as const;
  const render = () => {
    for (const view of views) view.render();
    renderStored(stored, model);
  };
  model.subscribe(render);
  render();

  const say = (text: string) => {
    status.textContent = text;
  };
  button.addEventListener('click', () => {
    button.disabled = true;
    void play(model, views, TABLE, say).finally(() => {
      button.disabled = false;
    });
  });
  root.removeAttribute('inert');
  root.classList.add('ready');
}
