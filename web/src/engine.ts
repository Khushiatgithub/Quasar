import createEngine from "./wasm/engine.js";

export type LogEntry = [index: number, term: number, text: string];
export interface Server {
  role: 0 | 1 | 2; // follower, candidate, leader
  term: number;
  leader: number;
  commit: number;
  last: number;
  log: LogEntry[];
}
export type Flight = [id: number, from: number, to: number, kind: 0 | 1 | 2 | 3 | 4, sent: number, due: number];
export interface State {
  now: number; // microseconds
  writes: number;
  reads: number;
  wrong: number;
  waiting: number; // how long the client has been waiting for its present request
  error: string;
  answer: string;
  answers: number;
  nodes: (Server | null)[]; // null: switched off
  messages: Flight[];
}

export async function startEngine(servers: number) {
  const m = await createEngine();
  m._demo_start(servers, Math.floor(Math.random() * 2 ** 32));
  return {
    advance: (us: number) => m._demo_advance(us),
    power: (server: number, on: boolean) => m._demo_power(server, on ? 1 : 0),
    link: (a: number, b: number, cut: boolean) => m._demo_link(a, b, cut ? 1 : 0),
    ask(write: boolean, text = "") {
      const pointer = m.stringToNewUTF8(text);
      m._demo_ask(write ? 1 : 0, pointer);
      m._free(pointer);
    },
    state: (): State => JSON.parse(m.UTF8ToString(m._demo_state())),
  };
}
export type Engine = Awaited<ReturnType<typeof startEngine>>;

/** The leader with the newest term. An older one may not know yet that it was replaced. */
export function leaderOf(state: State): number {
  let best = -1;
  state.nodes.forEach((n, i) => {
    if (n?.role === 2 && (best < 0 || n.term > state.nodes[best]!.term)) best = i;
  });
  return best;
}
