declare module "*/wasm/engine.js" {
  interface Module {
    _demo_start(servers: number, seed: number): void;
    _demo_advance(us: number): void;
    _demo_power(server: number, on: number): void;
    _demo_link(a: number, b: number, cut: number): void;
    _demo_ask(write: number, text: number): void;
    _demo_state(): number;
    _free(pointer: number): void;
    stringToNewUTF8(text: string): number;
    UTF8ToString(pointer: number): string;
  }
  export default function create(): Promise<Module>;
}
