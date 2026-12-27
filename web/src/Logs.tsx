import { leaderOf, type State } from "./engine";

const COLUMNS = 12;

/** Every server's last log entries. Columns are the same position in every log, so a server that is behind shows gaps. */
export function Logs({ state }: { state: State }) {
  const newest = Math.max(COLUMNS, ...state.nodes.map((n) => n?.last ?? 0));
  const positions = Array.from({ length: COLUMNS }, (_, k) => newest - COLUMNS + 1 + k);
  const leader = leaderOf(state);
  return (
    <div className="logs">
      {state.nodes.map((n, i) => {
        const entries = new Map(n?.log.map(([index, term, text]) => [index, { term, text }]));
        return (
          <div key={i} className={n ? "log" : "log off"}>
            <span className={i === leader ? "who leads" : "who"}>{i + 1}</span>
            <div className="cells">
              {positions.map((p) => {
                const e = entries.get(p);
                if (!n || p > n.last) return <span key={p} className="cell none" />;
                if (!e) return <span key={p} className="cell stored">on disk</span>;
                return <span key={p} className={`cell t${e.term % 6} ${p <= n.commit ? "" : "unsure"}`}>{e.text}</span>;
              })}
            </div>
          </div>
        );
      })}
    </div>
  );
}
