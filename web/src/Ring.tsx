import type { KeyboardEvent } from "react";
import { leaderOf, type State } from "./engine";

const SIZE = 520, RADIUS = 190, DISC = 44;
export const pair = (a: number, b: number) => (a < b ? `${a}-${b}` : `${b}-${a}`);

function press(action: () => void) {
  return {
    role: "button",
    tabIndex: 0,
    onClick: action,
    onKeyDown: (e: KeyboardEvent) => {
      if (e.key !== "Enter" && e.key !== " ") return;
      e.preventDefault();
      action();
    },
  };
}

interface Props {
  state: State;
  cuts: Set<string>;
  onServer(i: number): void;
  onLink(a: number, b: number): void;
}

export function Ring({ state, cuts, onServer, onLink }: Props) {
  const count = state.nodes.length, leader = leaderOf(state);
  const place = (i: number) => {
    const angle = (i / count) * 2 * Math.PI - Math.PI / 2;
    return { x: SIZE / 2 + RADIUS * Math.cos(angle), y: SIZE / 2 + 12 + RADIUS * Math.sin(angle) };
  };
  const links = state.nodes.flatMap((_, a) => state.nodes.slice(a + 1).map((_, k) => [a, a + 1 + k] as const));
  return (
    <svg className="ring" viewBox={`0 0 ${SIZE} ${SIZE}`} role="group" aria-label="Servers and the network between them">
      {links.map(([a, b]) => {
        const p = place(a), q = place(b), cut = cuts.has(pair(a, b));
        return (
          <g key={pair(a, b)} className={cut ? "link cut" : "link"} {...press(() => onLink(a, b))}
            aria-label={`${cut ? "Repair" : "Cut"} the connection between servers ${a + 1} and ${b + 1}`}>
            <line className="touch" x1={p.x} y1={p.y} x2={q.x} y2={q.y} />
            <line className="wire" x1={p.x} y1={p.y} x2={q.x} y2={q.y} />
          </g>
        );
      })}
      <g aria-hidden="true">
        {state.messages.map(([id, from, to, kind, sent, due]) => {
          const p = place(from), q = place(to), t = Math.min(1, (state.now - sent) / (due - sent));
          return <circle key={id} className={`message m${kind}`} r={[4, 7, 7, 3.5, 11][kind]} cx={p.x + (q.x - p.x) * t} cy={p.y + (q.y - p.y) * t} />;
        })}
      </g>
      {state.nodes.map((n, i) => {
        const { x, y } = place(i);
        const role = !n ? "off" : i === leader ? "leader" : n.role === 1 ? "voting" : n.role === 2 ? "replaced" : "follower";
        const words = { off: "Off", leader: "Leader", voting: "Asking for votes", replaced: "Thinks it leads", follower: "Follower" }[role];
        return (
          <g key={i} className={`server ${role}`} transform={`translate(${x} ${y})`} {...press(() => onServer(i))}
            aria-label={`Server ${i + 1}: ${words}. ${n ? "Switch off" : "Switch on"}`}>
            <circle r={DISC} />
            <text className="number" y={n ? 1 : 9}>{i + 1}</text>
            {n && <text className="term" y={21}>term {n.term}</text>}
            <text className="role" y={y < SIZE / 2 - 100 ? -DISC - 10 : DISC + 20}>{words}</text>
          </g>
        );
      })}
    </svg>
  );
}
