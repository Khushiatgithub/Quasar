import { useEffect, useRef, useState, type FormEvent } from "react";
import { leaderOf, startEngine, type Engine, type State } from "./engine";
import { Logs } from "./Logs";
import { pair, Ring } from "./Ring";

const SERVERS = 5;
const SPEEDS = [["Slow", 0.02], ["Normal", 0.06], ["Fast", 0.4]] as const; // simulated seconds per second

export function App() {
  const engine = useRef<Engine | null>(null);
  const [state, setState] = useState<State | null>(null);
  const [failed, setFailed] = useState("");
  const [speed, setSpeed] = useState(1);
  const [paused, setPaused] = useState(false);
  const [cuts, setCuts] = useState<Set<string>>(new Set());
  const [events, setEvents] = useState<{ id: number; text: string }[]>([]);
  const [note, setNote] = useState("");
  const [asked, setAsked] = useState(0);
  const pace = useRef(0);
  pace.current = paused ? 0 : SPEEDS[speed][1];
  const nextEvent = useRef(0);
  const tell = (text: string) => setEvents((old) => [{ id: nextEvent.current++, text }, ...old].slice(0, 6));

  useEffect(() => {
    let frame = 0, stopped = false, last = performance.now(), shown = "";
    startEngine(SERVERS).then((e) => {
      if (stopped) return;
      engine.current = e;
      e.advance(1_500_000); // skip the start, so there is something to see at once
      const draw = (now: number) => {
        e.advance(Math.min(now - last, 100) * 1000 * pace.current); // after a pause or in a hidden tab, do not jump
        last = now;
        const s = e.state(), l = leaderOf(s);
        if (l >= 0 && `${l}/${s.nodes[l]!.term}` !== shown) {
          shown = `${l}/${s.nodes[l]!.term}`;
          tell(`Server ${l + 1} won the election for term ${s.nodes[l]!.term}.`);
        }
        setState(s);
        if (!s.error) frame = requestAnimationFrame(draw);
      };
      frame = requestAnimationFrame(draw);
    }, (e) => setFailed(String(e)));
    return () => { stopped = true; cancelAnimationFrame(frame); };
  }, []);

  if (failed) return <p className="problem">The simulation could not start in this browser. {failed}</p>;
  if (!state || !engine.current) return <p className="problem">Starting five servers…</p>;
  const e = engine.current;

  const power = (i: number, on: boolean) => {
    e.power(i, on);
    tell(on ? `You switched server ${i + 1} back on.` : `You killed server ${i + 1}. Anything it had not saved to disk is gone.`);
  };
  const link = (a: number, b: number, cut: boolean) => {
    e.link(a, b, cut);
    setCuts((old) => {
      const next = new Set(old);
      if (cut) next.add(pair(a, b)); else next.delete(pair(a, b));
      return next;
    });
  };
  const leader = leaderOf(state), on = state.nodes.filter(Boolean).length;
  const majority = Math.floor(SERVERS / 2) + 1;
  const repaired = on === SERVERS && cuts.size === 0;
  const others = state.nodes.map((_, i) => i).filter((i) => i !== leader);
  const isolate = () => {
    others.forEach((i) => link(leader, i, true));
    tell(`You cut server ${leader + 1} off from the others.`);
  };
  const repair = () => {
    state.nodes.forEach((n, i) => { if (!n) e.power(i, true); });
    state.nodes.forEach((_, a) => { for (let b = a + 1; b < SERVERS; b++) e.link(a, b, false); });
    setCuts(new Set());
    tell("You repaired everything.");
  };
  const ask = (write: boolean) => {
    e.ask(write, note.trim());
    setAsked((n) => n + 1);
  };
  const save = (event: FormEvent) => {
    event.preventDefault();
    if (note.trim()) ask(true);
  };
  const stuck = state.waiting > 150_000;
  const status = on < majority ? `Only ${on} of ${SERVERS} servers are on. Without ${majority}, nothing can be saved, so writes wait.`
    : stuck ? "The client is waiting while the servers agree on a leader."
    : "The client is writing and reading.";

  return (
    <main>
      <header>
        <h1>Try to break this database</h1>
        <p>
          Quasar keeps the same data on five servers. Kill them, cut the lines between them, and see whether it ever loses a saved
          write. These are the real C++ servers, running in your browser on a simulated network.
        </p>
      </header>

      <section className="stage" aria-label="The cluster">
        <Ring state={state} cuts={cuts} onServer={(i) => power(i, !state.nodes[i])}
          onLink={(a, b) => {
            const cut = !cuts.has(pair(a, b));
            link(a, b, cut);
            tell(`You ${cut ? "cut" : "repaired"} the line between servers ${a + 1} and ${b + 1}.`);
          }} />
        <div className="side">
          <div className="tools">
            <button className="danger" disabled={leader < 0} onClick={() => power(leader, false)}>Kill the leader</button>
            <button disabled={leader < 0} onClick={isolate}>Isolate the leader</button>
            <button disabled={repaired} onClick={repair}>Repair everything</button>
          </div>
          <div className="speed" role="group" aria-label="Speed">
            <button aria-pressed={paused} onClick={() => setPaused(!paused)}>{paused ? "Resume" : "Pause"}</button>
            {SPEEDS.map(([name], i) => <button key={name} aria-pressed={!paused && i === speed} onClick={() => { setSpeed(i); setPaused(false); }}>{name}</button>)}
          </div>

          <div className={state.wrong || state.error ? "verdict bad" : "verdict"}>
            <strong>{state.error ? "The servers disagreed" : state.wrong ? `${state.wrong} wrong answers` : "No wrong answers so far"}</strong>
            <span>{state.error || `${state.writes.toLocaleString("en")} writes confirmed and ${state.reads.toLocaleString("en")} reads checked. ${status}`}</span>
          </div>

          <form onSubmit={save}>
            <label htmlFor="note">Save something yourself, then kill a few servers and read it back</label>
            <div className="row">
              <input id="note" value={note} maxLength={40} placeholder="A short note" onChange={(x) => setNote(x.target.value)} />
              <button type="submit" disabled={!note.trim()}>Save</button>
              <button type="button" onClick={() => ask(false)}>Read back</button>
            </div>
            <p role="status">{asked > state.answers ? "Waiting for the servers…" : state.answer}</p>
          </form>

          <ol className="events" aria-label="What happened, newest first">{events.map((x) => <li key={x.id}>{x.text}</li>)}</ol>
        </div>
      </section>

      <section aria-labelledby="logs">
        <h2 id="logs">What each server has written down</h2>
        <p>
          All five logs must end up identical. Each colour is one leader’s term. An outlined entry is not safe yet: it becomes solid
          once a majority has it on disk, and only then is the client told that its write is saved.
        </p>
        <Logs state={state} />
      </section>

      <section className="key" aria-label="Messages">
        <h2>What travels between them</h2>
        <ul>
          {["Heartbeat: the leader is alive", "New entries to save", "Votes in an election", "Confirmation", "A full copy of the data, for a server that missed too much"].map((text, i) => (
            <li key={text}><svg viewBox="0 0 24 24" aria-hidden="true"><circle className={`message m${i}`} cx="12" cy="12" r={[4, 7, 7, 3.5, 10][i]} /></svg>{text}</li>
          ))}
        </ul>
        <p><a href="https://github.com/Khushiatgithub/quasar">Source code, tests and measurements</a></p>
      </section>
    </main>
  );
}
