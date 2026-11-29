import React, { useEffect, useMemo, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import "./style.css";

const PAGE_SIZE = 20;
const SAMPLE = {
  name: "Build report",
  tasks: [
    { key: "fetch", type: "noop" },
    { key: "analyze", type: "noop", depends_on: ["fetch"] },
    { key: "format", type: "noop", depends_on: ["fetch"] },
    { key: "publish", type: "noop", depends_on: ["analyze", "format"] },
  ],
};
const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "medium" });
const time = (value) => value ? date.format(new Date(value)) : "—";

async function request(path, options) {
  const response = await fetch(path, options);
  if (response.ok) return response.json();
  const body = await response.json().catch(() => ({}));
  const detail = Array.isArray(body.detail)
    ? body.detail.map((item) => `${item.loc.slice(1).join(".")}: ${item.msg}`).join("\n")
    : body.detail;
  throw new Error(detail || `Request failed (HTTP ${response.status})`);
}

function usePolling(path, revision, poll = true) {
  const [snapshot, setSnapshot] = useState({});
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    let timer;
    async function refresh() {
      try {
        const data = await request(path, { signal: controller.signal });
        if (!controller.signal.aborted) setSnapshot({ path, data });
      } catch (error) {
        if (!controller.signal.aborted) {
          setSnapshot((previous) => ({
            path, data: previous.path === path ? previous.data : undefined, error: error.message,
          }));
        }
      } finally {
        if (poll && !controller.signal.aborted) timer = setTimeout(refresh, 2500);
      }
    }
    refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [path, revision, poll]);
  return snapshot.path === path ? snapshot : {};
}

function Status({ value }) {
  return <span className={`status ${value}`}>{value.replaceAll("_", " ")}</span>;
}

function ErrorMessage({ message }) {
  return message && <p className="error" role="alert">{message}</p>;
}

const COLUMN = 224;
const ROW = 101;
const CARD_WIDTH = 170;
const LEFT = 18;
const TOP = 18;

function layout(tasks) {
  const remaining = new Map(tasks.map((task) => [task.key, task.depends_on.length]));
  const children = new Map(tasks.map((task) => [task.key, []]));
  for (const task of tasks) {
    for (const parent of task.depends_on) children.get(parent).push(task);
  }
  const queue = tasks.filter((task) => remaining.get(task.key) === 0);
  const depth = new Map(queue.map((task) => [task.key, 0]));
  const rows = [];
  const positions = new Map();
  for (const task of queue) {
    const column = depth.get(task.key);
    const row = rows[column] ?? 0;
    rows[column] = row + 1;
    positions.set(task.key, { x: LEFT + column * COLUMN, y: TOP + row * ROW });
    for (const child of children.get(task.key)) {
      remaining.set(child.key, remaining.get(child.key) - 1);
      if (remaining.get(child.key) === 0) {
        depth.set(child.key, column + 1);
        queue.push(child);
      }
    }
  }
  return {
    positions,
    width: Math.max(1, rows.length) * COLUMN - (COLUMN - CARD_WIDTH - LEFT * 2),
    height: rows.reduce((max, row) => Math.max(max, row), 1) * ROW,
  };
}

function Graph({ tasks, selected, onSelect }) {
  const { positions, width, height } = useMemo(() => layout(tasks), [tasks]);
  return <div className="graph-scroll" aria-label="Workflow dependency graph" tabIndex={0}>
    <div className="graph" style={{ width, height }}>
      {tasks.flatMap((task) => task.depends_on.map((parentKey) => {
        const parent = positions.get(parentKey);
        const child = positions.get(task.key);
        const start = parent.x + CARD_WIDTH;
        const top = parent.y + 33;
        const end = child.x;
        const bottom = child.y + 33;
        const bend = end - 24;
        const skipColumn = child.x - parent.x > COLUMN;
        const lane = skipColumn ? parent.y + 79 : top;
        const exit = skipColumn ? start + 12 : start;
        return <div aria-hidden="true" className="edge" key={JSON.stringify([parentKey, task.key])}>
          {skipColumn && <>
            <i style={{ left: start, top, width: exit - start, height: 1 }} />
            <i style={{ left: exit, top, width: 1, height: lane - top }} />
          </>}
          <i style={{ left: exit, top: lane, width: bend - exit, height: 1 }} />
          <i style={{ left: bend, top: Math.min(lane, bottom), width: 1, height: Math.abs(lane - bottom) + 1 }} />
          <i style={{ left: bend, top: bottom, width: end - bend, height: 1 }} />
          <b style={{ left: end - 6, top: bottom - 3 }} />
        </div>;
      }))}
      {tasks.map((task) => {
        const { x, y } = positions.get(task.key);
        return <button key={task.key} className="node" type="button"
          aria-pressed={selected === task.key} title={task.key}
          style={{ left: x, top: y, width: CARD_WIDTH }}
          onClick={() => onSelect(task.key)}>
          <strong>{task.key}</strong><Status value={task.status} />
        </button>;
      })}
    </div>
  </div>;
}

function TaskDetails({ runId, task, revision }) {
  const [selected, setSelected] = useState(null);
  const attempt = task.attempts.find((item) => item.number === selected) ?? task.attempts.at(-1);
  const path = attempt && `/workflows/${runId}/logs?${new URLSearchParams({
    task_key: task.key, attempt: attempt.number,
  })}`;
  // Poll finished attempts too, so a final error committed as execution ends is visible.
  const logs = usePolling(path, revision);
  return <section className="task-details">
    <div className="task-heading"><h3>{task.key}</h3><Status value={task.status} /></div>
    <dl className="metadata">
      <div><dt>Handler</dt><dd>{task.type}</dd></div>
      <div><dt>Dependencies</dt><dd>{task.depends_on.join(", ") || "None"}</dd></div>
      <div><dt>Attempts per retry cycle</dt><dd>{task.max_attempts}</dd></div>
      <div><dt>Timeout</dt><dd>{task.timeout_seconds}s</dd></div>
      {task.status === "ready" && <div><dt>Eligible from</dt><dd>{time(task.available_at)}</dd></div>}
    </dl>
    <details><summary>Task input</summary><pre>{JSON.stringify(task.input, null, 2)}</pre></details>
    <h4>Attempts</h4>
    {attempt ? <>
      <div className="attempts" aria-label="Task attempts">
        {task.attempts.map((item) => <button key={item.number} type="button"
          aria-pressed={item.number === attempt.number} onClick={() => setSelected(item.number)}>
          #{item.number} <Status value={item.outcome ?? "running"} />
        </button>)}
      </div>
      <p className="muted">Started {time(attempt.started_at)} · Finished {time(attempt.finished_at)}</p>
      <h4>Task logs</h4>
      <ErrorMessage message={logs.error} />
      <div className="logs">
        {logs.data?.length ? logs.data.map((entry, index) => <div className="log" key={index}>
          <time dateTime={entry.created_at}>{time(entry.created_at)}</time>
          <strong className={entry.level}>{entry.level}</strong><span>{entry.message}</span>
        </div>) : <p>{logs.data ? "No logs for this attempt." : logs.error ? "Logs unavailable." : "Loading logs…"}</p>}
      </div>
    </> : <p className="muted">This task has no attempts yet.</p>}
  </section>;
}

function Execution({ id, revision, onChange }) {
  const path = `/workflows/${encodeURIComponent(id)}`;
  const { data: run, error } = usePolling(path, revision);
  const [selected, setSelected] = useState(null);
  const [active, setActive] = useState(false);
  const [actionError, setActionError] = useState("");

  async function control(action) {
    if (action === "cancel" && !window.confirm("Cancel this execution? Running handlers may finish external work.")) return;
    setActive(true);
    setActionError("");
    try {
      await request(`${path}/${action}`, { method: "POST" });
      onChange();
    } catch (failure) {
      setActionError(failure.message);
    } finally {
      setActive(false);
    }
  }

  if (!run) return <article className="panel"><ErrorMessage message={error} />
    {!error && <p className="muted">Loading execution…</p>}</article>;
  const task = run.tasks.find((item) => item.key === selected)
    ?? run.tasks.find((item) => item.depends_on.length === 0);
  return <article className="panel">
    <div className="run-header">
      <div><Status value={run.status} /><h2>{run.name}</h2>
        <p className="muted">{time(run.created_at)}</p><code>{run.id}</code></div>
      <div className="actions">
        {["pending", "running"].includes(run.status) && <button type="button" className="danger"
          disabled={active} onClick={() => control("cancel")}>Cancel execution</button>}
        {run.status === "failed" && <button type="button" className="primary"
          disabled={active} onClick={() => control("retry")}>Retry failed tasks</button>}
      </div>
    </div>
    <ErrorMessage message={error || actionError} />
    <div className="section-heading"><h3>Task graph</h3><span>{run.tasks.length} tasks</span></div>
    <Graph tasks={run.tasks} selected={task?.key} onSelect={setSelected} />
    {task && <TaskDetails key={task.key} runId={run.id} task={task} revision={revision} />}
  </article>;
}

function CreateWorkflow({ onClose, onCreate }) {
  const dialog = useRef(null);
  const [source, setSource] = useState(JSON.stringify(SAMPLE, null, 2));
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);
  useEffect(() => { dialog.current.showModal(); }, []);

  async function submit(event) {
    event.preventDefault();
    setError("");
    setSaving(true);
    try {
      const spec = JSON.parse(source);
      const run = await request("/workflows", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(spec),
      });
      onCreate(run.id);
    } catch (failure) {
      setError(failure.message);
      setSaving(false);
    }
  }

  return <dialog ref={dialog} aria-labelledby="create-title" onCancel={(event) => {
    event.preventDefault();
    if (!saving) onClose();
  }}>
    <form onSubmit={submit}>
      <h2 id="create-title">New workflow</h2>
      <p className="muted">Edit the JSON definition and submit it to start an execution.</p>
      <label htmlFor="spec">Workflow definition</label>
      <textarea id="spec" value={source} onChange={(event) => setSource(event.target.value)}
        spellCheck={false} rows={16} required />
      <ErrorMessage message={error} />
      <div className="actions"><button type="button" onClick={onClose} disabled={saving}>Close</button>
        <button className="primary" disabled={saving}>{saving ? "Submitting…" : "Start execution"}</button></div>
    </form>
  </dialog>;
}

function App() {
  const [revision, setRevision] = useState(0);
  const [page, setPage] = useState(0);
  const [selected, setSelected] = useState(() => new URLSearchParams(location.search).get("run"));
  const [creating, setCreating] = useState(false);
  const history = usePolling(`/workflows?limit=${PAGE_SIZE + 1}&offset=${page * PAGE_SIZE}`, revision, page === 0);
  const runs = history.data?.slice(0, PAGE_SIZE);
  const id = selected ?? runs?.[0]?.id;
  const refresh = () => setRevision((current) => current + 1);

  useEffect(() => {
    function handleBack() {
      setSelected(new URLSearchParams(location.search).get("run"));
    }
    window.addEventListener("popstate", handleBack);
    return () => window.removeEventListener("popstate", handleBack);
  }, []);

  function select(runId) {
    setSelected(runId);
    const url = new URL(location.href);
    url.searchParams.set("run", runId);
    window.history.pushState(null, "", url);
  }

  return <>
    <header className="masthead"><div className="brand"><span aria-hidden="true">K</span>Kairo</div>
      <button className="primary" onClick={() => setCreating(true)}>+ New workflow</button></header>
    <main>
      <h1>Workflow executions</h1>
      <div className="workspace">
        <aside className="panel history">
          <div className="section-heading"><h2>Execution history</h2><button type="button" onClick={refresh}>Refresh</button></div>
          <ErrorMessage message={history.error} />
          <div className="run-list">
            {runs?.map((run) => <button className="run" key={run.id}
              aria-current={id === run.id ? "true" : undefined} onClick={() => select(run.id)}>
              <strong>{run.name}</strong><Status value={run.status} /><small>{time(run.created_at)}</small>
            </button>)}
            {!history.error && !runs?.length && <p className="muted">{runs ? "No executions on this page." : "Loading history…"}</p>}
          </div>
          <nav className="pagination" aria-label="History pages">
            <button disabled={page === 0} onClick={() => setPage(page - 1)}>Previous</button>
            <span>Page {page + 1}</span>
            <button disabled={!(history.data?.length > PAGE_SIZE)} onClick={() => setPage(page + 1)}>Next</button>
          </nav>
        </aside>
        {id ? <Execution key={id} id={id} revision={revision} onChange={refresh} />
          : <article className="panel empty"><h2>Select an execution</h2>
            <p className="muted">Choose an execution from history or start a new workflow.</p></article>}
      </div>
    </main>
    {creating && <CreateWorkflow onClose={() => setCreating(false)} onCreate={(runId) => {
      setCreating(false);
      setPage(0);
      select(runId);
      refresh();
    }} />}
  </>;
}

createRoot(document.getElementById("root")).render(<App />);
