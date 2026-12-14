"use client";
import { useState, useEffect, useRef, type FormEvent } from "react";
import {
  Activity,
  ArrowRight,
  ArrowUpRight,
  CheckCircle2,
  ChevronRight,
  Clock3,
  Inbox,
  Layers,
  LayoutDashboard,
  Radio,
  RefreshCw,
  RotateCcw,
  Send,
  Server,
  Webhook,
  XCircle,
  AlertCircle,
  Braces,
  Filter,
  CalendarDays,
} from "lucide-react";
import {
  deliveries,
  register,
  publish,
  replay,
  type Delivery,
} from "./actions";

const pages = {
  overview: {
    title: "Overview",
    icon: LayoutDashboard,
    description: "Monitor webhook delivery performance and recent activity.",
  },
  deliveries: {
    title: "Deliveries",
    icon: Layers,
    description: "Inspect webhook attempts and replay failed deliveries.",
  },
  subscriptions: {
    title: "Subscriptions",
    icon: Webhook,
    description: "Register a destination for an event type.",
  },
  publish: {
    title: "Publish event",
    icon: Send,
    description: "Send a JSON event to matching subscriptions.",
  },
};
type Page = keyof typeof pages;
type Notice = { error?: string; success?: string };
const statuses = {
  delivered: "Delivered",
  pending: "Pending",
  processing: "Processing",
  retrying: "Retrying",
  failed: "Failed",
};
function Feedback({ error, success }: Notice) {
  if (!error && !success) return null;
  const Icon = error ? AlertCircle : CheckCircle2;
  return (
    <div
      role={error ? "alert" : "status"}
      className={"notice " + (error ? "bad" : "good")}
    >
      <Icon size={18} />
      <span>{error || success}</span>
    </div>
  );
}

export default function Dashboard() {
  const [page, setPage] = useState<Page>("overview");
  const [rows, setRows] = useState<Delivery[]>();
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [updated, setUpdated] = useState("");
  const sequence = useRef(0);
  async function refresh() {
    const current = ++sequence.current;
    setLoading(true);
    try {
      const result = await deliveries();
      if (current !== sequence.current) return;
      if (!result.data) {
        setError(result.error);
        return;
      }
      setRows(result.data);
      setUpdated(
        new Date().toLocaleTimeString([], {
          hour: "2-digit",
          minute: "2-digit",
          second: "2-digit",
        }),
      );
      setError("");
    } catch {
      setError("Could not reach the dashboard server. Try refreshing.");
    } finally {
      if (current === sequence.current) setLoading(false);
    }
  }
  useEffect(() => {
    function navigate() {
      const name = window.location.hash.slice(1);
      setPage(Object.hasOwn(pages, name) ? (name as Page) : "overview");
      window.scrollTo(0, 0);
    }
    navigate();
    void refresh();
    window.addEventListener("hashchange", navigate);
    return () => window.removeEventListener("hashchange", navigate);
  }, []);
  const history = page === "deliveries" || page === "overview";
  return (
    <>
      <aside>
        <div className="brand">
          <span>
            <Radio size={23} />
          </span>
          EventRelay
        </div>
        <nav aria-label="Main">
          <p className="eyebrow">Workspace</p>
          {(Object.keys(pages) as Page[]).map((key) => {
            const { icon: Icon, title } = pages[key];
            return (
              <a
                key={key}
                href={"#" + key}
                aria-current={key === page ? "page" : undefined}
              >
                <Icon size={18} />
                {title}
              </a>
            );
          })}
        </nav>
        <div className="environment">
          <Server size={18} />
          <div>
            <strong>Local workspace</strong>
            <small>EventRelay API</small>
          </div>
        </div>
      </aside>
      <main>
        <header>
          <div className="flex items-center gap-3">
            <span className="hidden sm:inline">Workspace</span>
            <ChevronRight className="hidden sm:block" size={15} />
            <strong>{pages[page].title}</strong>
          </div>
          <div className="flex items-center gap-4">
            {updated && (
              <small className="hidden md:inline">Last updated {updated}</small>
            )}
            <button disabled={loading} onClick={refresh}>
              <RefreshCw size={15} className={loading ? "animate-spin" : ""} />
              Refresh
            </button>
          </div>
        </header>
        <div className="content">
          <div className="title">
            <div>
              <h1>{pages[page].title}</h1>
              <p>{pages[page].description}</p>
            </div>
            {history && (
              <a href="#publish" className="primary">
                <Send size={16} />
                Publish event
              </a>
            )}
          </div>
          {error && (
            <Feedback
              error={
                error + (rows ? " Showing the last available snapshot." : "")
              }
            />
          )}
          {history ? (
            <>
              <div className="scope">
                <Inbox size={15} />{" "}
                {rows
                  ? rows.length + " available deliveries · Latest 100 at most"
                  : "Latest 100 deliveries at most"}
              </div>
              {rows ? (
                <>
                  {page === "overview" && <Overview rows={rows} />}
                  <History
                    key={page}
                    rows={rows}
                    recent={page === "overview"}
                    refresh={refresh}
                  />
                </>
              ) : loading ? (
                <section role="status" className="empty">
                  <RefreshCw size={22} className="animate-spin" />
                  Loading deliveries…
                </section>
              ) : (
                <button onClick={refresh}>Try again</button>
              )}
            </>
          ) : (
            <EventForm
              key={page}
              subscription={page === "subscriptions"}
              refresh={refresh}
            />
          )}
        </div>
      </main>
    </>
  );
}

function breakdown(rows: Delivery[]) {
  const delivered = rows.filter((d) => d.status === "delivered").length;
  const failed = rows.filter((d) => d.status === "failed").length;
  return { delivered, failed, pending: rows.length - delivered - failed };
}
function Overview({ rows }: { rows: Delivery[] }) {
  const { delivered, pending, failed } = breakdown(rows);
  const cards = [
    {
      label: "Total deliveries",
      value: rows.length,
      icon: Layers,
      color: "purple",
    },
    {
      label: "Successful",
      value: delivered,
      icon: CheckCircle2,
      color: "green",
    },
    { label: "Pending", value: pending, icon: Clock3, color: "amber" },
    { label: "Failed", value: failed, icon: XCircle, color: "red" },
  ];
  const rate = rows.length ? (100 * delivered) / rows.length : 0;
  const days = Array.from({ length: 7 }, (_, i) => {
    const date = new Date();
    date.setDate(date.getDate() - 6 + i);
    const group = rows.filter(
      (row) => new Date(row.created_at).toDateString() === date.toDateString(),
    );
    return { date, count: group.length, ...breakdown(group) };
  });
  const max = Math.max(1, ...days.map((d) => d.count));
  return (
    <>
      <div className="grid grid-cols-2 gap-3 xl:grid-cols-4 xl:gap-5">
        {cards.map(({ label, value, icon: Icon, color }) => (
          <section className="metric" key={label}>
            <span className={"tile " + color}>
              <Icon size={19} />
            </span>
            <p>{label}</p>
            <strong>{value}</strong>
          </section>
        ))}
      </div>
      <div className="grid gap-5 lg:grid-cols-[1.9fr_1fr]">
        <section className="panel">
          <div className="panel-head">
            <h2>Delivery activity</h2>
            <small className="flex items-center gap-2">
              <CalendarDays size={14} />
              Last 7 days
            </small>
          </div>
          <div className="chart">
            {days.map(({ date, count, delivered, failed, pending }) => (
              <div
                className="day"
                key={date.toISOString()}
                title={
                  date.toLocaleDateString() +
                  ": " +
                  delivered +
                  " successful, " +
                  pending +
                  " pending, " +
                  failed +
                  " failed"
                }
              >
                <small>{count}</small>
                <div className="bar" style={{ height: (count / max) * 120 }}>
                  <div
                    className="bg-rose-500"
                    style={{ height: (failed / max) * 120 }}
                  />
                  <div
                    className="bg-amber-400"
                    style={{ height: (pending / max) * 120 }}
                  />
                  <div
                    className="bg-indigo-500"
                    style={{ height: (delivered / max) * 120 }}
                  />
                </div>
                <small>
                  {date.toLocaleDateString("en-US", { weekday: "short" })}
                </small>
              </div>
            ))}
          </div>
          <div className="legend">
            <span>
              <i className="bg-indigo-500" />
              Successful
            </span>
            <span>
              <i className="bg-amber-400" />
              Pending
            </span>
            <span>
              <i className="bg-rose-500" />
              Failed
            </span>
          </div>
        </section>
        <section className="panel">
          <h2>Delivery success rate</h2>
          <div
            className="ring"
            style={{
              background:
                "conic-gradient(var(--accent) " + rate + "%, #eef0f6 0)",
            }}
          >
            <strong>{rows.length ? +rate.toFixed(1) + "%" : "—"}</strong>
          </div>
          <p className="text-center text-sm">
            {delivered} of {rows.length} delivered
          </p>
        </section>
      </div>
      <small className="-mt-2">
        Pending includes processing and retrying. Charts use available records
        only.
      </small>
    </>
  );
}

function Identifier({ value }: { value: string }) {
  return (
    <code tabIndex={0} title={value}>
      {value}
    </code>
  );
}
function History({
  rows,
  recent,
  refresh,
}: {
  rows: Delivery[];
  recent: boolean;
  refresh: () => Promise<void>;
}) {
  const [filter, setFilter] = useState("");
  const [busy, setBusy] = useState("");
  const [notice, setNotice] = useState<Notice>({});
  const list = recent
    ? rows.slice(0, 5)
    : rows.filter((d) => !filter || d.status === filter);
  async function retry(id: string) {
    setBusy(id);
    setNotice({});
    try {
      const result = await replay(id);
      setNotice(
        result.data
          ? { success: "Replay queued for " + id }
          : { error: result.error },
      );
      await refresh();
    } catch {
      setNotice({
        error: "Could not confirm replay. Refresh to check the delivery.",
      });
    } finally {
      setBusy("");
    }
  }
  return (
    <section className="history">
      <div className="panel-head">
        <h2>{recent ? "Recent deliveries" : "Delivery history"}</h2>
        {recent ? (
          <a className="link" href="#deliveries">
            View all <ArrowRight size={15} />
          </a>
        ) : (
          <label className="select">
            <Filter size={15} />
            <select
              aria-label="Filter by status"
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
            >
              <option value="">All statuses</option>
              {Object.entries(statuses).map(([value, text]) => (
                <option key={value} value={value}>
                  {text}
                </option>
              ))}
            </select>
          </label>
        )}
      </div>
      <Feedback {...notice} />
      {!list.length ? (
        <div className="empty">
          <Inbox size={28} />
          {filter ? "No deliveries match this status." : "No deliveries yet."}
          {!filter && (
            <a href="#subscriptions" className="link">
              Register a webhook <ArrowUpRight size={15} />
            </a>
          )}
        </div>
      ) : (
        <div className="overflow-x-auto">
          <table>
            <thead>
              <tr>
                <th>Delivery ID</th>
                <th>Event ID</th>
                {!recent && <th>Subscription ID</th>}
                <th>Status</th>
                <th>Attempts</th>
                <th>Created</th>
                {!recent && (
                  <>
                    <th>Last error</th>
                    <th>Action</th>
                  </>
                )}
              </tr>
            </thead>
            <tbody>
              {list.map((row) => (
                <tr key={row.id}>
                  <td>
                    <Identifier value={row.id} />
                  </td>
                  <td>
                    <Identifier value={row.event_id} />
                  </td>
                  {!recent && (
                    <td>
                      <Identifier value={row.subscription_id} />
                    </td>
                  )}
                  <td>
                    <span className={"badge " + row.status}>
                      <i />
                      {statuses[row.status]}
                    </span>
                  </td>
                  <td>{row.attempts}</td>
                  <td>
                    <time dateTime={row.created_at}>
                      {new Date(row.created_at).toLocaleString(undefined, {
                        month: "short",
                        day: "numeric",
                        year: "numeric",
                        hour: "2-digit",
                        minute: "2-digit",
                      })}
                    </time>
                  </td>
                  {!recent && (
                    <>
                      <td className="reason">{row.last_error || "—"}</td>
                      <td>
                        {row.status === "failed" ? (
                          <button
                            disabled={!!busy}
                            onClick={() => retry(row.id)}
                          >
                            <RotateCcw size={14} />
                            {busy === row.id ? "Queuing…" : "Replay"}
                          </button>
                        ) : (
                          "—"
                        )}
                      </td>
                    </>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function EventForm({
  subscription,
  refresh,
}: {
  subscription: boolean;
  refresh: () => Promise<void>;
}) {
  const [notice, setNotice] = useState<Notice>({});
  const [busy, setBusy] = useState(false);
  const [json, setJson] = useState("{}");
  const Icon = subscription ? Webhook : Braces;
  let valid = true;
  try {
    JSON.parse(json);
  } catch {
    valid = false;
  }
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    const type = String(form.get("type")).trim();
    if (!type) {
      setNotice({ error: "Enter an event type." });
      return;
    }
    setBusy(true);
    setNotice({});
    try {
      if (subscription) {
        const result = await register(type, String(form.get("url")).trim());
        setNotice(
          result.data
            ? { success: "Subscription registered. ID: " + result.data.id }
            : { error: result.error },
        );
      } else {
        const result = await publish(type, json);
        setNotice(
          result.data
            ? { success: "Event accepted. ID: " + result.data.eventId }
            : { error: result.error },
        );
        if (result.data) await refresh();
      }
    } catch {
      setNotice({
        error: "Request could not be confirmed. Check the API connection.",
      });
    } finally {
      setBusy(false);
    }
  }
  return (
    <form onSubmit={submit} className="panel" onChange={() => setNotice({})}>
      <h2 className="flex items-center gap-3">
        <span className="tile purple">
          <Icon size={19} />
        </span>
        {subscription ? "New subscription" : "Event details"}
      </h2>
      <label>
        Event type
        <input name="type" required placeholder="order.created" />
      </label>
      {subscription ? (
        <label>
          Webhook URL
          <input
            type="url"
            required
            name="url"
            placeholder="http://receiver:8080/ok"
          />
          <small>Use an HTTP or HTTPS destination allowed by the API.</small>
        </label>
      ) : (
        <label>
          JSON payload
          <textarea
            spellCheck={false}
            value={json}
            onChange={(e) => setJson(e.target.value)}
            aria-invalid={!valid}
            required
          />
          <small className={valid ? "" : "text-rose-700"}>
            {valid
              ? "Valid JSON"
              : "Invalid JSON. Check quotes, commas and brackets."}
          </small>
        </label>
      )}
      <Feedback {...notice} />
      <button className="primary" disabled={busy || !valid}>
        {subscription ? <Webhook size={16} /> : <Send size={16} />}
        {busy
          ? "Submitting…"
          : subscription
            ? "Register webhook"
            : "Publish event"}
      </button>
    </form>
  );
}
