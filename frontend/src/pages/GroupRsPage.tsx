import { useEffect, useMemo, useState } from "react";
import { Link } from "react-router-dom";
import { LoadingBlock } from "../components/LoadingBlock";
import { fetchJson } from "../lib/api";

type Change = { session: string; rank_improvement: number; mean_rs_change: number; membership_changed: boolean; universe_changed: boolean };
type Group = {
  level: "industry" | "sector"; name: string; n: number; universe_n: number; coverage_pct: number;
  mean_rs_rating: number; median_rs_rating: number; mean_rs_score: number; rs70_pct: number; rs90_pct: number;
  tt_pct: number | null; eligible: boolean; rank: number | null; rs_percentile: number | null;
  extreme_raw_rs_count: number; members: string[]; leaders: string[]; changes: Record<string, Change | null>;
};
type Member = { ticker: string; rs_rating: number; rs_score: number; tt_pass: boolean | null; extreme_raw_rs: boolean };
type Payload = { available: boolean; dates: string[]; session: string | null; model_version?: string; groups: Group[]; members: Member[]; universe_count?: number; valid_count?: number; excluded_count?: number; tt_available?: boolean };
const number = (value: number | null | undefined) => value == null ? "—" : value.toFixed(1);
const signed = (value: number) => `${value > 0 ? "+" : ""}${value.toFixed(1)}`;

export function GroupRsPage() {
  const [session, setSession] = useState("");
  const [payload, setPayload] = useState<Payload | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [level, setLevel] = useState<"industry" | "sector">("industry");
  const [search, setSearch] = useState("");
  const [small, setSmall] = useState(false);
  const [expanded, setExpanded] = useState<string | null>(null);
  const [sort, setSort] = useState<"rs" | "change">("rs");
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true); setError(""); setExpanded(null);
    fetchJson<Payload>(`/api/group-rs${session ? `?asOfDate=${encodeURIComponent(session)}` : ""}`, { signal: controller.signal })
      .then(setPayload)
      .catch((reason) => { if (!controller.signal.aborted) { setPayload(null); setError(reason instanceof Error ? reason.message : "Unable to load group RS."); } })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [session]);
  const rows = useMemo(() => {
    const query = search.trim().toLowerCase();
    return (payload?.groups ?? []).filter(g => g.level === level && (small || g.eligible) &&
      (!query || g.name.toLowerCase().includes(query) || g.members.some(t => t.toLowerCase().includes(query))))
      .sort((a, b) => sort === "change"
        ? (b.changes["5"]?.rank_improvement ?? -Infinity) - (a.changes["5"]?.rank_improvement ?? -Infinity) || b.mean_rs_rating-a.mean_rs_rating
        : b.mean_rs_rating-a.mean_rs_rating);
  }, [payload, level, search, small, sort]);
  const memberMap = useMemo(() => new Map((payload?.members ?? []).map(m => [m.ticker, m])), [payload]);
  return <div className="page-grid"><section className="panel">
    <h1>Industry / Sector RS</h1>
    <p className="panel-copy">Equal-weight member RS ratings. Industry and sector percentiles are ranked separately; groups need at least 5 valid members. Not official IBD ratings or entry signals.</p>
    <div className="toolbar" style={{ display: "flex", flexWrap: "wrap", gap: 12, marginBottom: 16, alignItems: "end" }}>
      <label className="field">Session <select aria-label="RS session" value={session} onChange={e => setSession(e.target.value)}><option value="">Latest saved</option>{payload?.dates.map(d => <option key={d} value={d}>{d}</option>)}</select></label>
      <label className="field">Group <select aria-label="Group" value={level} onChange={e => { setLevel(e.target.value as "industry" | "sector"); setExpanded(null); }}><option value="industry">Industry</option><option value="sector">Sector</option></select></label>
      <label className="field">Search <input value={search} onChange={e => setSearch(e.target.value)} placeholder="Industry or ticker" /></label>
      <label className="field">Order <select aria-label="Order" value={sort} onChange={e => setSort(e.target.value as "rs" | "change")}><option value="rs">Mean RS</option><option value="change">5-session rank improvement</option></select></label>
      <label><input type="checkbox" checked={small} onChange={e => setSmall(e.target.checked)} /> Include small groups (unranked)</label>
    </div>
    {loading ? <LoadingBlock label="Loading saved group RS…" /> : error ? <p role="alert" className="notice-banner">{error}</p> : !payload?.available ? <p>No snapshot saved for this session. Run “Build Industry / Sector RS” after the daily price reload.</p> : <>
      <p>Session: <strong>{payload.session}</strong> · {payload.valid_count} / {payload.universe_count} valid stocks · {payload.excluded_count} excluded · {payload.model_version}</p>
      <p className="panel-copy">TT: {payload.tt_available ? "same-session saved scan" : "pending — no complete same-session scan"}. Positive Δ rank means improvement over exactly 1 / 5 / 20 benchmark sessions. — means unavailable; * means group membership or the universe/classification changed.</p>
      <div className="data-table-responsive"><table className="data-table"><thead><tr>
        {["Rank", "Group", "Members / coverage", "Group RS", "Mean / median RS", "RS ≥70 / ≥90 %", "TT %", "Δ1", "Δ5", "Δ20", "Leaders"].map(h => <th key={h}>{h}</th>)}
      </tr></thead><tbody>{rows.map(g => <tr key={`${g.level}:${g.name}`}>
        <td>{number(g.rank)}</td><td><button className="ghost-button" type="button" aria-expanded={expanded === g.name} onClick={() => setExpanded(expanded === g.name ? null : g.name)}>{g.name}</button>{g.extreme_raw_rs_count > 0 ? <small> · {g.extreme_raw_rs_count} extreme raw RS (review)</small> : null}</td>
        <td>{g.n} / {g.universe_n} ({number(g.coverage_pct)}%)</td><td>{number(g.rs_percentile)}</td><td>{number(g.mean_rs_rating)} / {number(g.median_rs_rating)}</td>
        <td>{number(g.rs70_pct)} / {number(g.rs90_pct)}</td><td>{number(g.tt_pct)}</td>
        {["1", "5", "20"].map(n => { const c = g.changes[n]; return <td key={n} title={c ? `${c.session}; mean RS change ${signed(c.mean_rs_change)}` : "Exact earlier session unavailable"}>{c ? `${signed(c.rank_improvement)}${c.membership_changed || c.universe_changed ? "*" : ""}` : "—"}</td>; })}
        <td>{g.leaders.map(t => <span key={t}><Link to={`/charts?ticker=${encodeURIComponent(t)}&date=${payload.session}`}>{t}</Link>{" "}</span>)}</td>
      </tr>)}</tbody></table></div>
      {rows.length === 0 ? <p>No matching groups.</p> : null}
      {expanded && rows.some(g => g.name === expanded) ? <section className="panel"><h2>{expanded} — members</h2><div className="data-table-responsive"><table className="data-table"><thead><tr><th>Ticker</th><th>RS rating</th><th>Raw RS</th><th>TT</th></tr></thead><tbody>
        {rows.find(g => g.name === expanded)?.members.map(t => memberMap.get(t)).filter((m): m is Member => m !== undefined).sort((a,b) => b.rs_rating-a.rs_rating).map(m => <tr key={m.ticker}><td><Link to={`/charts?ticker=${encodeURIComponent(m.ticker)}&date=${payload.session}`}>{m.ticker}</Link></td><td>{number(m.rs_rating)}</td><td>{number(m.rs_score)}{m.extreme_raw_rs ? " (review)" : ""}</td><td>{m.tt_pass == null ? "Pending" : m.tt_pass ? "Pass" : "Fail"}</td></tr>)}
      </tbody></table></div></section> : null}
      <p className="panel-copy">All configured eligible stocks participate, not just scanner hits. Classification is the saved exchange-universe classification, not a normalized GICS map. Different share classes and fund-like listings may remain. Raw RS &gt;600 is flagged, not removed. Low coverage and small samples can distort comparisons.</p>
    </>}
  </section></div>;
}
