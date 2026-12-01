<script lang="ts">
  // A table: its contract, owner, quality results, lineage, policy, retention — and what is not tracked.
  import Symbol from "../components/Symbol.svelte";
  import { ApiError, get, isRestricted, post, type Report, type TableFacts } from "../lib/api";
  import { bytes, duration, num, plural } from "../lib/format";

  let { name }: { name: string } = $props();
  let facts = $state<TableFacts | null>(null);
  let failure = $state<string | null>(null);
  let reports = $state<Report[] | null>(null);
  let checking = $state(false);
  let checkFailure = $state<string | null>(null);

  $effect(() => {
    const dot = name.lastIndexOf(".");
    facts = null;
    failure = null;
    reports = null;
    get<TableFacts>(`/v1/tables/${encodeURIComponent(name.slice(0, dot))}/${encodeURIComponent(name.slice(dot + 1))}`)
      .then((f) => (facts = f))
      .catch((e) => (failure = e instanceof ApiError ? e.message : String(e)));
  });

  const masked = $derived(new Map(facts?.restrictions.masks ?? []));
  const summary = $derived(facts?.snapshot?.summary ?? {});

  async function check() {
    if (!facts) return;
    checking = true;
    checkFailure = null;
    try {
      reports = (await post<{ reports: Report[] }>("/v1/quality/check", { table: facts.table })).reports;
    } catch (e) {
      checkFailure = e instanceof ApiError ? e.message : String(e);
    } finally {
      checking = false;
    }
  }

  const icon = (s: string, blocking: boolean) => (s === "passed" ? "check" : s === "skipped" ? "chevron-right" : s === "failed" && !blocking ? "info" : "xmark");
  const tone = (s: string, blocking: boolean) => (s === "passed" ? "allowed" : s === "failed" && !blocking ? "restricted" : s === "skipped" ? "" : "denied");
</script>

<div class="table">
  <header>
    <p class="crumb muted"><a href="#/tables">Tables</a> <Symbol name="chevron-right" size={12} /> {name.slice(0, name.lastIndexOf("."))}</p>
    <h1 class="mono">{name.slice(name.lastIndexOf(".") + 1)}</h1>
    {#if facts}
      <p class="chips">
        {#if isRestricted(facts.restrictions)}<span class="state restricted"><Symbol name="lock" size={12} />restricted for you</span>{:else}<span class="state allowed"><Symbol name="shield-check" size={12} />full view</span>{/if}
        <span class="chip">{facts.format_version.toLowerCase()}</span>
        <span class="chip">{facts.planning} planning</span>
        {#if facts.owner}<span class="chip"><Symbol name="person" size={12} />{facts.owner}</span>{/if}
      </p>
    {/if}
  </header>

  {#if failure}
    <p class="state denied" role="alert"><Symbol name="warning" size={12} />{failure}</p>
  {:else if !facts}
    <div class="card"><span class="skeleton" style="width: 60%"></span><span class="skeleton" style="width: 40%; margin-top: 10px"></span></div>
  {:else}
    <div class="grid">
      <section class="card" aria-labelledby="t-snap">
        <h2 class="section-title" id="t-snap"><Symbol name="snapshot" size={12} /> Current snapshot</h2>
        {#if facts.snapshot}
          <dl>
            <dt>Snapshot</dt><dd class="mono">{facts.snapshot.id}</dd>
            <dt>Committed</dt><dd>{new Date(facts.snapshot.timestamp_ms).toLocaleString()} · {facts.snapshot.operation}</dd>
            <dt>Rows</dt><dd class="num">{num(Number(summary["total-records"] ?? 0))}</dd>
            <dt>Data files</dt><dd class="num">{num(Number(summary["total-data-files"] ?? 0))} · {bytes(summary["total-files-size"])}</dd>
            <dt>History</dt><dd>{plural(facts.snapshots, "snapshot")} kept</dd>
          </dl>
        {:else}
          <p class="muted">No data yet.</p>
        {/if}
      </section>

      <section class="card" aria-labelledby="t-policy">
        <h2 class="section-title" id="t-policy"><Symbol name="shield" size={12} /> Policy for you</h2>
        {#if facts.restrictions.row_filter}
          <p class="state restricted"><Symbol name="filter" size={12} />Rows filtered{facts.restrictions.row_filter_columns.length ? ` on ${facts.restrictions.row_filter_columns.join(", ")}` : ""}</p>
        {:else}
          <p class="state allowed"><Symbol name="check" size={12} />All rows visible</p>
        {/if}
        {#if masked.size}
          <p class="state restricted"><Symbol name="eye-slash" size={12} />{plural(masked.size, "column")} masked</p>
        {/if}
        <p class="muted small">The catalog decides; berglens enforces it on every read before your query sees a value. Filter values are never shown.</p>
      </section>

      <section class="card" aria-labelledby="t-retention">
        <h2 class="section-title" id="t-retention"><Symbol name="clock" size={12} /> Retention</h2>
        <dl>
          <dt>Snapshot age</dt><dd>{duration(facts.retention.max_snapshot_age_ms) ?? "catalog default"}</dd>
          <dt>Keep at least</dt><dd>{facts.retention.min_snapshots_to_keep ?? "catalog default"}</dd>
          <dt>Erasures</dt><dd><span class="chip">not tracked yet</span></dd>
        </dl>
      </section>
    </div>

    <section class="card" aria-labelledby="t-schema">
      <h2 class="section-title" id="t-schema"><Symbol name="table" size={12} /> Schema · {plural(facts.schema.length, "column")}</h2>
      <div class="scroll">
        <table>
          <thead><tr><th scope="col">Column</th><th scope="col">Type</th><th scope="col">Required</th><th scope="col">For you</th></tr></thead>
          <tbody>
            {#each facts.schema as f}
              <tr>
                <td class="mono">{f.name}{#if f.doc}<span class="muted doc">{f.doc}</span>{/if}</td>
                <td class="mono muted">{f.type}</td>
                <td>{f.required ? "yes" : ""}</td>
                <td>{#if masked.has(f.name)}<span class="state restricted"><Symbol name="eye-slash" size={12} />{masked.get(f.name)}</span>{/if}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </section>

    <div class="grid">
      <section class="card" aria-labelledby="t-contract">
        <h2 class="section-title" id="t-contract"><Symbol name="contract" size={12} /> Data contracts</h2>
        {#if facts.contracts.length}
          <ul>
            {#each facts.contracts as c}<li><span class="mono">{c.id}</span>{#if c.version}<span class="chip">v{c.version}</span>{/if}<span class="muted">{plural(c.rules, "rule")}</span></li>{/each}
          </ul>
          <button class="btn" onclick={check} disabled={checking}><Symbol name="check" size={14} />{checking ? "Checking…" : "Run checks"}</button>
          {#if checkFailure}<p class="state denied" role="alert"><Symbol name="warning" size={12} />{checkFailure}</p>{/if}
          {#each reports ?? [] as r}
            <p class="verdict">
              {#if r.publishable}<span class="state allowed"><Symbol name="check" size={12} />publishable</span>{:else}<span class="state denied"><Symbol name="xmark" size={12} />not publishable</span>{/if}
              <span class="muted small">snapshot {r.snapshot_id ?? "—"} · {r.elapsed_ms} ms</span>
            </p>
            <ul class="rules">
              {#each r.results as x}
                <li>
                  <span class={`state ${tone(x.status, x.blocking)}`}><Symbol name={icon(x.status, x.blocking)} size={12} />{x.status}</span>
                  <span class="mono">{x.rule}</span>
                  <span class="muted">{x.actual ?? "—"} · expected {x.expected}{x.source === "metadata" ? " · from metadata" : ""}</span>
                  {#if x.message}<span class="muted small">{x.message}</span>{/if}
                </li>
              {/each}
            </ul>
          {/each}
        {:else}
          <p class="muted">No contract covers this table.</p>
        {/if}
      </section>

      <section class="card" aria-labelledby="t-metrics">
        <h2 class="section-title" id="t-metrics"><Symbol name="metric" size={12} /> Metrics</h2>
        {#if facts.metrics.length}
          <ul>{#each facts.metrics as m}<li><a class="mono" href={`#/ask?q=${encodeURIComponent(m)}`}>{m}</a></li>{/each}</ul>
        {:else}
          <p class="muted">No metric is defined on this table.</p>
        {/if}
      </section>

      <section class="card" aria-labelledby="t-lineage">
        <h2 class="section-title" id="t-lineage"><Symbol name="lineage" size={12} /> Lineage</h2>
        {#if facts.lineage.length}
          <ul>
            {#each facts.lineage as e}
              <li>
                <span class={`state ${e.type === "COMPLETE" && !e.failed ? "allowed" : "denied"}`}>{e.type.toLowerCase()}</span>
                <span class="mono small">{e.job}</span>
                <span class="muted small">{new Date(e.time).toLocaleString()} · {e.passed} passed, {e.failed} failed</span>
              </li>
            {/each}
          </ul>
        {:else}
          <p class="muted">No runs recorded yet.</p>
        {/if}
      </section>
    </div>
  {/if}
</div>

<style>
  .table {
    max-width: 1080px;
    margin: 0 auto;
    display: grid;
    gap: var(--s4);
  }
  .crumb {
    display: flex;
    align-items: center;
    gap: 4px;
    margin: var(--s4) 0 0;
  }
  .crumb a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  h1 {
    font: 700 28px/1.2 var(--mono);
    letter-spacing: -0.02em;
    margin: var(--s2) 0;
  }
  .chips {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
    margin: 0;
  }
  .chip {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 2px 8px;
    border-radius: 999px;
    background: var(--fill);
    color: var(--text-2);
    font-size: 12px;
  }
  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
    gap: var(--s4);
  }
  .section-title {
    display: flex;
    gap: 6px;
    align-items: center;
  }
  dl {
    display: grid;
    grid-template-columns: auto 1fr;
    gap: 6px var(--s4);
    margin: 0;
  }
  dt {
    color: var(--muted);
  }
  dd {
    margin: 0;
  }
  .small {
    font-size: 12px;
  }
  .scroll {
    overflow: auto;
  }
  table {
    width: 100%;
    border-collapse: collapse;
  }
  th {
    text-align: left;
    font: 600 11px/1 var(--font);
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--muted);
    padding: 6px 8px;
  }
  td {
    padding: 6px 8px;
    border-top: 0.5px solid var(--separator);
  }
  .doc {
    margin-left: var(--s2);
    font-family: var(--font);
  }
  ul {
    list-style: none;
    margin: 0 0 var(--s3);
    padding: 0;
    display: grid;
    gap: 6px;
  }
  li {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 10px;
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
  }
  .verdict {
    display: flex;
    align-items: center;
    gap: var(--s2);
    margin: var(--s4) 0 var(--s2);
  }
</style>
