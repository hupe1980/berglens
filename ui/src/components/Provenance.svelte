<script lang="ts">
  // How an answer came about: the SQL that ran, the tables and snapshots read, and the policy that
  // applied — taken from the executed plan, never from the question's text.
  import Symbol from "./Symbol.svelte";
  import { isRestricted, type Provenance } from "../lib/api";
  import { bytes, plural } from "../lib/format";

  // `link` off where the UI's own pages are not reachable (an MCP host's frame).
  let { provenance: p, sql = undefined, link = true }: { provenance: Provenance; sql?: string; link?: boolean } = $props();
  let copied = $state(false);
  const restricted = $derived(p.tables.some((t) => isRestricted(t.restrictions)));

  async function copy() {
    if (!sql) return;
    await navigator.clipboard.writeText(sql);
    copied = true;
    setTimeout(() => (copied = false), 1500);
  }
</script>

<div class="grid">
  <section class="card" aria-labelledby="prov-tables">
    <h3 class="section-title" id="prov-tables">Tables read</h3>
    {#if p.tables.length}
      <ul>
        {#each p.tables as t}
          <li>
            {#if link}<a class="mono" href={`#/table/${encodeURIComponent(t.table)}`}>{t.table}</a>{:else}<span class="mono">{t.table}</span>{/if}
            {#if t.ref}<span class="ref mono">@{t.ref}</span>{/if}
            <span class="muted mono">@ {t.snapshot_id ?? "no snapshot"}</span>
            <span class="muted">{plural(t.files, "file read")} · {bytes(t.bytes)} · {t.planning} planning</span>
            {#if t.restrictions.row_filter}
              <span class="state restricted"><Symbol name="filter" size={12} />rows filtered{t.restrictions.row_filter_columns.length ? ` on ${t.restrictions.row_filter_columns.join(", ")}` : ""}</span>
            {/if}
            {#each t.restrictions.masks as [col, action]}
              <span class="state restricted"><Symbol name="eye-slash" size={12} />{col} · {action}</span>
            {/each}
            {#if t.table_uuid}<span class="muted mono uuid">table {t.table_uuid}</span>{/if}
          </li>
        {/each}
      </ul>
    {:else}
      <p class="muted">No table was read.</p>
    {/if}
  </section>

  <section class="card" aria-labelledby="prov-policy">
    <h3 class="section-title" id="prov-policy">Policy applied</h3>
    <p class="who"><Symbol name="person" size={14} /><span>{p.subject ?? "you"}</span><span class="muted">· {p.identity} identity</span></p>
    {#if restricted}
      <p class="state restricted"><Symbol name="shield" size={12} />The catalog's restrictions applied before any value reached your query</p>
    {:else}
      <p class="state allowed"><Symbol name="shield-check" size={12} />No restrictions on your view</p>
    {/if}
    <p class="muted small">
      {plural(p.rows, "row")} of {p.row_limit.toLocaleString()} allowed{p.truncated ? " — truncated" : ""} · {p.elapsed_ms} ms ·
      <span class="mono" title="Request id: joins this answer to the catalog's audit trail">{p.request_id}</span>
    </p>
  </section>

  {#if sql}
    <section class="card wide" aria-labelledby="prov-sql">
      <div class="head">
        <h3 class="section-title" id="prov-sql">SQL that ran</h3>
        <button class="btn plain" onclick={copy} aria-label="Copy SQL"><Symbol name={copied ? "check" : "copy"} size={14} />{copied ? "Copied" : "Copy"}</button>
      </div>
      <pre><code>{sql}</code></pre>
    </section>
  {/if}
</div>

<style>
  .ref {
    padding: 1px 6px;
    border-radius: 999px;
    background: var(--accent-soft);
    color: var(--accent-ink);
    font-size: 12px;
  }
  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
    gap: var(--s4);
    margin-top: var(--s4);
  }
  .wide {
    grid-column: 1 / -1;
  }
  ul {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: var(--s3);
  }
  li {
    display: flex;
    flex-wrap: wrap;
    gap: 6px 10px;
    align-items: center;
  }
  .uuid {
    flex-basis: 100%;
    font-size: 12px;
    overflow-wrap: anywhere;
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
  }
  .who {
    display: flex;
    gap: 6px;
    align-items: center;
    margin: 0 0 var(--s3);
  }
  .small {
    font-size: 12px;
  }
  .head {
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  pre {
    margin: 0;
    padding: var(--s3) var(--s4);
    background: var(--surface-2);
    border-radius: var(--r);
    overflow: auto;
    white-space: pre-wrap;
    word-break: break-word;
    font: 12px/1.6 var(--mono);
  }
</style>
