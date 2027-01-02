<script lang="ts">
  // An answer inside an MCP host: what berglens returned to the agent, shown as the Ask page shows
  // it — table, bars, the verified mark and the provenance — or a contract verdict.
  import Symbol from "../components/Symbol.svelte";
  import DataTable from "../components/DataTable.svelte";
  import Bars from "../components/Bars.svelte";
  import Provenance from "../components/Provenance.svelte";
  import Rules from "../components/Rules.svelte";
  import type { Answer, Coverage, RuleResult } from "../lib/api";
  import type { ToolResult } from "../lib/mcpapp";
  import { plural } from "../lib/format";

  let { result }: { result: ToolResult | null } = $props();

  const data = $derived((result?.structuredContent ?? {}) as Record<string, unknown>);
  const error = $derived(data.error as { code?: string; message?: string } | undefined);
  const answer = $derived(Array.isArray(data.columns) ? (data as unknown as Answer) : null);
  const verdict = $derived(
    typeof data.publishable === "boolean" && Array.isArray(data.results)
      ? (data as { table: string; ref?: string | null; table_uuid?: string | null; snapshot_id?: string | null; publishable: boolean; results: RuleResult[]; coverage: Coverage })
      : null,
  );
</script>

<main class="view">
  {#if !result}
    <div class="card" aria-busy="true"><span class="skeleton" style="width: 45%"></span><span class="skeleton" style="width: 70%; margin-top: 10px"></span></div>
  {:else if error}
    <section class="card" role="alert">
      <p class="state denied"><Symbol name="warning" size={12} />{error.code ?? "error"}</p>
      <p>{error.message}</p>
    </section>
  {:else if answer}
    <section class="card">
      <div class="head">
        <span class="brand"><Symbol name="lens" size={14} />berglens</span>
        <span class="muted">{plural(answer.provenance.rows, "row")}{answer.provenance.truncated ? " (truncated)" : ""} · {answer.provenance.elapsed_ms} ms</span>
      </div>
      {#if answer.verified}
        <p class="state allowed verified">
          <Symbol name="shield-check" size={12} />Verified answer to “{answer.verified.question}”{answer.verified.verified_by ? ` · by ${answer.verified.verified_by}` : ""}
        </p>
      {/if}
      {#if answer.rows.length}
        <DataTable columns={answer.columns} rows={answer.rows} caption="Answer" />
        <Bars columns={answer.columns} rows={answer.rows} />
      {:else}
        <p class="muted">No rows.</p>
      {/if}
    </section>
    <Provenance provenance={answer.provenance} link={false} />
    {#if answer.sql}
      <details class="card sql">
        <summary class="section-title">SQL that ran</summary>
        <pre class="mono">{answer.sql}</pre>
      </details>
    {/if}
  {:else if verdict}
    <section class="card">
      <div class="head">
        <span class="brand"><Symbol name="lens" size={14} />berglens</span>
        <span class="mono">{verdict.table}{verdict.ref ? `@${verdict.ref}` : ""}</span>
      </div>
      <p class="verdict">
        {#if verdict.publishable}<span class="state allowed"><Symbol name="check" size={12} />publishable</span>{:else}<span class="state denied"><Symbol name="xmark" size={12} />not publishable</span>{/if}
        <span class="muted small mono">snapshot {verdict.snapshot_id ?? "—"}</span>
        {#if verdict.coverage === "restricted"}<span class="muted small"><Symbol name="lock" size={12} />your rows</span>{/if}
      </p>
      {#if verdict.table_uuid}<p class="muted small mono">table {verdict.table_uuid}</p>{/if}
      <Rules results={verdict.results} />
    </section>
  {:else}
    <section class="card"><pre class="mono">{result.content?.map((c) => c.text ?? "").join("\n")}</pre></section>
  {/if}
</main>

<style>
  /* In a host frame the page has its natural height: the host sizes the frame from it. */
  :global(html),
  :global(body),
  :global(#app) {
    height: auto;
    overflow: visible;
  }
  .view {
    display: grid;
    gap: var(--s3);
    padding: var(--s2);
    background: var(--color-background-primary, var(--bg));
    color: var(--color-text-primary, var(--text));
  }
  .head {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    margin-bottom: var(--s2);
  }
  .brand {
    display: inline-flex;
    gap: 6px;
    align-items: center;
    font-weight: 600;
  }
  .verified,
  .verdict {
    margin: 0 0 var(--s3);
  }
  .verdict {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
    align-items: center;
  }
  .small {
    font-size: 12px;
  }
  pre {
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    margin: 0;
    font-size: 12px;
  }
  .sql summary {
    cursor: pointer;
  }
  .sql[open] summary {
    margin-bottom: var(--s2);
  }
</style>
