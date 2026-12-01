<script lang="ts">
  // One dimension and a numeric metric → horizontal bars. Shown only when it helps: 2–30 groups.
  import type { Column } from "../lib/api";
  import { num } from "../lib/format";

  let { columns, rows }: { columns: Column[]; rows: unknown[][] } = $props();
  const metric = $derived(columns.findIndex((c, i) => i > 0 && /Int|Float|Decimal|UInt/.test(c.type)));
  const show = $derived(metric > 0 && rows.length >= 2 && rows.length <= 30);
  // NULL is not zero: it gets no bar and shows a dash.
  const values = $derived(rows.map((r) => (r[metric] === null || r[metric] === undefined ? null : Number(r[metric]))));
  const max = $derived(Math.max(1, ...values.map((v) => Math.abs(v ?? 0))));
</script>

{#if show}
  <figure aria-label={`${columns[metric]!.name} by ${columns[0]!.name}`}>
    {#each rows as row, i}
      <div class="row">
        <span class="label" title={String(row[0] ?? "null")}>{row[0] ?? "(null)"}</span>
        <span class="track"><span class="bar" style={`width: ${(Math.abs(values[i] ?? 0) / max) * 100}%`}></span></span>
        <span class="value num" class:muted={values[i] === null}>{values[i] === null ? "—" : num(values[i])}</span>
      </div>
    {/each}
    <figcaption class="muted">{columns[metric]!.name} by {columns[0]!.name}</figcaption>
  </figure>
{/if}

<style>
  figure {
    margin: var(--s4) 0 0;
    display: grid;
    gap: 6px;
  }
  .row {
    display: grid;
    grid-template-columns: minmax(80px, 180px) 1fr auto;
    align-items: center;
    gap: var(--s3);
  }
  .label {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    text-align: right;
    color: var(--text-2);
  }
  .track {
    height: 14px;
    background: var(--fill);
    border-radius: 4px;
    overflow: hidden;
  }
  .bar {
    display: block;
    height: 100%;
    background: var(--accent);
    border-radius: 4px;
    transition: width 0.4s var(--ease);
  }
  .value {
    min-width: 64px;
    text-align: right;
  }
  figcaption {
    margin-top: 4px;
    font-size: 12px;
  }
</style>
