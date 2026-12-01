<script lang="ts">
  import type { Column } from "../lib/api";
  import { num } from "../lib/format";

  let { columns, rows, caption = undefined }: { columns: Column[]; rows: unknown[][]; caption?: string } = $props();
  const numeric = $derived(columns.map((c) => /Int|Float|Decimal|UInt/.test(c.type)));
</script>

<div class="scroll">
  <table>
    {#if caption}<caption class="sr-only">{caption}</caption>{/if}
    <thead>
      <tr>{#each columns as c}<th scope="col" class:right={numeric[columns.indexOf(c)]}>{c.name}</th>{/each}</tr>
    </thead>
    <tbody>
      {#each rows as row}
        <tr>
          {#each row as v, i}
            {#if v === null}<td class="null" class:right={numeric[i]}>null</td>{:else}<td class:right={numeric[i]} class:num={numeric[i]}>{num(v)}</td>{/if}
          {/each}
        </tr>
      {/each}
    </tbody>
  </table>
</div>

<style>
  .scroll {
    overflow: auto;
    max-height: 420px;
    border-radius: var(--r);
    border: 0.5px solid var(--separator);
  }
  table {
    border-collapse: collapse;
    width: 100%;
    font-size: 13px;
  }
  th {
    position: sticky;
    top: 0;
    background: var(--surface-2);
    text-align: left;
    font: 600 11px/1 var(--font);
    letter-spacing: 0.04em;
    text-transform: uppercase;
    color: var(--muted);
    padding: 9px 12px;
  }
  td {
    padding: 7px 12px;
    border-top: 0.5px solid var(--separator);
    white-space: nowrap;
  }
  .right {
    text-align: right;
  }
  .null {
    color: var(--muted);
    font-style: italic;
  }
  tbody tr:hover {
    background: var(--fill);
  }
</style>
