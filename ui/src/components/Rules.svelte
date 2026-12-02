<script lang="ts">
  // The results of one contract run: status, rule, measured vs expected, where it came from.
  import Symbol from "./Symbol.svelte";
  import type { RuleResult } from "../lib/api";
  import { measured } from "../lib/health";

  let { results }: { results: RuleResult[] } = $props();

  const icon = (s: string, blocking: boolean) =>
    s === "passed" ? "check" : s === "skipped" ? "chevron-right" : s === "failed" && !blocking ? "info" : "xmark";
  const tone = (s: string, blocking: boolean) =>
    s === "passed" ? "allowed" : s === "failed" && !blocking ? "restricted" : s === "skipped" ? "" : "denied";
</script>

<ul class="rules">
  {#each results as x}
    <li>
      <span class={`state ${tone(x.status, x.blocking)}`}><Symbol name={icon(x.status, x.blocking)} size={12} />{x.status}</span>
      <span class="mono">{x.rule}</span>
      <span class="muted">{measured(x)} · expected {x.expected}{x.source === "metadata" ? " · from metadata" : ""}</span>
      {#if x.message}<span class="muted small">{x.message}</span>{/if}
    </li>
  {/each}
</ul>

<style>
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
  .small {
    font-size: 12px;
  }
</style>
