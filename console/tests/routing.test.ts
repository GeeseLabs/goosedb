import assert from "node:assert/strict";
import test from "node:test";
import { getVisibleSidebarTabs } from "../src/components/sql/types.ts";
import { summarizeCacheStats } from "../src/lib/cacheSummary.ts";
import { readInitialPage, resolvePageId, WORKSPACE_META, WORKSPACE_ORDER } from "../src/lib/routing.ts";
import type { CacheStats } from "../src/types.ts";

test("navigation exposes 4 workspaces with SQL as default and Profile Player", () => {
  assert.deepEqual(WORKSPACE_ORDER, ["sql", "jobs", "cluster", "profile"]);
  assert.equal(WORKSPACE_META.sql.label, "SQL");
  assert.equal(WORKSPACE_META.jobs.label, "Jobs");
  assert.equal(WORKSPACE_META.cluster.label, "Cluster");
  assert.equal(WORKSPACE_META.profile.label, "Profile");
  assert.equal(readInitialPage("", ""), "sql");
});

test("legacy hash and query routes redirect smoothly to the 4 workspaces", () => {
  assert.equal(resolvePageId("#overview"), "sql");
  assert.equal(resolvePageId("#sources"), "sql");
  assert.equal(resolvePageId("#cache"), "cluster");
  assert.equal(resolvePageId("#flow"), "profile");
  assert.equal(resolvePageId("#profile"), "profile");
  assert.equal(resolvePageId("OVERVIEW"), "sql");
  assert.equal(resolvePageId("/sources"), "sql");
  assert.equal(resolvePageId("#/cache?tab=raw"), "cluster");
  assert.equal(resolvePageId("#jobs"), "jobs");
  assert.equal(resolvePageId("#cluster"), "cluster");
  assert.equal(resolvePageId("#sql"), "sql");
  assert.equal(resolvePageId("unknown-page"), "sql");

  assert.equal(readInitialPage("?page=overview", ""), "sql");
  assert.equal(readInitialPage("?page=sources", ""), "sql");
  assert.equal(readInitialPage("?page=cache", ""), "cluster");
  assert.equal(readInitialPage("?page=profile", ""), "profile");
  assert.equal(readInitialPage("", "#cache"), "cluster");
  assert.equal(readInitialPage("", "#flow"), "profile");
  assert.equal(readInitialPage("", "#jobs"), "jobs");
  assert.equal(readInitialPage("?page=jobs", "#cache"), "jobs");
});

test("collapsible SQL sidebar hides Notebooks tab when notebooks_enabled is false", () => {
  assert.deepEqual(getVisibleSidebarTabs(false), ["catalog", "saved", "history"]);
  assert.deepEqual(getVisibleSidebarTabs(true), ["catalog", "notebooks", "saved", "history"]);
  assert.deepEqual(getVisibleSidebarTabs(undefined), ["catalog", "notebooks", "saved", "history"]);
  assert.deepEqual(getVisibleSidebarTabs(null), ["catalog", "notebooks", "saved", "history"]);
});

test("merged Cluster cache summary aggregates coordinator and worker stats", () => {
  const empty = summarizeCacheStats(null);
  assert.equal(empty.activeNodes, 0);
  assert.equal(empty.hitPct, null);
  assert.equal(empty.managedMemoryBytes, 0);

  const mk = (partial: Partial<CacheStats>): CacheStats => ({
    l1_hits: 0,
    l2_hits: 0,
    l2_misses: 0,
    l2_read_overloads: 0,
    l2_read_busy_misses: 0,
    l2_read_memory_misses: 0,
    write_rejections: 0,
    bypasses: 0,
    managed_memory_bytes: 0,
    managed_memory_limit_bytes: 0,
    peak_disk_bytes: 0,
    startup_mode: "warm",
    inner_get_requests: 0,
    inner_bytes_transferred: 0,
    ...partial,
  });

  const merged = summarizeCacheStats({
    coordinator: mk({
      l1_hits: 60,
      l2_hits: 20,
      l2_misses: 20,
      managed_memory_bytes: 512,
      managed_memory_limit_bytes: 1024,
      peak_disk_bytes: 4096,
      inner_bytes_transferred: 2048,
      bypasses: 1,
    }),
    workers: {
      "worker-1": mk({
        l1_hits: 10,
        l2_hits: 10,
        l2_misses: 0,
        managed_memory_bytes: 256,
        managed_memory_limit_bytes: 1024,
        peak_disk_bytes: 1024,
        inner_bytes_transferred: 512,
        write_rejections: 2,
      }),
    },
  });

  assert.equal(merged.activeNodes, 2);
  assert.equal(merged.l1Hits, 70);
  assert.equal(merged.l2Hits, 30);
  assert.equal(merged.l2Misses, 20);
  assert.ok(merged.hitPct != null && Math.abs(merged.hitPct - (100 / 120) * 100) < 1e-6);
  assert.equal(merged.managedMemoryBytes, 768);
  assert.equal(merged.managedMemoryLimitBytes, 2048);
  assert.equal(merged.memoryPct, 37.5);
  assert.equal(merged.peakDiskBytes, 5120);
  assert.equal(merged.upstreamBytes, 2560);
  assert.equal(merged.overloads, 3);
});
