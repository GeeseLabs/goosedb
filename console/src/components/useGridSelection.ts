import { useState, type KeyboardEvent, type RefObject } from "react";
import { tsvCell } from "../lib/sql";

type Point = { index: number; column: number };
type Range = { anchor: Point; focus: Point };
type Row = { index: number; row: unknown[] };

export function useGridSelection(
  host: RefObject<HTMLDivElement | null>,
  rows: Row[],
  order: number[],
  copy: (text: string) => void,
) {
  const [range, setRange] = useState<Range | null>(null);
  const position = (point: Point) => ({
    y: rows.findIndex((r) => r.index === point.index),
    x: order.indexOf(point.column),
  });
  const a = range && position(range.anchor);
  const b = range && position(range.focus);
  const bounds = a && b && Math.min(a.x, b.x, a.y, b.y) >= 0 ? {
    left: Math.min(a.x, b.x), right: Math.max(a.x, b.x),
    top: Math.min(a.y, b.y), bottom: Math.max(a.y, b.y),
  } : null;

  function select(point: Point, extend: boolean) {
    setRange((prev) => ({ anchor: extend && bounds && prev ? prev.anchor : point, focus: point }));
  }

  function selectedText() {
    if (!bounds) return "";
    const cols = order.slice(bounds.left, bounds.right + 1);
    const block = rows.slice(bounds.top, bounds.bottom + 1);
    return block.map(({ row }) => cols.map((i) => tsvCell(row[i])).join("\t")).join("\n");
  }

  function keyDown(e: KeyboardEvent<HTMLDivElement>) {
    if (e.target !== host.current || !bounds || !b) return;
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "c") {
      e.preventDefault();
      copy(selectedText());
      return;
    }
    if (e.key === "Escape") return setRange(null);
    const { key } = e;
    if (!["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown"].includes(key)) return;
    e.preventDefault();
    const x = b.x + Number(key === "ArrowRight") - Number(key === "ArrowLeft");
    const y = b.y + Number(key === "ArrowDown") - Number(key === "ArrowUp");
    if (!rows[y] || order[x] === undefined) return;
    const point = { index: rows[y].index, column: order[x] };
    select(point, e.shiftKey);
    host.current?.querySelector(`tr[data-row="${point.index + 1}"] td[data-column="${point.column}"]`)
      ?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }

  return { setRange, keyDown, select, bounds, selectedText };
}
