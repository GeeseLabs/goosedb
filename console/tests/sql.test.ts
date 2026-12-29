import assert from "node:assert/strict";
import test from "node:test";
import {
  extractNamedParams,
  extractTargetStatement,
  hasExecutableSql,
  hasUnterminatedBlockComment,
  quotedCompletionRange,
  splitSqlStatements,
} from "../src/lib/sql.ts";

const split = (sql: string) => splitSqlStatements(sql).map((span) => span.sql);

test("quoted text does not split statements or declare parameters", () => {
  for (const token of [
    "`a;$p`",
    "`it's;$p`",
    "`a``;$p`",
    '"a"";$p"',
    "'a'';$p'",
    "'a\\'",
    "E'it\\'s;$p'",
    "e'a'';$p'",
    "E'a\\\\'",
    "E'a\\\\\\';$p'",
    "$$a;$p$$",
    "$tag$a;$p $$ $other$ ' $tag$",
    "$é$;$p$é$",
    "$का$;$p$का$",
    "/* ; /* $p ' */ ; */",
    "-- it's; $p\n",
    "-- it's; $p\r",
  ]) {
    const first = `SELECT ${token} , $a;`;
    assert.deepEqual(split(`${first} SELECT $b`), [first, "SELECT $b"], token);
    assert.deepEqual(extractNamedParams(`${first} SELECT $b, $a`), ["a", "b"], token);
  }
});

test("words and parameters containing quote prefixes or dollars stay whole", () => {
  assert.deepEqual(split("SELECT type'a\\'; SELECT 2"), ["SELECT type'a\\';", "SELECT 2"]);
  assert.deepEqual(split("SELECT $e'x\\'; SELECT 2;"), ["SELECT $e'x\\';", "SELECT 2;"]);
  assert.deepEqual(split("SELECT a$x$; SELECT b$x$"), ["SELECT a$x$;", "SELECT b$x$"]);
  assert.deepEqual(split("SELECT 1; /* note */; SELECT 2"), ["SELECT 1;", "SELECT 2"]);
  assert.deepEqual(split("SELECT 1 -- note\r; SELECT 2;"), ["SELECT 1 -- note\r;", "SELECT 2;"]);
  assert.deepEqual(extractNamedParams("SELECT a$x, $1, $2b, $2bé, $_c, ($d)::INT, $"), ["2b", "_c", "d"]);
});

test("cursor inside an empty or comment statement does not target neighboring SQL", () => {
  const doc = "/* note */; DELETE FROM t;";
  assert.equal(extractTargetStatement(doc, 3, 3).sql, "");
  assert.equal(extractTargetStatement(doc, 11, 11).sql, "");
  assert.equal(extractTargetStatement(doc, 15, 15).sql, "DELETE FROM t;");
  assert.deepEqual(split(doc), ["DELETE FROM t;"]);
  assert.equal(hasExecutableSql("/* note */;"), false);
  assert.equal(hasExecutableSql("SELECT 1;"), true);
  // Trailing whitespace after a statement still runs that statement,
  // but trailing whitespace after a comment-only slot must not jump back over it.
  assert.equal(extractTargetStatement("SELECT 1;\n", 10, 10).sql, "SELECT 1;");
  const trailingComment = "DELETE FROM t; /* note */;\n";
  assert.equal(extractTargetStatement(trailingComment, trailingComment.length, trailingComment.length).sql, "");
  assert.equal(hasUnterminatedBlockComment("DELETE FROM t; /* incomplete"), true);
  assert.equal(hasUnterminatedBlockComment("SELECT '/* literal'; SELECT 2;"), false);
  assert.equal(hasUnterminatedBlockComment("SELECT 1; /* closed */"), false);
});

test("quoted completion ranges absorb surrounding double quotes without doubling", () => {
  assert.deepEqual(quotedCompletionRange('SELECT "Or', 8, 10), { from: 7, to: 10 });
  assert.deepEqual(quotedCompletionRange('SELECT "Or"', 8, 10), { from: 7, to: 11 });
  assert.deepEqual(quotedCompletionRange("SELECT Or", 7, 9), { from: 7, to: 9 });
});

test("unterminated tokens extend to the end of the buffer", () => {
  for (const tail of ["'a; $p", "E'a\\'; $p", "`a; $p", '"a; $p', "$t$ a; $p", "/* a; $p", "-- a; $p", "E'a\\"]) {
    assert.deepEqual(split(`SELECT ${tail}`), [`SELECT ${tail}`]);
    assert.deepEqual(extractNamedParams(`SELECT ${tail}`), []);
  }
});

test("statement spans keep their offsets", () => {
  const sql = " SELECT 1 ; -- note\n SELECT `a;b`";
  assert.deepEqual(splitSqlStatements(sql), [
    { sql: "SELECT 1 ;", from: 0, to: 11 },
    { sql: "-- note\n SELECT `a;b`", from: 11, to: sql.length },
  ]);
});
