//! A compact line-level diff snippet for the edited-files reminder. It shows
//! NEW-side context lines around each change, with line numbers, hunks
//! separated by an ellipsis, capped in JavaScript UTF-16 `.length` units,
//! using an LCS-based implementation.
//! Deleted lines are dropped; a change is surfaced by the surrounding
//! context.

use crate::runtime_values::{utf16_slice_utf8_byte_len, RuntimeString};
use std::time::{Duration, Instant};

const DEFAULT_CONTEXT_LINES: usize = 3;
const DEFAULT_MAX_BYTES: usize = 8_000;
/// Above this, skip the O(n·m) LCS and fall back to a whole-middle replacement.
const LCS_CELL_BUDGET: usize = 4_000_000;

/// Maximum UTF-8 byte length of either input side accepted by [`full_file_diff`]
/// and [`full_turn_file_diff`]. Files past this threshold degrade to `None`
/// rather than holding multi-megabyte diff buffers in memory.
pub const MAX_FULL_DIFF_INPUT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum UTF-8 byte length of a rendered unified diff or raw snapshot diff,
/// matching the desktop patch display limit.
pub const MAX_FULL_DIFF_BYTES: usize = 1024 * 1024;
/// Maximum wall-clock budget spent computing a unified diff before aborting.
pub const MAX_FULL_DIFF_DURATION: Duration = Duration::from_millis(150);

/// Counting has its own budgets, deliberately not the snippet's.
///
/// The snippet above may declare the whole middle replaced when the table gets
/// too big: a reader only loses some surrounding context. A COUNT that degrades
/// the same way reports a rewritten file for a two-line edit — a 10k-line source
/// file with one edit near the top and one near the bottom trims almost nothing
/// off either end, so the middle alone needs ~10^8 cells and every such edit read
/// as ±10k. So the counting path never guesses: it measures exactly or says it
/// could not.
///
/// Two tiers, because the affordable cases are different shapes. The table is
/// bounded by area, so it takes any edit distance as long as the middle is small.
/// Myers is bounded by edit distance, so it takes any size as long as the edit is
/// small — which is the shape a source file being edited actually has.
const MAX_COUNT_DP_CELLS: usize = 2_000_000;
const MAX_COUNT_EDIT_DISTANCE: usize = 2_048;
const MAX_COUNT_DURATION: Duration = Duration::from_millis(75);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpKind {
    Eq,
    Add,
    Del,
}

struct Op {
    kind: OpKind,
    line: RuntimeString,
    /// NEW-side 0-based index, or -1 for a deletion.
    new_index: i64,
}

/// Line ops aligning `a`→`b`, with a common prefix/suffix fast-path + size guard.
fn diff_lines(a: &[RuntimeString], b: &[RuntimeString]) -> Vec<Op> {
    let mut ops: Vec<Op> = Vec::new();
    // Trim the common prefix.
    let mut p = 0usize;
    while p < a.len() && p < b.len() && a[p] == b[p] {
        ops.push(Op {
            kind: OpKind::Eq,
            line: b[p].clone(),
            new_index: p as i64,
        });
        p += 1;
    }
    // Trim the common suffix (not overlapping the prefix).
    let mut sa = a.len();
    let mut sb = b.len();
    while sa > p && sb > p && a[sa - 1] == b[sb - 1] {
        sa -= 1;
        sb -= 1;
    }
    let a_mid = &a[p..sa];
    let b_mid = &b[p..sb];
    let mut mid_ops: Vec<Op> = Vec::new();
    if a_mid.is_empty() {
        for (k, line) in b_mid.iter().enumerate() {
            mid_ops.push(Op {
                kind: OpKind::Add,
                line: line.clone(),
                new_index: (p + k) as i64,
            });
        }
    } else if b_mid.is_empty() {
        for line in a_mid {
            mid_ops.push(Op {
                kind: OpKind::Del,
                line: line.clone(),
                new_index: -1,
            });
        }
    } else if a_mid.len().saturating_mul(b_mid.len()) > LCS_CELL_BUDGET {
        // Too large for LCS: treat the whole middle as a replacement.
        for line in a_mid {
            mid_ops.push(Op {
                kind: OpKind::Del,
                line: line.clone(),
                new_index: -1,
            });
        }
        for (k, line) in b_mid.iter().enumerate() {
            mid_ops.push(Op {
                kind: OpKind::Add,
                line: line.clone(),
                new_index: (p + k) as i64,
            });
        }
    } else {
        mid_ops.extend(lcs_ops(a_mid, b_mid, p as i64));
    }
    ops.extend(mid_ops);
    // Re-attach the common suffix as eq ops.
    for (k, line) in b.iter().enumerate().skip(sb) {
        ops.push(Op {
            kind: OpKind::Eq,
            line: line.clone(),
            new_index: k as i64,
        });
    }
    ops
}

/// Classic LCS backtrack over `a`/`b`; NEW-side indices offset by `base`.
fn lcs_ops(a: &[RuntimeString], b: &[RuntimeString], base: i64) -> Vec<Op> {
    let n = a.len();
    let m = b.len();
    let mut dp = vec![vec![0i32; m + 1]; n + 1];
    for (i, a_line) in a.iter().enumerate().rev() {
        for (j, b_line) in b.iter().enumerate().rev() {
            dp[i][j] = if a_line == b_line {
                dp[i + 1][j + 1] + 1
            } else {
                dp[i + 1][j].max(dp[i][j + 1])
            };
        }
    }
    let mut ops = Vec::new();
    let mut i = 0;
    let mut j = 0;
    while i < n && j < m {
        if a[i] == b[j] {
            ops.push(Op {
                kind: OpKind::Eq,
                line: b[j].clone(),
                new_index: base + j as i64,
            });
            i += 1;
            j += 1;
        } else if dp[i + 1][j] >= dp[i][j + 1] {
            ops.push(Op {
                kind: OpKind::Del,
                line: a[i].clone(),
                new_index: -1,
            });
            i += 1;
        } else {
            ops.push(Op {
                kind: OpKind::Add,
                line: b[j].clone(),
                new_index: base + j as i64,
            });
            j += 1;
        }
    }
    while i < n {
        ops.push(Op {
            kind: OpKind::Del,
            line: a[i].clone(),
            new_index: -1,
        });
        i += 1;
    }
    while j < m {
        ops.push(Op {
            kind: OpKind::Add,
            line: b[j].clone(),
            new_index: base + j as i64,
        });
        j += 1;
    }
    ops
}

fn number_line(n: i64, line: &RuntimeString) -> RuntimeString {
    RuntimeString::from(format!("{n:>6}\t")).concat(line)
}

/// JavaScript `String.prototype.split("\n")` over exact UTF-16 code units.
fn split_lines(content: &RuntimeString) -> Vec<RuntimeString> {
    let units = content.as_utf16();
    let mut lines = Vec::new();
    let mut start = 0;
    for (index, unit) in units.iter().copied().enumerate() {
        if unit == u16::from(b'\n') {
            lines.push(RuntimeString::from_utf16(units[start..index].to_vec()));
            start = index + 1;
        }
    }
    lines.push(RuntimeString::from_utf16(units[start..].to_vec()));
    lines
}

fn join_runtime_strings(values: &[RuntimeString], separator: &str) -> RuntimeString {
    let Some(mut output) = values.first().cloned() else {
        return RuntimeString::default();
    };
    let separator = RuntimeString::from(separator);
    for value in &values[1..] {
        output = output.concat(&separator).concat(value);
    }
    output
}

/// The lines a file HAS, for counting.
///
/// [`split_lines`] is a faithful `split("\n")`, so it reports a trailing empty
/// slot after a final newline and reports one empty line for an empty file. Both
/// are right for rendering an aligned snippet and wrong for counting: they made
/// a creation report a removed line (the phantom empty baseline line has nothing
/// to align with unless the new content happens to end in a newline), so the
/// same edit counted differently depending on whether the file ended with `\n`.
fn counted_line_slices(content: &RuntimeString) -> Vec<&[u16]> {
    let mut lines: Vec<&[u16]> = content
        .as_utf16()
        .split(|unit| *unit == u16::from(b'\n'))
        .collect();
    if lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    lines
}

#[derive(Debug)]
struct DiffBudgetExceeded;

struct BoundedDiffHook<'a, D> {
    inner: D,
    old: &'a [&'a [u16]],
    new: &'a [&'a [u16]],
    deadline: Instant,
    changed_utf8_bytes: usize,
    max_diff_bytes: usize,
}

impl<'a, D> BoundedDiffHook<'a, D> {
    fn check_deadline(&self) -> Result<(), DiffBudgetExceeded> {
        if Instant::now() >= self.deadline {
            return Err(DiffBudgetExceeded);
        }
        Ok(())
    }

    fn account_lines(&mut self, lines: &[&[u16]]) -> Result<(), DiffBudgetExceeded> {
        for (index, line) in lines.iter().enumerate() {
            if index.is_multiple_of(256) {
                self.check_deadline()?;
            }
            // Account for the leading `+`/`-` prefix byte plus the line's UTF-8 bytes.
            self.changed_utf8_bytes = self
                .changed_utf8_bytes
                .saturating_add(1)
                .saturating_add(utf16_slice_utf8_byte_len(line));
            if self.changed_utf8_bytes > self.max_diff_bytes {
                return Err(DiffBudgetExceeded);
            }
        }
        Ok(())
    }
}

impl<'a, D> similar::algorithms::DiffHook for BoundedDiffHook<'a, D>
where
    D: similar::algorithms::DiffHook<Error = std::convert::Infallible>,
{
    type Error = DiffBudgetExceeded;

    fn equal(&mut self, old_index: usize, new_index: usize, len: usize) -> Result<(), Self::Error> {
        self.check_deadline()?;
        let Ok(()) = self.inner.equal(old_index, new_index, len);
        Ok(())
    }

    fn delete(
        &mut self,
        old_index: usize,
        old_len: usize,
        new_index: usize,
    ) -> Result<(), Self::Error> {
        self.check_deadline()?;
        self.account_lines(&self.old[old_index..old_index + old_len])?;
        let Ok(()) = self.inner.delete(old_index, old_len, new_index);
        Ok(())
    }

    fn insert(
        &mut self,
        old_index: usize,
        new_index: usize,
        new_len: usize,
    ) -> Result<(), Self::Error> {
        self.check_deadline()?;
        self.account_lines(&self.new[new_index..new_index + new_len])?;
        let Ok(()) = self.inner.insert(old_index, new_index, new_len);
        Ok(())
    }

    fn replace(
        &mut self,
        old_index: usize,
        old_len: usize,
        new_index: usize,
        new_len: usize,
    ) -> Result<(), Self::Error> {
        self.check_deadline()?;
        self.account_lines(&self.old[old_index..old_index + old_len])?;
        self.account_lines(&self.new[new_index..new_index + new_len])?;
        let Ok(()) = self.inner.replace(old_index, old_len, new_index, new_len);
        Ok(())
    }

    fn finish(&mut self) -> Result<(), Self::Error> {
        self.check_deadline()?;
        let Ok(()) = self.inner.finish();
        Ok(())
    }
}

/// Retain a raw file snapshot as a diff preview only when it fits within
/// [`MAX_FULL_DIFF_BYTES`].
pub fn bounded_raw_file_diff(content: &RuntimeString) -> Option<RuntimeString> {
    if content.as_utf16().len() > MAX_FULL_DIFF_BYTES
        || content.utf8_byte_len() > MAX_FULL_DIFF_BYTES
    {
        return None;
    }
    Some(content.clone())
}

/// Unified diff for durable conversation inspection, bounded by input size,
/// rendered UTF-8 byte budget, and wall-clock compute budget. Returns `None`
/// when any limit is exceeded so large or expensive edits degrade cleanly.
pub fn full_file_diff(before: &RuntimeString, after: &RuntimeString) -> Option<RuntimeString> {
    full_file_diff_with_limits(
        before,
        after,
        MAX_FULL_DIFF_INPUT_BYTES,
        MAX_FULL_DIFF_BYTES,
        MAX_FULL_DIFF_DURATION,
    )
}

pub(crate) fn full_file_diff_with_limits(
    before: &RuntimeString,
    after: &RuntimeString,
    max_input_bytes: usize,
    max_diff_bytes: usize,
    max_duration: Duration,
) -> Option<RuntimeString> {
    use similar::algorithms::{diff_slices_deadline, Algorithm, Capture, Compact, Replace};
    use similar::{group_diff_ops, ChangeTag};

    // UTF-16 code-unit length is always a lower bound on UTF-8 byte length,
    // allowing an O(1) rejection before scanning multi-megabyte strings.
    if before.as_utf16().len() > max_input_bytes || after.as_utf16().len() > max_input_bytes {
        return None;
    }
    if before.utf8_byte_len() > max_input_bytes || after.utf8_byte_len() > max_input_bytes {
        return None;
    }
    if before == after {
        return Some(RuntimeString::default());
    }
    if max_duration.is_zero() {
        return None;
    }
    let header = "--- before\n+++ after\n";
    if header.len() > max_diff_bytes {
        return None;
    }

    let deadline = Instant::now() + max_duration;
    let old: Vec<&[u16]> = before
        .as_utf16()
        .split_inclusive(|unit| *unit == u16::from(b'\n'))
        .collect();
    let new: Vec<&[u16]> = after
        .as_utf16()
        .split_inclusive(|unit| *unit == u16::from(b'\n'))
        .collect();
    let mut hook = BoundedDiffHook {
        inner: Compact::new(Replace::new(Capture::new()), &old, &new),
        old: &old,
        new: &new,
        deadline,
        changed_utf8_bytes: header.len(),
        max_diff_bytes,
    };
    diff_slices_deadline(Algorithm::Myers, &mut hook, &old, &new, Some(deadline)).ok()?;
    if Instant::now() >= deadline {
        return None;
    }
    let ops = hook.inner.into_inner().into_inner().into_ops();

    let no_newline_marker = "\n\\ No newline at end of file\n";
    let mut output_utf8_bytes = header.len();
    let mut output: Vec<u16> = header.encode_utf16().collect();
    let mut emitted_lines = 0usize;
    for group in group_diff_ops(ops, 3) {
        if Instant::now() >= deadline {
            return None;
        }
        let old_start = group.first().unwrap().old_range().start;
        let old_end = group.last().unwrap().old_range().end;
        let new_start = group.first().unwrap().new_range().start;
        let new_end = group.last().unwrap().new_range().end;
        let old_count = old_end - old_start;
        let new_count = new_end - new_start;
        let hunk_header = format!(
            "@@ -{},{} +{},{} @@\n",
            old_start + usize::from(old_count > 0),
            old_count,
            new_start + usize::from(new_count > 0),
            new_count
        );
        output_utf8_bytes = output_utf8_bytes.saturating_add(hunk_header.len());
        if output_utf8_bytes > max_diff_bytes {
            return None;
        }
        output.extend(hunk_header.encode_utf16());
        for op in group {
            for change in op.iter_changes(&old, &new) {
                emitted_lines += 1;
                if emitted_lines.is_multiple_of(256) && Instant::now() >= deadline {
                    return None;
                }
                let line = change.value();
                let needs_no_newline = line.last() != Some(&u16::from(b'\n'));
                let line_bytes = 1usize
                    .saturating_add(utf16_slice_utf8_byte_len(line))
                    .saturating_add(if needs_no_newline {
                        no_newline_marker.len()
                    } else {
                        0
                    });
                output_utf8_bytes = output_utf8_bytes.saturating_add(line_bytes);
                if output_utf8_bytes > max_diff_bytes {
                    return None;
                }
                output.push(u16::from(match change.tag() {
                    ChangeTag::Equal => b' ',
                    ChangeTag::Insert => b'+',
                    ChangeTag::Delete => b'-',
                }));
                output.extend_from_slice(line);
                if needs_no_newline {
                    output.extend(no_newline_marker.encode_utf16());
                }
            }
        }
    }
    Some(RuntimeString::from_utf16(output))
}

/// Preserve existence changes even when both text snapshots are empty. The
/// mode headers are conventional patch markers for creation/deletion; a true
/// content-and-existence cancellation remains an empty diff. Returns `None`
/// when the combined patch exceeds the diff input, byte, or compute budgets.
pub fn full_turn_file_diff(
    before: &RuntimeString,
    after: &RuntimeString,
    existed_before: bool,
    exists_after: bool,
) -> Option<RuntimeString> {
    full_turn_file_diff_with_limits(
        before,
        after,
        existed_before,
        exists_after,
        MAX_FULL_DIFF_INPUT_BYTES,
        MAX_FULL_DIFF_BYTES,
        MAX_FULL_DIFF_DURATION,
    )
}

pub(crate) fn full_turn_file_diff_with_limits(
    before: &RuntimeString,
    after: &RuntimeString,
    existed_before: bool,
    exists_after: bool,
    max_input_bytes: usize,
    max_diff_bytes: usize,
    max_duration: Duration,
) -> Option<RuntimeString> {
    let mode = match (existed_before, exists_after) {
        (false, true) => Some("new file mode 100644\n"),
        (true, false) => Some("deleted file mode 100644\n"),
        _ => None,
    };
    let mode_bytes = mode.map_or(0, str::len);
    let diff_budget = max_diff_bytes.checked_sub(mode_bytes)?;
    let diff =
        full_file_diff_with_limits(before, after, max_input_bytes, diff_budget, max_duration)?;
    let Some(mode) = mode else {
        return Some(diff);
    };
    let diff = if diff.as_utf16().is_empty() {
        let empty_header = "--- before\n+++ after\n";
        if mode_bytes.saturating_add(empty_header.len()) > max_diff_bytes {
            return None;
        }
        RuntimeString::from(empty_header)
    } else {
        diff
    };
    Some(RuntimeString::from(mode).concat(&diff))
}

/// How many lines an edit added and removed.
///
/// An edit tool reports this on its `file_change` event so a host can show the
/// volume a turn produced. `None` means no exact answer was affordable, and a
/// host must render that as unknown — never as zero, and never as the whole file.
///
/// A creation passes an empty `before` and a deletion an empty `after`; an empty
/// file counts as zero lines, so those degenerate to all-add / all-del without a
/// special case.
pub fn line_change_counts(before: &RuntimeString, after: &RuntimeString) -> Option<(u64, u64)> {
    if before == after {
        return Some((0, 0));
    }
    let a = counted_line_slices(before);
    let b = counted_line_slices(after);
    // Only the middle needs measuring, and trimming it is what makes the budgets
    // below reachable at all: an edit inside a large file leaves the matching head
    // and tail out of the problem entirely.
    let mut prefix = 0usize;
    while prefix < a.len() && prefix < b.len() && a[prefix] == b[prefix] {
        prefix += 1;
    }
    let mut end_a = a.len();
    let mut end_b = b.len();
    while end_a > prefix && end_b > prefix && a[end_a - 1] == b[end_b - 1] {
        end_a -= 1;
        end_b -= 1;
    }
    let a_mid = &a[prefix..end_a];
    let b_mid = &b[prefix..end_b];
    if a_mid.is_empty() || b_mid.is_empty() {
        return Some((b_mid.len() as u64, a_mid.len() as u64));
    }
    let deadline = Instant::now() + MAX_COUNT_DURATION;
    let cells = (a_mid.len() + 1).saturating_mul(b_mid.len() + 1);
    let common = if cells <= MAX_COUNT_DP_CELLS {
        lcs_length(a_mid, b_mid, deadline)?
    } else {
        // Myers yields the edit distance; the alignment it implies has the same
        // common-line count an LCS table would have found, so both tiers answer
        // in the same units.
        let distance = myers_edit_distance(a_mid, b_mid, deadline)?;
        (a_mid.len() + b_mid.len() - distance) / 2
    };
    Some(((b_mid.len() - common) as u64, (a_mid.len() - common) as u64))
}

/// Length of the longest common subsequence, over two rolling rows.
///
/// Only the length is needed here, so this holds O(m) instead of the O(n·m) the
/// op-emitting [`lcs_ops`] must keep to backtrack through.
fn lcs_length(a: &[&[u16]], b: &[&[u16]], deadline: Instant) -> Option<usize> {
    let mut previous = vec![0usize; b.len() + 1];
    let mut current = vec![0usize; b.len() + 1];
    for (i, a_line) in a.iter().enumerate() {
        if i % 64 == 0 && Instant::now() > deadline {
            return None;
        }
        for (j, b_line) in b.iter().enumerate() {
            current[j + 1] = if a_line == b_line {
                previous[j] + 1
            } else {
                previous[j + 1].max(current[j])
            };
        }
        std::mem::swap(&mut previous, &mut current);
    }
    Some(previous[b.len()])
}

/// The shortest edit distance between the two line sequences, or `None` when it
/// exceeds [`MAX_COUNT_EDIT_DISTANCE`] or the deadline.
///
/// Myers' greedy forward pass, furthest-reaching path per diagonal. No trace is
/// kept because the count needs the distance only, which also keeps this to O(D)
/// memory instead of O(D²).
fn myers_edit_distance(a: &[&[u16]], b: &[&[u16]], deadline: Instant) -> Option<usize> {
    let n = a.len() as i64;
    let m = b.len() as i64;
    let max_distance = (a.len() + b.len()).min(MAX_COUNT_EDIT_DISTANCE) as i64;
    // `furthest[k + max_distance]` is the largest x reached on diagonal k = x - y.
    // A diagonal is only ever read at the opposite parity to the one being
    // written, so one buffer serves every round.
    let mut furthest = vec![0i64; (2 * max_distance + 3) as usize];
    let offset = max_distance + 1;
    for distance in 0..=max_distance {
        if Instant::now() > deadline {
            return None;
        }
        let mut k = -distance;
        while k <= distance {
            let index = (k + offset) as usize;
            let mut x = if distance == 0 {
                0
            } else if k == -distance || (k != distance && furthest[index - 1] < furthest[index + 1])
            {
                furthest[index + 1]
            } else {
                furthest[index - 1] + 1
            };
            let mut y = x - k;
            while x < n && y < m && a[x as usize] == b[y as usize] {
                x += 1;
                y += 1;
            }
            furthest[index] = x;
            if x >= n && y >= m {
                return Some(distance as usize);
            }
            k += 2;
        }
    }
    None
}

/// Options for [`diff_snippet`].
#[derive(Debug, Clone, Default)]
pub struct DiffSnippetOptions {
    pub context: Option<usize>,
    pub max_bytes: Option<usize>,
}

/// A compact NEW-side diff snippet, or "" when the contents are line-identical.
pub fn diff_snippet(
    old_content: &RuntimeString,
    new_content: &RuntimeString,
    opts: DiffSnippetOptions,
) -> RuntimeString {
    if old_content == new_content {
        return RuntimeString::default();
    }
    let context = opts.context.unwrap_or(DEFAULT_CONTEXT_LINES) as i64;
    let max_bytes = opts.max_bytes.unwrap_or(DEFAULT_MAX_BYTES);
    let a = split_lines(old_content);
    let b = split_lines(new_content);
    let ops = diff_lines(&a, &b);

    // Keep ops within `context` lines of any change.
    let changed: Vec<bool> = ops.iter().map(|o| o.kind != OpKind::Eq).collect();
    if !changed.iter().any(|&c| c) {
        return RuntimeString::default();
    }
    let len = ops.len() as i64;
    let keep: Vec<bool> = (0..ops.len())
        .map(|k| {
            for d in -context..=context {
                let x = k as i64 + d;
                if x >= 0 && x < len && changed[x as usize] {
                    return true;
                }
            }
            false
        })
        .collect();

    // Emit kept NEW-side lines (eq + add; deletions dropped), with an ellipsis
    // where the NEW line numbers jump.
    let mut out: Vec<RuntimeString> = Vec::new();
    let mut prev_n: Option<i64> = None;
    for (k, o) in ops.iter().enumerate() {
        if !keep[k] || o.kind == OpKind::Del {
            continue;
        }
        if !out.is_empty() && prev_n.map(|p| p + 1) != Some(o.new_index) {
            out.push(RuntimeString::from("…"));
        }
        out.push(number_line(o.new_index + 1, &o.line));
        prev_n = Some(o.new_index);
    }
    if out.is_empty() {
        return RuntimeString::default();
    }

    // The option is named `maxBytes` for historical reasons, but the contract
    // compares JavaScript `.length`: truncate by UTF-16 code unit at a line
    // boundary.
    let mut snippet = join_runtime_strings(&out, "\n");
    if snippet.len_utf16() > max_bytes {
        // The truncation contract uses `.length`/`lastIndexOf`/`slice`
        // semantics in UTF-16 code units. The fallback may intentionally split
        // a surrogate pair when no earlier newline exists.
        let cut = snippet.as_utf16()[..=max_bytes]
            .iter()
            .rposition(|&unit| unit == u16::from(b'\n'));
        let head_end = match cut {
            Some(index) if index > 0 => index,
            _ => max_bytes,
        };
        let head = snippet.slice_utf16(..head_end);
        let shown_lines = if head.is_empty() {
            0
        } else {
            head.as_utf16()
                .iter()
                .filter(|&&unit| unit == u16::from(b'\n'))
                .count()
                + 1
        };
        snippet = head
            .concat(&RuntimeString::from("\n… ["))
            .concat(&RuntimeString::from((out.len() - shown_lines).to_string()))
            .concat(&RuntimeString::from(" more changed lines truncated]"));
    }
    snippet
}

#[cfg(test)]
mod tests {
    #[test]
    fn full_diff_preserves_missing_newlines_and_distant_changes_within_budget() {
        let newline = full_file_diff(&"hello".into(), &"hello\n".into())
            .expect("small diff fits within budget")
            .try_to_utf8()
            .unwrap();
        assert_eq!(
            newline,
            "--- before\n+++ after\n@@ -1,1 +1,1 @@\n-hello\n\\ No newline at end of file\n+hello\n"
        );
        let before = (0..10_000)
            .map(|index| format!("line {index}\n"))
            .collect::<String>();
        let after = before
            .replace("line 2\n", "changed first\n")
            .replace("line 9998\n", "changed last\n");
        let diff = full_file_diff(&before.into(), &after.into())
            .expect("two-line edit in 10k-line file fits within budget")
            .try_to_utf8()
            .unwrap();
        assert_eq!(diff.matches("@@ -").count(), 2);
        assert!(diff.contains("-line 2\n+changed first\n"));
        assert!(diff.contains("-line 9998\n+changed last\n"));
        assert!(!diff.contains("line 5000"));
        let long = "🦀完整\n".repeat(6000);
        let full = full_file_diff(&RuntimeString::default(), &long.clone().into())
            .expect("66 KiB creation diff fits within 1 MiB budget")
            .try_to_utf8()
            .unwrap();
        assert_eq!(full.matches("+🦀完整\n").count(), 6000);
    }

    #[test]
    fn full_diff_returns_none_when_either_side_exceeds_input_limit() {
        let oversized = RuntimeString::from("a".repeat(MAX_FULL_DIFF_INPUT_BYTES + 1));
        assert_eq!(full_file_diff(&oversized, &RuntimeString::from("a")), None);
        assert_eq!(full_file_diff(&RuntimeString::from("a"), &oversized), None);
        assert_eq!(full_file_diff(&oversized, &oversized), None);
    }

    #[test]
    fn full_diff_returns_none_when_single_line_diff_exceeds_byte_limit() {
        // Two 2 MiB single-line files are each within the 4 MiB input limit,
        // but a 1-char edit produces a ~4 MiB diff that trips the 1 MiB cap.
        let mut before = "x".repeat(2 * 1024 * 1024);
        let after = {
            let mut copy = before.clone();
            copy.replace_range(0..1, "y");
            copy
        };
        assert_eq!(
            full_file_diff(
                &RuntimeString::from(before.as_str()),
                &RuntimeString::from(after)
            ),
            None
        );
        // Creating a 2 MiB file also trips the 1 MiB output cap.
        before.push('\n');
        assert_eq!(
            full_turn_file_diff(
                &RuntimeString::default(),
                &RuntimeString::from(before),
                false,
                true
            ),
            None
        );
    }

    #[test]
    fn full_diff_returns_none_when_compute_budget_expires() {
        let before = (0..1_000).map(|i| format!("old-{i}\n")).collect::<String>();
        let after = (0..1_000).map(|i| format!("new-{i}\n")).collect::<String>();
        assert_eq!(
            full_file_diff_with_limits(
                &RuntimeString::from(before),
                &RuntimeString::from(after),
                MAX_FULL_DIFF_INPUT_BYTES,
                MAX_FULL_DIFF_BYTES,
                Duration::ZERO,
            ),
            None
        );
    }

    #[test]
    fn full_diff_and_turn_diff_enforce_exact_output_byte_boundary() {
        let before = RuntimeString::from("alpha\n");
        let after = RuntimeString::from("beta\n");
        let rendered = full_file_diff(&before, &after).expect("small diff");
        let exact_bytes = rendered.utf8_byte_len();
        assert!(full_file_diff_with_limits(
            &before,
            &after,
            MAX_FULL_DIFF_INPUT_BYTES,
            exact_bytes,
            MAX_FULL_DIFF_DURATION,
        )
        .is_some());
        assert_eq!(
            full_file_diff_with_limits(
                &before,
                &after,
                MAX_FULL_DIFF_INPUT_BYTES,
                exact_bytes - 1,
                MAX_FULL_DIFF_DURATION,
            ),
            None
        );

        let created = full_turn_file_diff(&RuntimeString::default(), &after, false, true)
            .expect("small creation turn diff");
        let created_bytes = created.utf8_byte_len();
        assert!(full_turn_file_diff_with_limits(
            &RuntimeString::default(),
            &after,
            false,
            true,
            MAX_FULL_DIFF_INPUT_BYTES,
            created_bytes,
            MAX_FULL_DIFF_DURATION,
        )
        .is_some());
        assert_eq!(
            full_turn_file_diff_with_limits(
                &RuntimeString::default(),
                &after,
                false,
                true,
                MAX_FULL_DIFF_INPUT_BYTES,
                created_bytes - 1,
                MAX_FULL_DIFF_DURATION,
            ),
            None
        );
    }

    #[test]
    fn bounded_raw_file_diff_respects_one_mib_cap() {
        let exact = RuntimeString::from("a".repeat(MAX_FULL_DIFF_BYTES));
        assert!(bounded_raw_file_diff(&exact).is_some());
        let over = RuntimeString::from("a".repeat(MAX_FULL_DIFF_BYTES + 1));
        assert_eq!(bounded_raw_file_diff(&over), None);
    }

    #[test]
    fn large_multiline_file_small_edit_stays_within_budget_and_fast() {
        // 60k lines (~2.5 MiB) with two changed lines: both sides fit the 4 MiB
        // input cap and the rendered diff is tiny (< 1 KiB).
        let before: String = (0..60_000)
            .map(|i| format!("line-{i:06}-padding-content-for-size\n"))
            .collect();
        let after = before
            .replace("line-000010-padding-content-for-size\n", "EDITED-TOP\n")
            .replace("line-059990-padding-content-for-size\n", "EDITED-BOTTOM\n");
        let started = Instant::now();
        let diff = full_file_diff(&RuntimeString::from(before), &RuntimeString::from(after))
            .expect("small edit in 2.5 MiB multiline file produces a compact diff")
            .try_to_utf8()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(diff.contains("+EDITED-TOP\n"));
        assert!(diff.contains("+EDITED-BOTTOM\n"));
        assert!(diff.len() < 4096);
    }

    #[test]
    fn huge_unmeasurable_multiline_rewrite_bails_quickly_without_blocking() {
        // 200k lines (~2.6 MiB) completely rewritten: trips output/time circuit
        // breaker and returns None rapidly rather than allocating a huge diff.
        let before: String = (0..200_000).map(|i| format!("old-{i:06}\n")).collect();
        let after: String = (0..200_000).map(|i| format!("new-{i:06}\n")).collect();
        let started = Instant::now();
        assert_eq!(
            full_file_diff(&RuntimeString::from(before), &RuntimeString::from(after)),
            None
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "circuit breaker aborted quickly, elapsed {:?}",
            started.elapsed()
        );
    }
    use super::*;

    fn snip(old: &str, new: &str) -> RuntimeString {
        diff_snippet(
            &RuntimeString::from(old),
            &RuntimeString::from(new),
            DiffSnippetOptions::default(),
        )
    }

    #[test]
    fn empty_for_identical() {
        assert_eq!(snip("a\nb\nc", "a\nb\nc"), RuntimeString::default());
    }

    #[test]
    fn changed_line_with_context_and_numbers() {
        let out = snip("one\ntwo\nthree", "one\nTWO\nthree");
        assert!(out.contains("TWO"));
        assert!(out.contains("     2\tTWO"));
        assert!(out.contains("one"));
        assert!(!out.contains("two"));
    }

    #[test]
    fn shows_inserted_lines() {
        let out = snip("a\nb", "a\nNEW\nb");
        assert!(out.contains("NEW"));
        assert!(out.contains("     2\tNEW"));
    }

    #[test]
    fn separates_distant_hunks_with_ellipsis() {
        let lines: Vec<String> = (0..40).map(|i| format!("line{i}")).collect();
        let mut next = lines.clone();
        next[2] = "CHANGED_A".into();
        next[37] = "CHANGED_B".into();
        let out = snip(&lines.join("\n"), &next.join("\n"));
        assert!(out.contains("CHANGED_A"));
        assert!(out.contains("CHANGED_B"));
        assert!(out.contains("…"));
        assert!(!out.contains("line20"));
    }

    #[test]
    fn caps_at_line_boundary_with_note() {
        let next: String = (0..2000)
            .map(|i| format!("newline-{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let out = diff_snippet(
            &RuntimeString::from("x"),
            &RuntimeString::from(next),
            DiffSnippetOptions {
                context: None,
                max_bytes: Some(200),
            },
        );
        assert!(out.len_utf16() < 400);
        assert!(out.contains("truncated"));
    }

    #[test]
    fn huge_replacement_no_lcs_blowup() {
        let old: String = (0..3000)
            .map(|i| format!("a{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let neu: String = (0..3000)
            .map(|i| format!("b{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let out = diff_snippet(
            &RuntimeString::from(old),
            &RuntimeString::from(neu),
            DiffSnippetOptions {
                context: None,
                max_bytes: Some(400),
            },
        );
        assert!(out.contains("b0"));
        assert!(out.len_utf16() < 600);
    }

    #[test]
    fn preserves_lone_surrogate_and_replacement_as_distinct_changed_lines() {
        let old = RuntimeString::from("old");
        let lone = RuntimeString::from("new-").concat(&RuntimeString::from_utf16(vec![0xd800]));
        let replacement = RuntimeString::from("new-�");

        let lone_out = diff_snippet(&old, &lone, DiffSnippetOptions::default());
        assert!(lone_out.as_utf16().contains(&0xd800));
        assert!(!lone_out.as_utf16().contains(&0xfffd));

        let replacement_out = diff_snippet(&old, &replacement, DiffSnippetOptions::default());
        assert!(replacement_out.as_utf16().contains(&0xfffd));
        assert!(!replacement_out.as_utf16().contains(&0xd800));
    }

    #[test]
    fn truncation_matches_javascript_utf16_half_pair_slice() {
        let out = diff_snippet(
            &RuntimeString::from("x"),
            &RuntimeString::from("😀"),
            DiffSnippetOptions {
                context: None,
                // Seven prefix units (`     1\t`) plus only the high surrogate.
                max_bytes: Some(8),
            },
        );
        assert!(out.as_utf16().contains(&0xd83d));
        assert!(!out.as_utf16().contains(&0xde00));
        assert!(out.contains("truncated"));
    }

    fn counts(before: &str, after: &str) -> (u64, u64) {
        maybe_counts(before, after).expect("counts are measurable")
    }

    fn maybe_counts(before: &str, after: &str) -> Option<(u64, u64)> {
        line_change_counts(&RuntimeString::from(before), &RuntimeString::from(after))
    }

    #[test]
    fn counts_only_the_changed_lines() {
        assert_eq!(counts("a\nb\nc\n", "a\nb\nc\n"), (0, 0));
        assert_eq!(counts("a\nb\nc\n", "a\nB\nc\n"), (1, 1));
        assert_eq!(counts("a\nc\n", "a\nb\nc\n"), (1, 0));
        assert_eq!(counts("a\nb\nc\n", "a\nc\n"), (0, 1));
    }

    /// The defect this path exists for: a file long enough that an LCS table over
    /// the middle is unaffordable, edited near BOTH ends so neither the prefix nor
    /// the suffix trim shrinks that middle. Counting used to answer with the whole
    /// file (±10k) for what is a two-line edit.
    #[test]
    fn distant_edits_in_a_large_file_count_only_those_edits() {
        let before: Vec<String> = (0..10_000).map(|i| format!("line{i}")).collect();
        let mut after = before.clone();
        after[1] = "CHANGED_NEAR_THE_TOP".into();
        after[9_998] = "CHANGED_NEAR_THE_BOTTOM".into();
        assert_eq!(counts(&before.join("\n"), &after.join("\n")), (2, 2));
    }

    /// Both tiers refuse: the middle is too large for the table and too different
    /// for Myers. The honest answer is that the volume is unknown — reporting the
    /// file's own length instead is what made a two-line edit read as a rewrite.
    ///
    /// The size is chosen to clear both budgets and nothing more: 1501×1501 cells
    /// is past [`MAX_COUNT_DP_CELLS`] and an edit distance of 3000 is past
    /// [`MAX_COUNT_EDIT_DISTANCE`].
    #[test]
    fn an_unmeasurable_rewrite_reports_unknown_rather_than_the_whole_file() {
        let before: Vec<String> = (0..1_500).map(|i| format!("before{i}")).collect();
        let after: Vec<String> = (0..1_500).map(|i| format!("after{i}")).collect();
        assert_eq!(maybe_counts(&before.join("\n"), &after.join("\n")), None);
    }

    #[test]
    fn a_creation_counts_its_lines_without_the_trailing_newline_slot() {
        // A 3-line file written with a trailing newline is +3, not +4: the empty
        // string after the last newline is not a line the edit added.
        assert_eq!(counts("", "one\ntwo\nthree\n"), (3, 0));
        assert_eq!(counts("one\ntwo\nthree\n", ""), (0, 3));
    }

    /// A creation removes nothing, whether or not the new content ends in a
    /// newline. Splitting on "\n" reports one empty line for an empty file, and
    /// that phantom line used to align with the trailing slot of newline-
    /// terminated content and with nothing otherwise — so the same creation was
    /// +3 -0 or +1 -1 depending on the final byte.
    #[test]
    fn a_creation_removes_nothing_however_the_content_ends() {
        assert_eq!(counts("", "only line, no trailing newline"), (1, 0));
        assert_eq!(counts("", "one\ntwo"), (2, 0));
        assert_eq!(counts("only line, no trailing newline", ""), (0, 1));
        // An empty file created empty changed nothing at all.
        assert_eq!(counts("", ""), (0, 0));
        // A blank line IS a line: only the slot after the final newline is not.
        assert_eq!(counts("", "a\n\n"), (2, 0));
    }
}
