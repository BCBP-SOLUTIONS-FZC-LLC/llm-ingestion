// Posts or updates a single PR comment summarising CI job results.
// Invoked by ci.yml via actions/github-script script-path (keeps JS out of YAML).
const needs = JSON.parse(process.env.NEEDS_JSON || '{}');

function icon(r) {
  if (r === 'success') return '✅';
  if (r === 'skipped') return '⏭️';
  if (r === 'cancelled') return '🚫';
  return '❌';
}

const coveragePct = needs['validate-test']?.outputs?.pct;
const peers = needs['validate-peers'];
const peersPct = peers?.outputs?.pct;
const STACK = 'Coverage, stack tier (gate 93%)';
const WHOLE = 'Coverage, whole suite with peers (gate 95%)';

// Required checks: they decide the headline. `Validate / Peers` is not required: it is shown, and a
// note says so when it did not pass (or is still running; a second job updates this comment).
const rows = [
  ['Tests (unit, integration and e2e)', 'validate-test'],
  [STACK,                           'validate-test'],
  ['Code quality',                  'validate-quality'],
  ['OWASP dependency check',        'validate-dependencies'],
  ['Image build',                   'build-image'],
  ['Trivy CVE scan',                'trivy'],
  ['Smoke tests',                   'smoke'],
];

function line(label, r, value) {
  return '| ' + icon(r) + ' | ' + label + ' | ' + value + ' |';
}

const table = rows
  .map(function (row) {
    const label = row[0];
    const key   = row[1];
    const r     = needs[key]?.result || 'skipped';
    const value = (label === STACK && coveragePct)
      ? parseFloat(coveragePct).toFixed(1) + '%'
      : '`' + r + '`';
    return line(label, r, value);
  })
  .concat([
    peers === undefined
      ? '| ⏳ | ' + WHOLE + ' | `running` |'
      : line(WHOLE, peers.result,
          (peers.result === 'success' && peersPct)
            ? parseFloat(peersPct).toFixed(1) + '%'
            : '`' + peers.result + '`'),
  ])
  .join('\n');

const allPassed = rows.every(function (row) {
  return needs[row[1]]?.result === 'success';
});
const headline = allPassed
  ? '✅ All checks passed — ready to merge'
  : '❌ Some checks failed';

const note =
  peers === undefined
    ? '⏳ `Validate / Peers` (the whole suite; not a required check) is still running: this comment updates when it finishes.'
    : peers.result === 'success'
      ? ''
      : 'ℹ️ `Validate / Peers` (the whole suite; not a required check) did not pass: see its log.';

const marker = '<!-- ci-pr-summary -->';
const body = [
  marker,
  '## ' + headline,
  '',
  '| | Check | Result |',
  '|---|---|---|',
  table,
  '',
  ...(note ? [note, ''] : []),
  '🔍 [Security tab](https://github.com/' +
    context.repo.owner +
    '/' +
    context.repo.repo +
    '/security)',
].join('\n');

const { data: comments } = await github.rest.issues.listComments({
  ...context.repo,
  issue_number: context.issue.number,
});
const existing = comments.find(function (c) {
  return c.body?.startsWith(marker);
});

if (existing) {
  await github.rest.issues.updateComment({
    ...context.repo,
    comment_id: existing.id,
    body,
  });
} else {
  await github.rest.issues.createComment({
    ...context.repo,
    issue_number: context.issue.number,
    body,
  });
}
