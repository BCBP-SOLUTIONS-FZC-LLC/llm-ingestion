// Posts or updates a single PR comment summarising CI job results.
// Invoked by ci.yml via actions/github-script script-path (keeps JS out of YAML).
const needs = JSON.parse(process.env.NEEDS_JSON || '{}');

function icon(r) {
  if (r === 'success') return '✅';
  if (r === 'skipped') return '⏭️';
  if (r === 'cancelled') return '🚫';
  return '❌';
}

// The coverage shown is the whole suite's (the number `make test-ci` prints on a developer machine),
// measured by `Validate / Peers`. `Validate / Test` measures the smaller tier that needs no peer.
const peers = needs['validate-peers'];
const peersPct = peers?.outputs?.pct;
const stackPct = needs['validate-test']?.outputs?.pct;
const COVERAGE = 'Coverage (whole suite, gate 95%)';

// Required checks: they alone decide the headline. `Validate / Peers` is not a required check.
const rows = [
  ['Tests (unit, integration and e2e)', 'validate-test'],
  [COVERAGE,                            'validate-peers'],
  ['Code quality',                      'validate-quality'],
  ['OWASP dependency check',            'validate-dependencies'],
  ['Image build',                       'build-image'],
  ['Trivy CVE scan',                    'trivy'],
  ['Smoke tests',                       'smoke'],
];

const table = rows
  .map(function (row) {
    const label = row[0];
    const key   = row[1];
    const r     = needs[key]?.result || 'skipped';
    const value = (label === COVERAGE && r === 'success' && peersPct)
      ? parseFloat(peersPct).toFixed(1) + '%'
      : '`' + r + '`';
    return '| ' + icon(r) + ' | ' + label + ' | ' + value + ' |';
  })
  .join('\n');

const requiredRows = rows.filter(function (row) { return row[1] !== 'validate-peers'; });
const allPassed = requiredRows.every(function (row) {
  return needs[row[1]]?.result === 'success';
});
const headline = allPassed
  ? '✅ All checks passed — ready to merge'
  : '❌ Some checks failed';

const note = peers?.result === 'success'
  ? ''
  : 'ℹ️ `Validate / Peers` (the whole suite; not a required check) did not pass, so the whole-suite coverage is missing' +
    (stackPct
      ? '; the tier that needs no peer measured ' + parseFloat(stackPct).toFixed(1) + '% (gate 93%).'
      : '.');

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
