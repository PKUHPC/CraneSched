"""Determine whether full product CI is required for the current GitHub event."""
import json
import os
from pathlib import Path
import re
import time
import urllib.error
import urllib.parse
import urllib.request

MAX_PR_FILES_PAGES = 30
COMPARE_FILES_LIMIT = 300
HTTP_RETRY_ATTEMPTS = 3


def load_ignored_paths(workflow_path):
    """Parse on.push.paths-ignore entries from the workflow YAML without third-party packages."""
    lines = Path(workflow_path).read_text(encoding='utf-8').splitlines()
    in_on = False
    in_push = False
    paths_indent = None
    patterns = []

    for raw in lines:
        stripped = raw.strip()
        if not stripped or stripped.startswith('#'):
            continue
        indent = len(raw) - len(raw.lstrip(' '))

        if paths_indent is not None:
            if indent <= paths_indent:
                break
            if not stripped.startswith('-'):
                raise ValueError(f'Unexpected line in on.push.paths-ignore: {raw!r}')
            value = stripped[1:].strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                value = value[1:-1]
            if not value:
                raise ValueError(f'Empty entry in on.push.paths-ignore: {raw!r}')
            patterns.append(value)
            continue

        if indent == 0:
            in_on = stripped == 'on:'
            in_push = False
        elif in_on and indent == 2:
            in_push = stripped == 'push:'
        elif in_push and indent == 4 and stripped == 'paths-ignore:':
            paths_indent = indent

    if not patterns:
        raise ValueError(f'No on.push.paths-ignore entries found in {workflow_path}')
    return patterns


def glob_to_regex(pattern):
    """Translate a GitHub Actions path glob pattern into an anchored regex."""
    regex = ['\\A']
    i = 0
    length = len(pattern)
    while i < length:
        if pattern.startswith('**/', i):
            regex.append('(?:.+/)?')
            i += 3
        elif pattern.startswith('/**', i) and i + 3 == length:
            regex.append('/.*')
            i += 3
        elif pattern.startswith('/**/', i):
            regex.append('(?:/|/.+/)')
            i += 4
        elif pattern.startswith('**', i):
            regex.append('.*')
            i += 2
        elif pattern[i] == '*':
            regex.append('[^/]*')
            i += 1
        elif pattern[i] == '?':
            regex.append('[^/]')
            i += 1
        else:
            regex.append(re.escape(pattern[i]))
            i += 1
    regex.append('\\Z')
    return re.compile(''.join(regex))


def is_ignored_path(path, compiled_patterns):
    normalized = path.lstrip('/')
    return any(pattern.fullmatch(normalized) for pattern in compiled_patterns)


def github_get_json(url, token):
    headers = {
        'Accept': 'application/vnd.github+json',
        'X-GitHub-Api-Version': '2022-11-28',
        'User-Agent': 'cranesched-ci-scope',
    }
    if token:
        headers['Authorization'] = f'Bearer {token}'

    for attempt in range(1, HTTP_RETRY_ATTEMPTS + 1):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as err:
            if err.code < 500 or attempt == HTTP_RETRY_ATTEMPTS:
                raise
        except urllib.error.URLError:
            if attempt == HTTP_RETRY_ATTEMPTS:
                raise
        time.sleep(attempt)
    raise RuntimeError('Unreachable retry state')


def collect_paths(file_entries):
    paths = []
    for entry in file_entries:
        filename = entry.get('filename')
        if filename:
            paths.append(filename)
        previous = entry.get('previous_filename')
        if previous:
            paths.append(previous)
    return paths


def fetch_pr_paths(api_url, repo, pr_number, token):
    paths = []
    for page in range(1, MAX_PR_FILES_PAGES + 1):
        url = f'{api_url}/repos/{repo}/pulls/{pr_number}/files?per_page=100&page={page}'
        entries = github_get_json(url, token)
        if not isinstance(entries, list):
            raise ValueError('Unexpected pull request files payload')
        paths.extend(collect_paths(entries))
        if len(entries) < 100:
            return paths, False
    return paths, True


def fetch_compare_paths(api_url, repo, base_sha, head_sha, token):
    spec = urllib.parse.quote(f'{base_sha}...{head_sha}', safe='.')
    url = f'{api_url}/repos/{repo}/compare/{spec}?per_page=1'
    payload = github_get_json(url, token)
    entries = payload.get('files')
    if not isinstance(entries, list):
        return [], True
    truncated = len(entries) >= COMPARE_FILES_LIMIT
    return collect_paths(entries), truncated


def decide_scope(paths, truncated, patterns):
    if truncated:
        return True, 'Changed file list reached the GitHub API limit; running full CI.'
    if not paths:
        return True, 'No changed files were returned; running full CI as a safety fallback.'

    compiled = [glob_to_regex(pattern) for pattern in patterns]
    triggering = [path for path in paths if not is_ignored_path(path, compiled)]
    if triggering:
        return True, f'Non-documentation change detected ({len(triggering)} path(s), e.g. {triggering[0]}).'
    return False, f'Only ignored documentation or non-CI workflow files changed ({len(paths)} path(s)).'


def write_outputs(output_path, run_ci, reason):
    safe_reason = reason.replace('\r', ' ').replace('\n', ' ')
    with Path(output_path).open('a', encoding='utf-8') as out:
        out.write(f"run_ci={'true' if run_ci else 'false'}\n")
        out.write(f'reason={safe_reason}\n')


def main():
    event_name = os.environ['GITHUB_EVENT_NAME']
    output_path = os.environ['GITHUB_OUTPUT']
    workflow_path = os.environ.get('WORKFLOW_PATH', '.ci-tools/.github/workflows/ci.yaml')

    if event_name not in ('pull_request', 'merge_group'):
        reason = f'Event {event_name} always runs full CI.'
        print(reason, flush=True)
        write_outputs(output_path, True, reason)
        return

    patterns = load_ignored_paths(workflow_path)
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text(encoding='utf-8'))
    api_url = os.environ.get('GITHUB_API_URL', 'https://api.github.com').rstrip('/')
    repo = os.environ['GITHUB_REPOSITORY']
    token = os.environ.get('GH_TOKEN', '')

    if event_name == 'pull_request':
        pr_number = event['pull_request']['number']
        paths, truncated = fetch_pr_paths(api_url, repo, pr_number, token)
    else:
        merge_group = event['merge_group']
        paths, truncated = fetch_compare_paths(
            api_url, repo, merge_group['base_sha'], merge_group['head_sha'], token
        )

    run_ci, reason = decide_scope(paths, truncated, patterns)
    print(f'run_ci={str(run_ci).lower()}: {reason}', flush=True)
    for path in paths[:50]:
        print(f'  - {path}', flush=True)
    if len(paths) > 50:
        print(f'  ... ({len(paths) - 50} more)', flush=True)
    write_outputs(output_path, run_ci, reason)


if __name__ == '__main__':
    main()
