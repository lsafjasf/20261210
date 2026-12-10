# Multi-level archive

`multi_archive` is a streaming archive format and task runner with explicit
resource quotas for nesting depth, cumulative output, temporary space, and
resident memory. Archives are verified after every write and restored without
leaving partial output or temporary files behind.

## Quick start

```bash
python -m multi_archive archive ./source ./source.mla --depth 3 --json
python -m multi_archive verify ./source.mla --depth 3 --json
python -m multi_archive extract ./source.mla ./restored
```

Quota flags on `archive` include `--max-depth`, `--max-output-bytes`,
`--max-temp-bytes`, `--temp-ratio` (default 20% of the source), and
`--memory-limit-bytes` (default 512 MiB). A quota breach exits with code `3`
for output/depth/temp limits and `4` for memory, removing the partial archive
and task temporary directory.

## Python API

```python
from multi_archive import ArchiveTask, QuotaConfig, run_archive_task

config = QuotaConfig(max_depth=4, memory_limit_bytes=512 * 1024 * 1024)
task = ArchiveTask("job-1", "source", "job-1.mla", 2, config=config)
report = run_archive_task(task)
```

Use `ArchiveScheduler.run_batch([...])` to run specs in isolated worker
processes. Spec policies (`nice_level`, `io_priority`, `cpu_affinity`) keep an
archive worker from competing with healthy co-located tasks.

## Validation

```bash
python -m unittest discover -s tests
python tools/acceptance.py --work-dir artifacts/tmp/acceptance
```
