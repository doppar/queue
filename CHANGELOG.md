# Release Notes

## v4.3.0 - 2026-12-24

### What's Changed

* Add queue monitoring and control, and fix failure handling by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/36

**Full Changelog**: https://github.com/doppar/queue/compare/v4.2.1...v4.3.0

## v4.2.1 - 2026-12-23

### What's Changed

* ci: test on PHP 8.6 by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/34
* Register the launcher for package discovery by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/35

**Full Changelog**: https://github.com/doppar/queue/compare/v4.2.0...v4.2.1

## v4.2.0 - 2026-10-16

### What's Changed

* (feat) Worker: run every job in its own `defer()` scope by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/32
* support defer and execution context for each job by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/33

**Full Changelog**: https://github.com/doppar/queue/compare/v4.1.0...v4.2.0

## v4.1.0 - 2026-09-25

### What's Changed

* Driver-based queue: Redis and memory drivers, priority, unique jobs, backoff, leases and crash recovery by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/31

**Full Changelog**: https://github.com/doppar/queue/compare/4.0.0...v4.1.0

## 4.0.0 - 2026-09-16

### What's Changed

* ready for doppar 4.x by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/28
* fix phpstan error by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/29
* readme.md updated for 4.x version: by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/30

**Full Changelog**: https://github.com/doppar/queue/compare/v1.2.4...4.0.0

## v1.2.4 - 2026-05-13

### What's Changed

* update composer.json: add prefer stable true by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/27

**Full Changelog**: https://github.com/doppar/queue/compare/v1.2.3...v1.2.4

## v1.2.3 - 2026-05-09

### What's Changed

* Fix: Normalize console generator paths across cross platform by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/26

**Full Changelog**: https://github.com/doppar/queue/compare/v1.2.2...v1.2.3

## v1.2.2 - 2026-05-08

### What's Changed

* Made QueueServiceProvider ghostable by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/25

**Full Changelog**: https://github.com/doppar/queue/compare/v1.2.1...v1.2.2

## v1.2.1 - 2026-01-29

### What's Changed

* console command handle() method dependency injection: by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/24

**Full Changelog**: https://github.com/doppar/queue/compare/v1.2.0...v1.2.1

## v1.2.0 - 2026-01-22

### What's Changed

* default queue worker timeout 3600 seconds to unlimited by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/23

**Full Changelog**: https://github.com/doppar/queue/compare/v1.1.1...v1.2.0

## v1.1.1 - 2026-01-19

### What's Changed

* composer.json updated by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/21
* composer.json updated by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/22

**Full Changelog**: https://github.com/doppar/queue/compare/v1.1.0...v1.1.1

## v1.1.0 - 2025-12-14

### What's Changed

* Added maximum job limit behavior in QueueWorker by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/18
* Add Per-Job Timeout Support via #\[Queueable(timeout)\] by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/19
* \[Job Chaining\] Added support for multiple sequential jobs by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/20

**Full Changelog**: https://github.com/doppar/queue/compare/v1.0.0...v1.1.0

## v1.0.0 - 2025-11-23

### What's Changed

* composer.json updated by [@techmahedy](https://github.com/techmahedy) in https://github.com/doppar/queue/pull/17

**Full Changelog**: https://github.com/doppar/queue/compare/v1.0.0-beta.3...v1.0.0
