# Mew pull worker

This repository preserves the legacy Mew Pub/Sub pull-worker implementation. [`index.js`](index.js) is the packaged entry point. It validates event envelopes, records processing status in Supabase and dispatches place seeding, menu crawl and extraction, and upstream USDA ingestion or food enrichment. [`Dockerfile`](Dockerfile) shows the container runtime for this source revision.

Read [AGENTS.md](AGENTS.md) for engineering, validation and operating boundaries. Confirm any deployed revision and subscription ownership with the service maintainer before proposing routing or processing changes. A healthy HTTP probe only reports the process or its readiness. Establish successful event processing from owner-approved event outcome evidence.

## Validate a change

```sh
node --check index.js
git diff --check
```

[PR validation](.github/workflows/pr-validation.yml) runs a non-executing syntax check and a whitespace check. Starting the worker can contact external services and consume messages. Keep local verification non-executing unless a task explicitly provides isolated services. The deployment script is an operator procedure that can stage files, push a commit and deploy the container.

Track work in [GitHub Issues](https://github.com/MewLabInc/mew-pull-worker/issues) and open a draft PR from a task branch. Changes to live subscriptions, deployment and service configuration go through the service maintainer.
