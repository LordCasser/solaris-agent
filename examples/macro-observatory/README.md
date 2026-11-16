# Solaris Macro Observatory

## What this example is

- A self-contained financial application example built on the published interface of the `solaris-agent` SDK.
- The example owns the macro channels, market data collection, knowledge integration, report archive, and web dashboard.
- The SDK provides scheduling, model and tool execution, and recovery.

## Source and build layout

- The application source stays under `src/macro/`, and its build output stays under `dist/src/macro/`.
- This preserves the relative import structure used by the web app, tests, Docker image, and implementation hash.
- See [the application and deployment guide](docs/macro-observatory.md).

## Install and run

Requires Node.js 24 or later.

```sh
npm ci
npm run check
npm test
npm run test:package
npm run demo
```

- For a configured service, copy `.env.example` to `.env`, set the required model and data-provider values, then run `npm start`.
- To build and run the container, use `docker compose up -d --build`.
- `npm test` builds this example and runs only its financial tests.
- `npm run test:package` checks that the built application runs with the installed SDK package and without repository runtime source.
- The checked-in `vendor/solaris-agent-0.1.0.tgz` is the example's current local SDK package; its origin and update procedure are documented in [vendor/README.md](vendor/README.md).

## Repository boundary and UX assessment

- The repository root contains the reusable SDKs.
- This directory owns all financial business logic, credentials, persistence, frontend and deployment configuration.
- Run the commands above from this directory.
- The SDK is installed as a package, never imported from `../../typescript/src`.
- The [AI Elements UX assessment](docs/ai-elements-ux.md) prioritizes source previews, citations and truthful task status while preserving the report/chart workspace.
- It records recommendations, not components already installed.

## Updating an existing deployment

- The directory move does not migrate persistent state.
- For the existing ori5 deployment, retain Compose project `solaris-macro` and volume `solaris-macro_macro-data`.
- Do not create a fresh volume merely because the source directory moved.
- The current main SDK explicitly does not migrate older internal Runtime logs.
- Back up the entire volume and preserve the old Runtime separately before a deployment handoff.
- The application SQLite archive, issued forecasts and calibration records must stay intact.
- This repository reorganization does not itself update the running ori5 service.
- News collection uses DeepSeek Search (`DEEPSEEK_API_KEY`); the analysis model uses its existing independent model configuration.
- Search results retain original URLs and publication times.
- The example no longer requires a Tavily credential.
