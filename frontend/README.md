# Amazon S3 Find and Forget Web UI

A single page application built with [React](https://react.dev/),
[Cloudscape](https://cloudscape.design/) and [Vite](https://vite.dev/). It uses
[AWS Amplify](https://docs.amplify.aws/) to authenticate against the Amazon
Cognito User Pool of the solution.

## Configuration

The app reads its configuration from `window.s3f2Settings`, which is defined by
a `settings.js` file loaded by `index.html`. The file is generated when the
solution is deployed and it is not part of the build. To run the app locally
against a deployed stack, download it to `public/settings.js` by running
`make setup-frontend-local-dev` from the root of the repository.

## Available Scripts

The scripts can be run from the root of the repository by using the Makefile
targets or `npm run <script> --workspace frontend`.

| Script          | Makefile target             | Description                                                                          |
| --------------- | --------------------------- | ------------------------------------------------------------------------------------ |
| `npm start`     | `make start-frontend-local` | Runs the app in development mode on [https://localhost:3000](https://localhost:3000) |
| `npm test`      | `make test-frontend`        | Runs the unit tests once with [Vitest](https://vitest.dev/)                          |
| `npm run dev`   |                             | Runs the unit tests in watch mode                                                    |
| `npm run build` | `make build-frontend`       | Builds the app for production to the `build` folder                                  |

## Structure

- `src/App.jsx`: authentication state, layout, routing and notifications
- `src/components/pages`: one component for each page
- `src/components`: components shared between pages, sign in form and help
  panels
- `src/utils`: API client (`gateway.js`), request signing and helpers
- `src/__tests__`: unit tests

For more information, see the
[Local Development guide](../docs/LOCAL_DEVELOPMENT.md).
