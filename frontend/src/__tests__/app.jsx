import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { getCurrentUser, signOut } from "aws-amplify/auth";
import { Hub } from "aws-amplify/utils";

import App from "../App";
import gateway from "../utils/gateway";

vi.mock("aws-amplify/auth", () => ({
  confirmResetPassword: vi.fn(),
  confirmSignIn: vi.fn(),
  getCurrentUser: vi.fn(),
  resetPassword: vi.fn(),
  signIn: vi.fn(),
  signOut: vi.fn()
}));

vi.mock("aws-amplify/utils", () => ({ Hub: { listen: vi.fn() } }));

vi.mock("../utils/gateway", () => ({
  default: {
    enqueueSimple: vi.fn(),
    getDataMappers: vi.fn(),
    getJob: vi.fn(),
    getJobEvents: vi.fn(),
    getLastJob: vi.fn(),
    getQueue: vi.fn()
  }
}));

const namedError = (name, message) =>
  Object.assign(new Error(message), { name });

const notSignedIn = namedError(
  "UserUnAuthenticatedException",
  "User needs to be authenticated"
);
const throttled = namedError("TooManyRequestsException", "Rate exceeded");

const goTo = hash =>
  act(() => {
    window.location.hash = hash;
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  });

const emitAuthEvent = (event, data) =>
  act(() => Hub.listen.mock.calls[0][1]({ payload: { event, data } }));

const heading = name => screen.findByRole("heading", { level: 1, name });

describe("App", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    window.location.hash = "";
    getCurrentUser.mockResolvedValue({ username: "admin" });
    Hub.listen.mockReturnValue(() => {});
    gateway.enqueueSimple.mockResolvedValue({});
    gateway.getDataMappers.mockResolvedValue({ DataMappers: [] });
    gateway.getJob.mockResolvedValue({ Id: "job 1", JobStatus: "COMPLETED" });
    gateway.getJobEvents.mockResolvedValue({ JobEvents: [] });
    gateway.getLastJob.mockResolvedValue({ Jobs: [] });
    gateway.getQueue.mockResolvedValue({ MatchIds: [] });
  });

  it("shows the sign in form to signed out users", async () => {
    getCurrentUser.mockRejectedValue(notSignedIn);
    render(<App />);

    expect(await heading("Sign in")).toBeInTheDocument();
    expect(gateway.getQueue).not.toHaveBeenCalled();

    getCurrentUser.mockResolvedValue({ username: "admin" });
    await emitAuthEvent("signedIn");

    expect(await heading("Dashboard")).toBeInTheDocument();
  });

  it("renders the page that matches the location", async () => {
    render(<App />);
    expect(await heading("Dashboard")).toBeInTheDocument();

    await goTo("#/queue");
    expect(await heading(/Deletion Queue/)).toBeInTheDocument();

    await goTo("#/jobs/job%201");
    expect(await heading("job 1")).toBeInTheDocument();
    expect(gateway.getJob).toHaveBeenCalledWith("job 1");

    await goTo("#/not-a-page");
    expect(await heading("Dashboard")).toBeInTheDocument();
  });

  it("shows the notifications on the page they are meant for", async () => {
    const user = userEvent.setup();
    window.location.hash = "#/queue/new";
    render(<App />);

    await user.type(await screen.findByLabelText("Match"), "12345");
    await user.click(
      screen.getByRole("button", { name: "Add Item to the Deletion Queue" })
    );

    expect(await heading(/Deletion Queue/)).toBeInTheDocument();
    expect(window.location.hash).toEqual("#/queue");
    expect(
      screen.getByText("Match added to the Deletion Queue")
    ).toBeInTheDocument();

    await goTo("#/");
    await heading("Dashboard");
    await waitFor(() =>
      expect(
        screen.queryByText("Match added to the Deletion Queue")
      ).not.toBeInTheDocument()
    );

    await goTo("#/queue");
    await heading(/Deletion Queue/);
    expect(
      screen.queryByText("Match added to the Deletion Queue")
    ).not.toBeInTheDocument();
  });

  it("signs the user out", async () => {
    const user = userEvent.setup();
    render(<App />);
    await heading("Dashboard");

    // jsdom has no layout: the top navigation collapses into its overflow menu
    await user.click(screen.getByRole("button", { name: "More" }));
    await user.click(await screen.findByRole("button", { name: "admin" }));
    await user.click(await screen.findByText("Sign out"));
    expect(signOut).toHaveBeenCalledTimes(1);

    await emitAuthEvent("signedOut");
    expect(await heading("Sign in")).toBeInTheDocument();
  });

  it("keeps the session when a token refresh fails for a transient reason", async () => {
    render(<App />);
    await heading("Dashboard");

    await emitAuthEvent("tokenRefresh_failure", { error: throttled });
    expect(await heading("Dashboard")).toBeInTheDocument();

    await emitAuthEvent("tokenRefresh_failure", {
      error: namedError("NotAuthorizedException", "Refresh Token has expired")
    });
    expect(await heading("Sign in")).toBeInTheDocument();
    expect(getCurrentUser).toHaveBeenCalledTimes(1);
  });

  it("offers to retry when the session cannot be checked", async () => {
    const user = userEvent.setup();
    getCurrentUser.mockRejectedValue(throttled);
    render(<App />);

    expect(
      await screen.findByText("Unable to check your session")
    ).toBeInTheDocument();
    expect(screen.getByText("Rate exceeded")).toBeInTheDocument();

    await emitAuthEvent("tokenRefresh_failure", { error: throttled });
    expect(getCurrentUser).toHaveBeenCalledTimes(1);

    getCurrentUser.mockResolvedValue({ username: "admin" });
    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await heading("Dashboard")).toBeInTheDocument();
    expect(getCurrentUser).toHaveBeenCalledTimes(2);
  });
});
