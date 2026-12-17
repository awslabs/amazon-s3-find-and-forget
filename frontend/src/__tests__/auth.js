import { fetchAuthSession } from "aws-amplify/auth";
import { cognitoUserPoolsTokenProvider } from "aws-amplify/auth/cognito";

import { getCredentials, getIdToken } from "../utils/auth";

vi.mock("aws-amplify", () => ({ Amplify: { configure: vi.fn() } }));
vi.mock("aws-amplify/auth", () => ({ fetchAuthSession: vi.fn() }));
vi.mock("aws-amplify/auth/cognito", () => ({
  cognitoUserPoolsTokenProvider: { getTokens: vi.fn() }
}));

const sessionExpired = "Your session has expired. Sign in again to continue.";

beforeEach(() => vi.resetAllMocks());

test("getIdToken: does not need the identity pool", async () => {
  fetchAuthSession.mockRejectedValue(new Error("Identity pool unavailable"));
  cognitoUserPoolsTokenProvider.getTokens.mockResolvedValue({
    idToken: { toString: () => "id-token" }
  });

  await expect(getIdToken()).resolves.toEqual("id-token");
  expect(fetchAuthSession).not.toHaveBeenCalled();
});

test("getIdToken: fails when there is no session", async () => {
  cognitoUserPoolsTokenProvider.getTokens.mockResolvedValue(null);

  await expect(getIdToken()).rejects.toThrow(sessionExpired);
});

test("getCredentials: returns the identity pool credentials", async () => {
  const credentials = { accessKeyId: "test-access-key" };
  fetchAuthSession.mockResolvedValue({ credentials });

  await expect(getCredentials()).resolves.toBe(credentials);
});

test("getCredentials: fails when there is no session", async () => {
  fetchAuthSession.mockResolvedValue({});

  await expect(getCredentials()).rejects.toThrow(sessionExpired);
});
