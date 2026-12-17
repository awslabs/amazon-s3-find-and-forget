import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import {
  confirmResetPassword,
  confirmSignIn,
  resetPassword,
  signIn
} from "aws-amplify/auth";

import SignIn from "../components/SignIn";

vi.mock("aws-amplify/auth", () => ({
  confirmResetPassword: vi.fn(),
  confirmSignIn: vi.fn(),
  resetPassword: vi.fn(),
  signIn: vi.fn()
}));

const done = { nextStep: { signInStep: "DONE" } };

const setup = () => {
  const onSignedIn = vi.fn();
  render(<SignIn onSignedIn={onSignedIn} />);
  return { onSignedIn, user: userEvent.setup() };
};

const button = name => screen.getByRole("button", { name });

const fillCredentials = async user => {
  await user.type(screen.getByLabelText("Username"), "admin");
  await user.type(screen.getByLabelText("Password"), "Passw0rd!");
  await user.click(button("Sign in"));
};

describe("SignIn", () => {
  beforeEach(() => vi.resetAllMocks());

  it("signs the user in", async () => {
    signIn.mockResolvedValue(done);
    const { onSignedIn, user } = setup();

    await fillCredentials(user);

    expect(signIn).toHaveBeenCalledWith({
      username: "admin",
      password: "Passw0rd!"
    });
    expect(onSignedIn).toHaveBeenCalledTimes(1);
  });

  it("shows the sign in errors", async () => {
    signIn.mockRejectedValue(new Error("Incorrect username or password."));
    const { onSignedIn, user } = setup();

    await fillCredentials(user);

    expect(
      await screen.findByText("Incorrect username or password.")
    ).toBeInTheDocument();
    expect(onSignedIn).not.toHaveBeenCalled();
  });

  it("continues when the user is already signed in", async () => {
    signIn.mockRejectedValue(
      Object.assign(new Error("There is already a signed in user."), {
        name: "UserAlreadyAuthenticatedException"
      })
    );
    const { onSignedIn, user } = setup();

    await fillCredentials(user);

    expect(onSignedIn).toHaveBeenCalledTimes(1);
  });

  it("asks for a new password on the first sign in", async () => {
    signIn.mockResolvedValue({
      nextStep: { signInStep: "CONFIRM_SIGN_IN_WITH_NEW_PASSWORD_REQUIRED" }
    });
    confirmSignIn.mockResolvedValue(done);
    const { onSignedIn, user } = setup();

    await fillCredentials(user);
    expect(
      await screen.findByText(
        "You need to choose a new password before signing in."
      )
    ).toBeInTheDocument();

    await user.type(screen.getByLabelText("New password"), "N3wPassw0rd!");
    await user.type(screen.getByLabelText("Confirm new password"), "typo");
    await user.click(button("Change password"));
    expect(
      await screen.findByText("The passwords do not match")
    ).toBeInTheDocument();
    expect(confirmSignIn).not.toHaveBeenCalled();

    await user.clear(screen.getByLabelText("Confirm new password"));
    await user.type(
      screen.getByLabelText("Confirm new password"),
      "N3wPassw0rd!"
    );
    await user.click(button("Change password"));

    expect(confirmSignIn).toHaveBeenCalledWith({
      challengeResponse: "N3wPassw0rd!"
    });
    expect(onSignedIn).toHaveBeenCalledTimes(1);
  });

  it("asks for a verification code when required", async () => {
    signIn.mockResolvedValue({
      nextStep: { signInStep: "CONFIRM_SIGN_IN_WITH_TOTP_CODE" }
    });
    confirmSignIn.mockResolvedValue(done);
    const { onSignedIn, user } = setup();

    await fillCredentials(user);
    await user.type(
      await screen.findByLabelText("Verification code"),
      "123456"
    );
    await user.click(button("Confirm"));

    expect(confirmSignIn).toHaveBeenCalledWith({ challengeResponse: "123456" });
    expect(onSignedIn).toHaveBeenCalledTimes(1);
  });

  it("sets up an authenticator app when MFA is required", async () => {
    signIn.mockResolvedValue({
      nextStep: {
        signInStep: "CONTINUE_SIGN_IN_WITH_TOTP_SETUP",
        totpSetupDetails: { sharedSecret: "SETUPKEY234567" }
      }
    });
    confirmSignIn.mockResolvedValue(done);
    const { onSignedIn, user } = setup();

    await fillCredentials(user);
    expect(await screen.findByText("SETUPKEY234567")).toBeInTheDocument();
    expect(
      screen.getByRole("heading", { name: "Set up your authenticator app" })
    ).toBeInTheDocument();

    await user.type(screen.getByLabelText("Verification code"), "123456");
    await user.click(button("Confirm"));

    expect(confirmSignIn).toHaveBeenCalledWith({ challengeResponse: "123456" });
    expect(onSignedIn).toHaveBeenCalledTimes(1);
  });

  it("sets up an authenticator app when the user pool also offers email", async () => {
    signIn.mockResolvedValue({
      nextStep: {
        signInStep: "CONTINUE_SIGN_IN_WITH_MFA_SETUP_SELECTION",
        allowedMFATypes: ["TOTP", "EMAIL"]
      }
    });
    confirmSignIn
      .mockResolvedValueOnce({
        nextStep: {
          signInStep: "CONTINUE_SIGN_IN_WITH_TOTP_SETUP",
          totpSetupDetails: { sharedSecret: "SETUPKEY234567" }
        }
      })
      .mockResolvedValueOnce(done);
    const { onSignedIn, user } = setup();

    await fillCredentials(user);
    expect(await screen.findByText("SETUPKEY234567")).toBeInTheDocument();
    expect(confirmSignIn).toHaveBeenCalledWith({ challengeResponse: "TOTP" });

    await user.type(screen.getByLabelText("Verification code"), "123456");
    await user.click(button("Confirm"));

    expect(confirmSignIn).toHaveBeenLastCalledWith({
      challengeResponse: "123456"
    });
    expect(onSignedIn).toHaveBeenCalledTimes(1);
  });

  it("refuses the sign in steps that are not supported", async () => {
    signIn.mockResolvedValue({
      nextStep: { signInStep: "CONTINUE_SIGN_IN_WITH_MFA_SELECTION" }
    });
    const { onSignedIn, user } = setup();

    await fillCredentials(user);

    expect(
      await screen.findByText(
        "Unsupported sign in step: CONTINUE_SIGN_IN_WITH_MFA_SELECTION"
      )
    ).toBeInTheDocument();
    expect(onSignedIn).not.toHaveBeenCalled();
  });

  it("resets a forgotten password", async () => {
    resetPassword.mockResolvedValue({
      nextStep: {
        resetPasswordStep: "CONFIRM_RESET_PASSWORD_WITH_CODE",
        codeDeliveryDetails: { destination: "a***@e***" }
      }
    });
    confirmResetPassword.mockResolvedValue();
    const { user } = setup();

    await user.click(button("Forgot your password?"));
    await user.type(screen.getByLabelText("Username"), "admin");
    await user.click(button("Send verification code"));

    expect(
      await screen.findByText("A verification code has been sent to a***@e***.")
    ).toBeInTheDocument();
    expect(resetPassword).toHaveBeenCalledWith({ username: "admin" });

    await user.type(screen.getByLabelText("Verification code"), "123456");
    await user.type(screen.getByLabelText("New password"), "N3wPassw0rd!");
    await user.type(
      screen.getByLabelText("Confirm new password"),
      "N3wPassw0rd!"
    );
    await user.click(button("Reset password"));

    expect(
      await screen.findByText(
        "Password changed. Sign in with your new password."
      )
    ).toBeInTheDocument();
    expect(confirmResetPassword).toHaveBeenCalledWith({
      username: "admin",
      confirmationCode: "123456",
      newPassword: "N3wPassw0rd!"
    });
    expect(screen.getByLabelText("Password")).toHaveValue("");
  });

  it("goes back to the sign in form", async () => {
    const { user } = setup();

    await user.click(button("Forgot your password?"));
    expect(button("Send verification code")).toBeInTheDocument();

    await user.click(button("Back to sign in"));
    expect(button("Sign in")).toBeInTheDocument();
    expect(resetPassword).not.toHaveBeenCalled();
  });
});
