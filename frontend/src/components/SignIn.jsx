import { useState } from "react";
import {
  confirmResetPassword,
  confirmSignIn,
  resetPassword,
  signIn
} from "aws-amplify/auth";
import Alert from "@cloudscape-design/components/alert";
import Button from "@cloudscape-design/components/button";
import Container from "@cloudscape-design/components/container";
import CopyToClipboard from "@cloudscape-design/components/copy-to-clipboard";
import Form from "@cloudscape-design/components/form";
import FormField from "@cloudscape-design/components/form-field";
import Header from "@cloudscape-design/components/header";
import Input from "@cloudscape-design/components/input";
import SpaceBetween from "@cloudscape-design/components/space-between";

const PASSWORD_POLICY =
  "At least 8 characters, including uppercase and lowercase letters, numbers and symbols";

const CODE_STEPS = [
  "CONFIRM_SIGN_IN_WITH_SMS_CODE",
  "CONFIRM_SIGN_IN_WITH_TOTP_CODE",
  "CONFIRM_SIGN_IN_WITH_EMAIL_CODE"
];

const titles = {
  signIn: "Sign in",
  newPassword: "Change your password",
  code: "Enter your verification code",
  totpSetup: "Set up your authenticator app",
  forgot: "Reset your password",
  resetCode: "Reset your password"
};

const submitLabels = {
  signIn: "Sign in",
  newPassword: "Change password",
  code: "Confirm",
  totpSetup: "Confirm",
  forgot: "Send verification code",
  resetCode: "Reset password"
};

const SignIn = ({ onSignedIn }) => {
  const [code, setCode] = useState("");
  const [errorDetails, setErrorDetails] = useState(undefined);
  const [info, setInfo] = useState(undefined);
  const [loading, setLoading] = useState(false);
  const [newPassword, setNewPassword] = useState("");
  const [newPasswordConfirmation, setNewPasswordConfirmation] = useState("");
  const [password, setPassword] = useState("");
  const [step, setStep] = useState("signIn");
  const [totpSecret, setTotpSecret] = useState(undefined);
  const [username, setUsername] = useState("");

  const goTo = (nextStep, message) => {
    setCode("");
    setNewPassword("");
    setNewPasswordConfirmation("");
    setPassword("");
    setErrorDetails(undefined);
    setInfo(message);
    setStep(nextStep);
  };

  const startPasswordReset = async () => {
    const { nextStep } = await resetPassword({ username });
    if (nextStep.resetPasswordStep !== "CONFIRM_RESET_PASSWORD_WITH_CODE")
      throw new Error(
        `Unsupported reset password step: ${nextStep.resetPasswordStep}`
      );
    const destination = nextStep.codeDeliveryDetails?.destination;
    goTo(
      "resetCode",
      destination
        ? `A verification code has been sent to ${destination}.`
        : "A verification code has been sent to you."
    );
  };

  const handleSignInStep = async ({ signInStep, totpSetupDetails }) => {
    if (signInStep === "DONE") return onSignedIn();
    // The user pool also offers email: like the previous UI, go straight to the
    // authenticator app
    if (signInStep === "CONTINUE_SIGN_IN_WITH_MFA_SETUP_SELECTION") {
      const { nextStep } = await confirmSignIn({ challengeResponse: "TOTP" });
      return handleSignInStep(nextStep);
    }
    if (signInStep === "CONFIRM_SIGN_IN_WITH_NEW_PASSWORD_REQUIRED")
      return goTo(
        "newPassword",
        "You need to choose a new password before signing in."
      );
    if (CODE_STEPS.includes(signInStep)) return goTo("code");
    if (signInStep === "CONTINUE_SIGN_IN_WITH_TOTP_SETUP") {
      setTotpSecret(totpSetupDetails.sharedSecret);
      return goTo(
        "totpSetup",
        "You need to set up multi-factor authentication before signing in."
      );
    }
    if (signInStep === "RESET_PASSWORD") return startPasswordReset();
    throw new Error(`Unsupported sign in step: ${signInStep}`);
  };

  const checkNewPassword = () => {
    if (newPassword !== newPasswordConfirmation)
      throw new Error("The passwords do not match");
  };

  const confirmCode = async () => {
    const { nextStep } = await confirmSignIn({ challengeResponse: code });
    await handleSignInStep(nextStep);
  };

  const actions = {
    signIn: async () => {
      try {
        const { nextStep } = await signIn({ username, password });
        await handleSignInStep(nextStep);
      } catch (e) {
        if (e.name !== "UserAlreadyAuthenticatedException") throw e;
        onSignedIn();
      }
    },
    newPassword: async () => {
      checkNewPassword();
      const { nextStep } = await confirmSignIn({
        challengeResponse: newPassword
      });
      await handleSignInStep(nextStep);
    },
    code: confirmCode,
    totpSetup: confirmCode,
    forgot: startPasswordReset,
    resetCode: async () => {
      checkNewPassword();
      await confirmResetPassword({
        username,
        confirmationCode: code,
        newPassword
      });
      goTo("signIn", "Password changed. Sign in with your new password.");
    }
  };

  const submit = async e => {
    e.preventDefault();
    setErrorDetails(undefined);
    setLoading(true);
    try {
      await actions[step]();
    } catch (e) {
      setErrorDetails(e.message || String(e));
    } finally {
      setLoading(false);
    }
  };

  const usernameField = (
    <FormField label="Username">
      <Input
        value={username}
        onChange={({ detail }) => setUsername(detail.value)}
        autoComplete="username"
        autoFocus
        spellcheck={false}
      />
    </FormField>
  );

  const codeField = (
    <FormField label="Verification code">
      <Input
        value={code}
        onChange={({ detail }) => setCode(detail.value)}
        autoComplete="one-time-code"
        inputMode="numeric"
        autoFocus
      />
    </FormField>
  );

  const newPasswordFields = autoFocus => (
    <SpaceBetween size="l">
      <FormField label="New password" constraintText={PASSWORD_POLICY}>
        <Input
          type="password"
          value={newPassword}
          onChange={({ detail }) => setNewPassword(detail.value)}
          autoComplete="new-password"
          autoFocus={autoFocus}
        />
      </FormField>
      <FormField label="Confirm new password">
        <Input
          type="password"
          value={newPasswordConfirmation}
          onChange={({ detail }) => setNewPasswordConfirmation(detail.value)}
          autoComplete="new-password"
        />
      </FormField>
    </SpaceBetween>
  );

  return (
    <div style={{ maxWidth: 480, margin: "0 auto", padding: "40px 20px" }}>
      <form onSubmit={submit}>
        <Container header={<Header variant="h1">{titles[step]}</Header>}>
          <Form
            errorText={errorDetails}
            actions={
              <SpaceBetween direction="horizontal" size="xs">
                {step === "signIn" ? (
                  <Button
                    variant="link"
                    formAction="none"
                    onClick={() => goTo("forgot")}
                  >
                    Forgot your password?
                  </Button>
                ) : (
                  <Button
                    variant="link"
                    formAction="none"
                    onClick={() => goTo("signIn")}
                  >
                    Back to sign in
                  </Button>
                )}
                <Button variant="primary" loading={loading}>
                  {submitLabels[step]}
                </Button>
              </SpaceBetween>
            }
          >
            <SpaceBetween size="l" key={step}>
              {info && <Alert type="info">{info}</Alert>}
              {["signIn", "forgot"].includes(step) && usernameField}
              {step === "signIn" && (
                <FormField label="Password">
                  <Input
                    type="password"
                    value={password}
                    onChange={({ detail }) => setPassword(detail.value)}
                    autoComplete="current-password"
                  />
                </FormField>
              )}
              {step === "newPassword" && newPasswordFields(true)}
              {step === "totpSetup" && (
                <FormField
                  label="Setup key"
                  description="Add this key to your authenticator app, then enter the code that the app generates."
                >
                  <CopyToClipboard
                    variant="inline"
                    textToCopy={totpSecret}
                    copyButtonAriaLabel="Copy the setup key"
                    copySuccessText="Setup key copied"
                    copyErrorText="Unable to copy the setup key"
                  />
                </FormField>
              )}
              {["code", "resetCode", "totpSetup"].includes(step) && codeField}
              {step === "resetCode" && newPasswordFields(false)}
            </SpaceBetween>
          </Form>
        </Container>
      </form>
    </div>
  );
};

export default SignIn;
