import { Amplify } from "aws-amplify";
import { fetchAuthSession } from "aws-amplify/auth";

const settings = window.s3f2Settings || {};

Amplify.configure({
  Auth: {
    Cognito: {
      userPoolId: settings.cognitoUserPoolId,
      userPoolClientId: settings.cognitoUserPoolClientId,
      identityPoolId: settings.cognitoIdentityPool,
      allowGuestAccess: false
    }
  }
});

const SESSION_EXPIRED = "Your session has expired. Sign in again to continue.";

export const getIdToken = async () => {
  const { tokens } = await fetchAuthSession();
  if (!tokens?.idToken) throw new Error(SESSION_EXPIRED);
  return tokens.idToken.toString();
};

export const getCredentials = async () => {
  const { credentials } = await fetchAuthSession();
  if (!credentials) throw new Error(SESSION_EXPIRED);
  return credentials;
};
