import { getCredentials, getIdToken } from "./auth";
import { retryWrapper } from "./retryWrapper";
import { signRequest } from "./sigv4";

const settings = window.s3f2Settings || {};
const region = settings.region || "eu-west-1";

class HttpError extends Error {
  constructor(status, data) {
    super(`Request failed with status code ${status}`);
    this.name = "HttpError";
    this.response = { status, data };
  }
}

const parseBody = text => {
  try {
    return JSON.parse(text);
  } catch (e) {
    return text;
  }
};

const send = async (url, options) => {
  const res = await fetch(url, options);
  const data = parseBody(await res.text());
  if (!res.ok) throw new HttpError(res.status, data);
  return { status: res.status, data };
};

export const apiGateway = async (endpoint, options = {}) => {
  const { data, method = "GET", response = false } = options;
  const token = await getIdToken();
  const result = await retryWrapper(() =>
    send(`${settings.apiUrl}v1/${endpoint}`, {
      method,
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json"
      },
      body: data === undefined ? undefined : JSON.stringify(data)
    })
  );
  return response ? result : result.data;
};

const awsGateway = async (service, endpoint, headers, data) => {
  const credentials = await getCredentials();
  const url = `https://${service}.${region}.amazonaws.com${endpoint}`;
  const request = { method: "POST", url, headers, body: JSON.stringify(data) };
  const result = await retryWrapper(async () =>
    send(url, {
      method: request.method,
      headers: await signRequest(request, credentials, { service, region }),
      body: request.body
    })
  );
  return result.data;
};

export const glueGateway = (endpointName, data) =>
  awsGateway(
    "glue",
    "/",
    {
      "Content-Type": "application/x-amz-json-1.1",
      "X-Amz-Target": `AWSGlue.${endpointName}`
    },
    data
  );

export const stsGateway = endpoint =>
  awsGateway(
    "sts",
    endpoint,
    { Accept: "application/json", "Content-Type": "application/json" },
    {}
  );
