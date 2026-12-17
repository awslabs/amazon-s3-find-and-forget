// @vitest-environment node
import { signRequest } from "../utils/sigv4";

// Not real credentials. The expected signatures were generated with botocore's
// SigV4Auth for the same input
const accessKeyId = "test-access-key";
const secretAccessKey = "test-secret";
const sessionToken = "test-session-token";

test("signRequest: matches botocore without a session token", async () => {
  const headers = await signRequest(
    {
      method: "GET",
      url: "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
      headers: {
        "Content-Type": "application/x-www-form-urlencoded; charset=utf-8"
      }
    },
    { accessKeyId, secretAccessKey },
    { service: "iam", region: "us-east-1" },
    new Date("2015-08-30T12:36:00Z")
  );

  expect(headers).toEqual({
    "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
    "x-amz-date": "20150830T123600Z",
    Authorization:
      "AWS4-HMAC-SHA256 Credential=test-access-key/20150830/us-east-1/iam/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature=07815056a393d7f1a2023a58bbe7b515dd13851f47e61f0ae1456a8964f11f00"
  });
});

describe("signRequest: matches botocore", () => {
  const credentials = { accessKeyId, secretAccessKey, sessionToken };
  const date = new Date("2026-12-16T10:20:30.123Z");
  const region = "eu-west-1";
  const authorization = (service, signedHeaders, signature) =>
    `AWS4-HMAC-SHA256 Credential=test-access-key/20261216/eu-west-1/${service}/aws4_request, SignedHeaders=${signedHeaders}, Signature=${signature}`;

  test("AWS Glue request with temporary credentials", async () => {
    const requestHeaders = {
      "Content-Type": "application/x-amz-json-1.1",
      "X-Amz-Target": "AWSGlue.GetTables"
    };
    const headers = await signRequest(
      {
        method: "POST",
        url: "https://glue.eu-west-1.amazonaws.com/",
        headers: requestHeaders,
        body: '{"DatabaseName":"my db"}'
      },
      credentials,
      { service: "glue", region },
      date
    );

    expect(headers).toEqual({
      ...requestHeaders,
      "x-amz-date": "20261216T102030Z",
      "x-amz-security-token": sessionToken,
      Authorization: authorization(
        "glue",
        "content-type;host;x-amz-date;x-amz-security-token;x-amz-target",
        "93c15a83ead309da7e36a1c12cfde51e42caed235e55419699821ba17643ab64"
      )
    });
  });

  test("AWS STS request with a query string", async () => {
    const headers = await signRequest(
      {
        method: "POST",
        url: "https://sts.eu-west-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15",
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json"
        },
        body: "{}"
      },
      credentials,
      { service: "sts", region },
      date
    );

    expect(headers.Authorization).toEqual(
      authorization(
        "sts",
        "accept;content-type;host;x-amz-date;x-amz-security-token",
        "ea40f498aae1d687fd7837f42f3320b43d8328f15e8998a4028f26614b214f07"
      )
    );
  });

  test("path and query string that need encoding and sorting", async () => {
    const headers = await signRequest(
      {
        method: "GET",
        url: "https://example.eu-west-1.amazonaws.com/a%20path/it's?b=2&a=x%20y&a=%2F"
      },
      credentials,
      { service: "execute-api", region },
      date
    );

    expect(headers.Authorization).toEqual(
      authorization(
        "execute-api",
        "host;x-amz-date;x-amz-security-token",
        "0203be973e187ee268d23c0a969386e1e7a62cb7254852907efad053ca75ffa6"
      )
    );
  });
});
