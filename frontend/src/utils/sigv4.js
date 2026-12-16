const encoder = new TextEncoder();

const hex = buffer =>
  Array.from(new Uint8Array(buffer))
    .map(b => b.toString(16).padStart(2, "0"))
    .join("");

const sha256 = async data =>
  hex(await crypto.subtle.digest("SHA-256", encoder.encode(data)));

const hmac = async (key, data) => {
  const cryptoKey = await crypto.subtle.importKey(
    "raw",
    typeof key === "string" ? encoder.encode(key) : key,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  return crypto.subtle.sign("HMAC", cryptoKey, encoder.encode(data));
};

const encodeRfc3986 = x =>
  encodeURIComponent(x).replace(
    /[!'()*]/g,
    c => `%${c.charCodeAt(0).toString(16).toUpperCase()}`
  );

const compare = (a, b) => (a < b ? -1 : a > b ? 1 : 0);

/**
 * Signs a request with AWS Signature Version 4 and returns the headers to
 * send, including the ones given as input.
 * https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html
 */
export const signRequest = async (
  { method, url, headers = {}, body = "" },
  { accessKeyId, secretAccessKey, sessionToken },
  { service, region },
  date = new Date()
) => {
  const { host, pathname, searchParams } = new URL(url);
  const amzDate = date.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);

  const amzHeaders = { "x-amz-date": amzDate };
  if (sessionToken) amzHeaders["x-amz-security-token"] = sessionToken;

  const canonicalHeaders = Object.entries({ ...headers, ...amzHeaders, host })
    .map(([k, v]) => [k.toLowerCase(), String(v).trim().replace(/\s+/g, " ")])
    .sort(([a], [b]) => compare(a, b));
  const signedHeaders = canonicalHeaders.map(([k]) => k).join(";");

  const canonicalQuery = Array.from(searchParams.entries())
    .map(([k, v]) => [encodeRfc3986(k), encodeRfc3986(v)])
    .sort(([ak, av], [bk, bv]) => compare(ak, bk) || compare(av, bv))
    .map(([k, v]) => `${k}=${v}`)
    .join("&");

  // The path is already URI-encoded once by URL, SigV4 wants it twice
  const canonicalPath = pathname.split("/").map(encodeRfc3986).join("/");

  const canonicalRequest = [
    method,
    canonicalPath,
    canonicalQuery,
    ...canonicalHeaders.map(([k, v]) => `${k}:${v}`),
    "",
    signedHeaders,
    await sha256(body)
  ].join("\n");

  const scope = `${dateStamp}/${region}/${service}/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    scope,
    await sha256(canonicalRequest)
  ].join("\n");

  let signingKey = `AWS4${secretAccessKey}`;
  for (const part of [dateStamp, region, service, "aws4_request"])
    signingKey = await hmac(signingKey, part);
  const signature = hex(await hmac(signingKey, stringToSign));

  return {
    ...headers,
    ...amzHeaders,
    Authorization: `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`
  };
};
